package repository

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// PageCursor encodes a position for cursor-based pagination over job history.
// Uses (scheduled_time, job_id) composite key for stable descending ordering.
type PageCursor struct {
	ScheduledTime time.Time `json:"t"`
	JobID         string    `json:"id"`
}

// EncodeCursor serializes a PageCursor to a base64-encoded JSON string.
func EncodeCursor(c *PageCursor) string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

// DecodeCursor deserializes a base64-encoded JSON string to a PageCursor.
func DecodeCursor(s string) (*PageCursor, error) {
	data, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	var c PageCursor
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("invalid cursor payload: %w", err)
	}
	return &c, nil
}

// JobHistoryFilters defines optional filters for job history queries.
type JobHistoryFilters struct {
	ScheduleID *string    // optional schedule filter
	Status     *string    // optional state filter (single value, matches any of the 11 job states)
	Since      *time.Time // optional scheduled_time >= filter
	Until      *time.Time // optional scheduled_time <= filter
	Cursor     *PageCursor // optional cursor for pagination
	Limit      int        // default 20, max 100
}

// JobHistoryResult contains paginated job history results.
type JobHistoryResult struct {
	Jobs       []*domain.Job
	NextCursor string // empty if no more results
	HasMore    bool
}

// HistoryRepository defines the data access interface for job history queries.
// All methods require tenantID for multi-tenant isolation.
type HistoryRepository interface {
	// ListJobs returns jobs matching filters with cursor-based pagination.
	// Always requires tenantID for isolation. Uses (scheduled_time, job_id) DESC ordering.
	// Fetches limit+1 to determine has_more; returns limit items and next cursor.
	ListJobs(ctx context.Context, tenantID string, filters JobHistoryFilters) (*JobHistoryResult, error)

	// GetJobByID returns a single job by ID, scoped to tenant.
	// Requires scheduleID for partition routing on the hash-partitioned table.
	GetJobByID(ctx context.Context, tenantID, jobID, scheduleID string) (*domain.Job, error)
}

// pgxHistoryRepository implements HistoryRepository using pgx.
type pgxHistoryRepository struct {
	pool *pgxpool.Pool
}

// NewHistoryRepository creates a new pgx-based history repository.
func NewHistoryRepository(pool *pgxpool.Pool) HistoryRepository {
	return &pgxHistoryRepository{pool: pool}
}

// ListJobs returns jobs matching filters with cursor-based pagination.
// Builds a dynamic WHERE clause starting with mandatory tenant_id.
// Fetches limit+1 rows to determine has_more without COUNT(*) OVER().
func (r *pgxHistoryRepository) ListJobs(ctx context.Context, tenantID string, filters JobHistoryFilters) (*JobHistoryResult, error) {
	// Apply defaults and bounds for limit.
	limit := filters.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	// Build dynamic WHERE clause.
	var conditions []string
	var args []interface{}
	argIdx := 1

	// Always filter by tenant_id.
	conditions = append(conditions, fmt.Sprintf("tenant_id = $%d", argIdx))
	args = append(args, tenantID)
	argIdx++

	if filters.ScheduleID != nil {
		conditions = append(conditions, fmt.Sprintf("schedule_id = $%d", argIdx))
		args = append(args, *filters.ScheduleID)
		argIdx++
	}
	if filters.Status != nil {
		conditions = append(conditions, fmt.Sprintf("state = $%d", argIdx))
		args = append(args, *filters.Status)
		argIdx++
	}
	if filters.Since != nil {
		conditions = append(conditions, fmt.Sprintf("scheduled_time >= $%d", argIdx))
		args = append(args, *filters.Since)
		argIdx++
	}
	if filters.Until != nil {
		conditions = append(conditions, fmt.Sprintf("scheduled_time <= $%d", argIdx))
		args = append(args, *filters.Until)
		argIdx++
	}

	// Cursor-based pagination: seek past the cursor position.
	if filters.Cursor != nil {
		conditions = append(conditions, fmt.Sprintf(
			"(scheduled_time, job_id) < ($%d, $%d)", argIdx, argIdx+1))
		args = append(args, filters.Cursor.ScheduledTime, filters.Cursor.JobID)
		argIdx += 2
	}

	where := strings.Join(conditions, " AND ")

	// Fetch limit+1 to determine has_more.
	query := fmt.Sprintf(`
		SELECT job_id, tenant_id, schedule_id, occurrence_id,
		       scheduled_time, priority, partition_key, handler_ref, state,
		       payload, timeout_ms, idempotency_key, partition_id,
		       version, created_at, updated_at
		FROM jobs
		WHERE %s
		ORDER BY scheduled_time DESC, job_id DESC
		LIMIT $%d`, where, argIdx)
	args = append(args, limit+1)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list job history: %w", err)
	}
	defer rows.Close()

	var jobs []*domain.Job
	for rows.Next() {
		job, err := scanHistoryJobRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job history row: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job history rows: %w", err)
	}

	result := &JobHistoryResult{}

	if len(jobs) > limit {
		result.HasMore = true
		// Build next cursor from the last item we will return (index limit-1).
		lastJob := jobs[limit-1]
		result.NextCursor = EncodeCursor(&PageCursor{
			ScheduledTime: lastJob.ScheduledTime,
			JobID:         lastJob.ID.String(),
		})
		// Trim results to limit.
		jobs = jobs[:limit]
	}

	result.Jobs = jobs
	return result, nil
}

// GetJobByID returns a single job by ID, scoped to tenant.
// Requires scheduleID for efficient partition routing (hash-partitioned by schedule_id).
func (r *pgxHistoryRepository) GetJobByID(ctx context.Context, tenantID, jobID, scheduleID string) (*domain.Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT job_id, tenant_id, schedule_id, occurrence_id,
		       scheduled_time, priority, partition_key, handler_ref, state,
		       payload, timeout_ms, idempotency_key, partition_id,
		       version, created_at, updated_at
		FROM jobs
		WHERE job_id = $1 AND tenant_id = $2 AND schedule_id = $3`,
		jobID, tenantID, scheduleID,
	)
	if err != nil {
		return nil, fmt.Errorf("get job by id: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("get job by id: %w", err)
		}
		return nil, ErrNotFound
	}

	job, err := scanHistoryJobRow(rows)
	if err != nil {
		return nil, fmt.Errorf("scan job by id: %w", err)
	}

	return job, nil
}

// scanHistoryJobRow scans a single Job from query results.
// Column order matches scanJobRow in job.go: job_id, tenant_id, schedule_id,
// occurrence_id, scheduled_time, priority, partition_key, handler_ref, state,
// payload, timeout_ms, idempotency_key, partition_id, version, created_at, updated_at.
func scanHistoryJobRow(rows pgx.Rows) (*domain.Job, error) {
	var (
		job             domain.Job
		jobIDStr        string
		tenantIDStr     string
		scheduleIDStr   string
		occurrenceIDStr string
		stateStr        string
	)

	err := rows.Scan(
		&jobIDStr, &tenantIDStr, &scheduleIDStr, &occurrenceIDStr,
		&job.ScheduledTime, &job.Priority, &job.PartitionKey, &job.HandlerRef, &stateStr,
		&job.Payload, &job.TimeoutMs, &job.IdempotencyKey, &job.PartitionID,
		&job.Version, &job.CreatedAt, &job.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	var parseErr error
	job.ID, parseErr = ulid.Parse(jobIDStr)
	if parseErr != nil {
		return nil, fmt.Errorf("parse job_id: %w", parseErr)
	}
	job.TenantID, parseErr = ulid.Parse(tenantIDStr)
	if parseErr != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", parseErr)
	}
	job.ScheduleID, parseErr = ulid.Parse(scheduleIDStr)
	if parseErr != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", parseErr)
	}
	job.OccurrenceID, parseErr = ulid.Parse(occurrenceIDStr)
	if parseErr != nil {
		return nil, fmt.Errorf("parse occurrence_id: %w", parseErr)
	}
	job.State = domain.State(stateStr)

	return &job, nil
}

// Ensure pgxHistoryRepository implements HistoryRepository at compile time.
var _ HistoryRepository = (*pgxHistoryRepository)(nil)

// clampLimit applies default and max bounds to a limit value.
// Returns a limit in the range [1, 100] with default 20.
func clampLimit(limit int) int {
	if limit <= 0 {
		return 20
	}
	if limit > 100 {
		return 100
	}
	return limit
}
