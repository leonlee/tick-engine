package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

// PromotionEntry represents a job promoted from DB into the memory wheel.
// Returned by QueryUpcomingJobs and consumed by the scheduler's Promoter.
// Follows the DueSchedule pattern: repository owns the type, scheduler imports it.
type PromotionEntry struct {
	JobID          ulid.ULID
	TenantID       ulid.ULID
	ScheduleID     ulid.ULID
	OccurrenceID   ulid.ULID
	ScheduledTime  time.Time
	HandlerRef     string
	Payload        json.RawMessage
	TimeoutMs      int64
	IdempotencyKey string
	PartitionID    int
	RetryConfig    json.RawMessage
	CreatedAt      time.Time
}

// PromotionRepository provides DB access for the promotion pipeline and
// dispatch-time schedule state checks. Implements the scheduler package's
// PromotionStore, ScheduleStateChecker, and JobSkipper interfaces.
type PromotionRepository struct {
	pool *pgxpool.Pool
}

// NewPromotionRepository creates a new PromotionRepository.
func NewPromotionRepository(pool *pgxpool.Pool) *PromotionRepository {
	return &PromotionRepository{pool: pool}
}

// QueryUpcomingJobs returns queued jobs for a partition within the specified
// time range. Uses the existing idx_jobs_partition_queued partial index on
// (partition_id, scheduled_time) WHERE state = 'queued' for efficient lookups.
// Results are ordered by scheduled_time ASC, created_at ASC for FIFO dispatch.
func (r *PromotionRepository) QueryUpcomingJobs(ctx context.Context, partitionID int, from, to time.Time, limit int) ([]*PromotionEntry, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT j.job_id, j.tenant_id, j.schedule_id, j.occurrence_id,
		       j.scheduled_time, j.handler_ref, j.payload, j.timeout_ms,
		       j.idempotency_key, j.partition_id, j.created_at,
		       d.retry_config
		FROM jobs j
		JOIN schedule_definitions d ON j.schedule_id = d.schedule_id
		WHERE j.partition_id = $1
		  AND j.state = 'queued'
		  AND j.scheduled_time >= $2
		  AND j.scheduled_time < $3
		ORDER BY j.scheduled_time ASC, j.created_at ASC
		LIMIT $4`,
		partitionID, from, to, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query upcoming jobs: %w", err)
	}
	defer rows.Close()

	var entries []*PromotionEntry
	for rows.Next() {
		entry, err := scanPromotionEntry(rows)
		if err != nil {
			return nil, fmt.Errorf("scan promotion entry: %w", err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate promotion entries: %w", err)
	}

	return entries, nil
}

// IsScheduleActive checks if a schedule is still in active state via a single
// PK lookup on schedule_states. Per CONTEXT.md: mandatory per-job dispatch-time
// re-check, not batched. Sub-millisecond per RESEARCH.md Pitfall 2.
func (r *PromotionRepository) IsScheduleActive(ctx context.Context, scheduleID string) (bool, error) {
	var state string
	err := r.pool.QueryRow(ctx, `
		SELECT state FROM schedule_states
		WHERE schedule_id = $1`,
		scheduleID,
	).Scan(&state)
	if err != nil {
		if err == pgx.ErrNoRows {
			return false, nil
		}
		return false, fmt.Errorf("check schedule active: %w", err)
	}
	return state == "active", nil
}

// SkipJob transitions a queued job to 'skipped' state. Per CONTEXT.md:
// "Promoted jobs from paused/cancelled schedules marked as 'skipped' in DB
// (queryable, not silently dropped)." If rows affected is 0, the job already
// transitioned (not an error, just a no-op logged by the caller).
func (r *PromotionRepository) SkipJob(ctx context.Context, jobID, scheduleID string) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET state = 'skipped', updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'queued'`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("skip job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Job already transitioned -- not an error. Caller should log.
		return nil
	}
	return nil
}

// scanPromotionEntry scans a single PromotionEntry from query results.
// Column order matches the QueryUpcomingJobs SELECT.
func scanPromotionEntry(rows pgx.Rows) (*PromotionEntry, error) {
	var (
		entry           PromotionEntry
		jobIDStr        string
		tenantIDStr     string
		scheduleIDStr   string
		occurrenceIDStr string
	)

	err := rows.Scan(
		&jobIDStr, &tenantIDStr, &scheduleIDStr, &occurrenceIDStr,
		&entry.ScheduledTime, &entry.HandlerRef, &entry.Payload, &entry.TimeoutMs,
		&entry.IdempotencyKey, &entry.PartitionID, &entry.CreatedAt,
		&entry.RetryConfig,
	)
	if err != nil {
		return nil, err
	}

	entry.JobID, err = ulid.Parse(jobIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse job_id: %w", err)
	}
	entry.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", err)
	}
	entry.ScheduleID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", err)
	}
	entry.OccurrenceID, err = ulid.Parse(occurrenceIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse occurrence_id: %w", err)
	}

	return &entry, nil
}
