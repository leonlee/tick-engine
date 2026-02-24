package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// DeadLetterFilters defines optional filters for dead-letter queries.
type DeadLetterFilters struct {
	ScheduleID *string    // filter by schedule_id
	Since      *time.Time // filter by created_at >= since
	Until      *time.Time // filter by created_at <= until
	Limit      int        // default 50, max 200
	Offset     int
}

// DeadLetterRepository defines the data access interface for dead-letter operations.
// Dead-letter entries capture terminal job failures for inspection and replay.
type DeadLetterRepository interface {
	// InsertInTx inserts a dead-letter entry within a transaction.
	// The metadata JSONB field should contain ALL run attempts with errors/timestamps.
	InsertInTx(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error

	// GetByID retrieves a single dead-letter entry. Tenant-scoped for isolation.
	GetByID(ctx context.Context, deadLetterID, tenantID string) (*domain.DeadLetter, error)

	// ListForTenant lists dead-letter entries for a tenant with optional filters.
	// Returns entries + total count for pagination.
	ListForTenant(ctx context.Context, tenantID string, filters DeadLetterFilters) ([]*domain.DeadLetter, int, error)

	// ReplayInTx creates a new job from a dead-letter entry within a transaction.
	// The caller generates the new job with a fresh idempotency key.
	// Inserts the new job and updates the dead-letter entry's replay_of field.
	ReplayInTx(ctx context.Context, tx pgx.Tx, deadLetterID, tenantID string, newJob *domain.Job) error

	// DeleteExpired deletes dead-letter entries where expires_at < before.
	// Returns the count of deleted entries. Used for retention cleanup.
	DeleteExpired(ctx context.Context, before time.Time) (int64, error)
}

// pgxDeadLetterRepository implements DeadLetterRepository using pgx.
type pgxDeadLetterRepository struct {
	pool *pgxpool.Pool
}

// NewDeadLetterRepository creates a new pgx-based dead-letter repository.
func NewDeadLetterRepository(pool *pgxpool.Pool) DeadLetterRepository {
	return &pgxDeadLetterRepository{pool: pool}
}

// InsertInTx inserts a dead-letter entry within a transaction.
func (r *pgxDeadLetterRepository) InsertInTx(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO dead_letters (
			dead_letter_id, tenant_id, job_id, schedule_id,
			final_error, final_state, attempt_count, metadata,
			created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())`,
		dl.ID.String(), dl.TenantID.String(), dl.JobID.String(), dl.ScheduleID.String(),
		dl.FinalError, dl.FinalState, dl.AttemptCount, dl.Metadata,
	)
	if err != nil {
		return fmt.Errorf("insert dead-letter: %w", err)
	}
	return nil
}

// GetByID retrieves a single dead-letter entry by ID, scoped to tenant for isolation.
func (r *pgxDeadLetterRepository) GetByID(ctx context.Context, deadLetterID, tenantID string) (*domain.DeadLetter, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT dead_letter_id, tenant_id, job_id, schedule_id,
		       final_error, final_state, attempt_count, metadata,
		       created_at
		FROM dead_letters
		WHERE dead_letter_id = $1 AND tenant_id = $2`,
		deadLetterID, tenantID,
	)

	dl, err := scanDeadLetterRow(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get dead-letter by id: %w", err)
	}
	return dl, nil
}

// ListForTenant lists dead-letter entries for a tenant with optional filters.
// Builds a dynamic WHERE clause following the AuditRepository.List pattern.
// Returns entries and total count for pagination.
func (r *pgxDeadLetterRepository) ListForTenant(ctx context.Context, tenantID string, filters DeadLetterFilters) ([]*domain.DeadLetter, int, error) {
	// Apply defaults and bounds for limit.
	limit := filters.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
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
	if filters.Since != nil {
		conditions = append(conditions, fmt.Sprintf("created_at >= $%d", argIdx))
		args = append(args, *filters.Since)
		argIdx++
	}
	if filters.Until != nil {
		conditions = append(conditions, fmt.Sprintf("created_at <= $%d", argIdx))
		args = append(args, *filters.Until)
		argIdx++
	}

	where := strings.Join(conditions, " AND ")

	query := fmt.Sprintf(`
		SELECT dead_letter_id, tenant_id, job_id, schedule_id,
		       final_error, final_state, attempt_count, metadata,
		       created_at,
		       COUNT(*) OVER() AS total_count
		FROM dead_letters
		WHERE %s
		ORDER BY created_at DESC
		OFFSET $%d LIMIT $%d`,
		where, argIdx, argIdx+1,
	)
	args = append(args, filters.Offset, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list dead-letters for tenant: %w", err)
	}
	defer rows.Close()

	var entries []*domain.DeadLetter
	var totalCount int

	for rows.Next() {
		dl, count, err := scanDeadLetterListRow(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan dead-letter list row: %w", err)
		}
		entries = append(entries, dl)
		totalCount = count
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate dead-letter rows: %w", err)
	}

	return entries, totalCount, nil
}

// ReplayInTx creates a new job from a dead-letter entry within a transaction.
// The new job has a fresh idempotency key (generated by the caller).
// Also updates the dead-letter entry to record the replay via replay_of column.
func (r *pgxDeadLetterRepository) ReplayInTx(ctx context.Context, tx pgx.Tx, deadLetterID, tenantID string, newJob *domain.Job) error {
	// Verify the dead-letter entry exists and belongs to the tenant.
	var exists bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM dead_letters
			WHERE dead_letter_id = $1 AND tenant_id = $2
		)`,
		deadLetterID, tenantID,
	).Scan(&exists)
	if err != nil {
		return fmt.Errorf("check dead-letter existence: %w", err)
	}
	if !exists {
		return ErrNotFound
	}

	// Insert the new job with fresh idempotency key.
	_, err = tx.Exec(ctx, `
		INSERT INTO jobs (
			job_id, tenant_id, schedule_id, occurrence_id,
			scheduled_time, priority, partition_key, handler_ref, state,
			payload, timeout_ms, idempotency_key, partition_id,
			version, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW(), NOW())`,
		newJob.ID.String(), newJob.TenantID.String(), newJob.ScheduleID.String(), newJob.OccurrenceID.String(),
		newJob.ScheduledTime, newJob.Priority, newJob.PartitionKey, newJob.HandlerRef, string(newJob.State),
		newJob.Payload, newJob.TimeoutMs, newJob.IdempotencyKey, newJob.PartitionID,
		newJob.Version,
	)
	if err != nil {
		return fmt.Errorf("insert replayed job: %w", err)
	}

	// Update the dead-letter entry to record the replay.
	tag, err := tx.Exec(ctx, `
		UPDATE dead_letters
		SET replay_of = $3
		WHERE dead_letter_id = $1 AND tenant_id = $2`,
		deadLetterID, tenantID, newJob.ID.String(),
	)
	if err != nil {
		return fmt.Errorf("update dead-letter replay_of: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update dead-letter replay_of: no matching dead-letter for id=%s tenant=%s", deadLetterID, tenantID)
	}

	return nil
}

// DeleteExpired deletes dead-letter entries where expires_at is before the given time.
// Returns the count of deleted rows. Used for retention cleanup.
func (r *pgxDeadLetterRepository) DeleteExpired(ctx context.Context, before time.Time) (int64, error) {
	tag, err := r.pool.Exec(ctx, `
		DELETE FROM dead_letters
		WHERE expires_at IS NOT NULL AND expires_at < $1`,
		before,
	)
	if err != nil {
		return 0, fmt.Errorf("delete expired dead-letters: %w", err)
	}
	return tag.RowsAffected(), nil
}

// scanDeadLetterRow scans a single DeadLetter from a QueryRow result.
func scanDeadLetterRow(row pgx.Row) (*domain.DeadLetter, error) {
	var (
		dl              domain.DeadLetter
		deadLetterIDStr string
		tenantIDStr     string
		jobIDStr        string
		scheduleIDStr   string
	)

	err := row.Scan(
		&deadLetterIDStr, &tenantIDStr, &jobIDStr, &scheduleIDStr,
		&dl.FinalError, &dl.FinalState, &dl.AttemptCount, &dl.Metadata,
		&dl.CreatedAt,
	)
	if err != nil {
		return nil, err
	}

	dl.ID, err = ulid.Parse(deadLetterIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse dead_letter_id: %w", err)
	}
	dl.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", err)
	}
	dl.JobID, err = ulid.Parse(jobIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse job_id: %w", err)
	}
	dl.ScheduleID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", err)
	}

	return &dl, nil
}

// scanDeadLetterListRow scans a single DeadLetter from list query results
// (includes COUNT(*) OVER() for total count).
func scanDeadLetterListRow(rows pgx.Rows) (*domain.DeadLetter, int, error) {
	var (
		dl              domain.DeadLetter
		deadLetterIDStr string
		tenantIDStr     string
		jobIDStr        string
		scheduleIDStr   string
		totalCount      int
	)

	err := rows.Scan(
		&deadLetterIDStr, &tenantIDStr, &jobIDStr, &scheduleIDStr,
		&dl.FinalError, &dl.FinalState, &dl.AttemptCount, &dl.Metadata,
		&dl.CreatedAt,
		&totalCount,
	)
	if err != nil {
		return nil, 0, err
	}

	dl.ID, err = ulid.Parse(deadLetterIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse dead_letter_id: %w", err)
	}
	dl.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse tenant_id: %w", err)
	}
	dl.JobID, err = ulid.Parse(jobIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse job_id: %w", err)
	}
	dl.ScheduleID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse schedule_id: %w", err)
	}

	return &dl, totalCount, nil
}

// Ensure pgxDeadLetterRepository implements DeadLetterRepository at compile time.
var _ DeadLetterRepository = (*pgxDeadLetterRepository)(nil)
