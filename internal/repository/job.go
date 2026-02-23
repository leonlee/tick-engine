package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tickengine/tick-engine/internal/domain"
)

// JobRepository defines the data access interface for job materialization.
// This is the materialization subset of job operations -- execution operations
// (claim, complete, fail, retry) are added in Phase 5.
type JobRepository interface {
	// InsertInTx inserts a job within a transaction.
	// Uses ON CONFLICT (idempotency_key, schedule_id) DO NOTHING for idempotent inserts.
	// Returns (true, nil) if inserted, (false, nil) if duplicate.
	InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error)
}

// pgxJobRepository implements JobRepository using pgx.
type pgxJobRepository struct {
	pool *pgxpool.Pool
}

// NewJobRepository creates a new pgx-based job repository.
func NewJobRepository(pool *pgxpool.Pool) JobRepository {
	return &pgxJobRepository{pool: pool}
}

// InsertInTx inserts a job within a transaction using ON CONFLICT DO NOTHING
// for idempotent deduplication via the (idempotency_key, schedule_id) unique index.
func (r *pgxJobRepository) InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO jobs (
			job_id, tenant_id, schedule_id, occurrence_id,
			scheduled_time, priority, partition_key, state,
			payload, timeout_ms, idempotency_key, partition_id,
			version, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW(), NOW())
		ON CONFLICT (idempotency_key, schedule_id) DO NOTHING`,
		job.ID.String(), job.TenantID.String(), job.ScheduleID.String(), job.OccurrenceID.String(),
		job.ScheduledTime, job.Priority, job.PartitionKey, string(job.State),
		job.Payload, job.TimeoutMs, job.IdempotencyKey, job.PartitionID,
		job.Version,
	)
	if err != nil {
		return false, fmt.Errorf("insert job: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
