package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// JobRepository defines the data access interface for job operations.
// InsertInTx is for materialization (Phase 4). Execution methods (claim, complete,
// fail, retry, timeout, dead-letter, heartbeat, concurrency) are for the Dispatcher (Phase 5).
type JobRepository interface {
	// InsertInTx inserts a job within a transaction.
	// Uses ON CONFLICT (idempotency_key, schedule_id) DO NOTHING for idempotent inserts.
	// Returns (true, nil) if inserted, (false, nil) if duplicate.
	InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error)

	// ClaimQueuedJobs atomically claims up to limit queued jobs from the given
	// partitions using CTE + FOR UPDATE SKIP LOCKED. Transitions jobs to 'running'.
	// Returns the claimed jobs. Used for recovery and re-dispatch (EXEC-01).
	ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error)

	// UpdateHeartbeat updates last_heartbeat_at = NOW() for a running job.
	// Best-effort; Dispatcher calls periodically while handler executes.
	UpdateHeartbeat(ctx context.Context, jobID, scheduleID string) error

	// CompleteJob transitions a running job to 'succeeded'.
	// Uses WHERE state = 'running' guard for safety.
	CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error

	// FailJob transitions a running job to 'failed'.
	// Used when handler fails and retry may apply.
	FailJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error

	// RetryJob transitions a failed job back to 'queued' with a retry_at hint.
	// Enables the retry-after-failure flow (FAIL-01).
	RetryJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time) error

	// TimeoutJob transitions a running job to 'timed_out'.
	// Used when heartbeat detection identifies a stuck job.
	TimeoutJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error

	// DeadLetterJob transitions a job to 'dead_lettered'.
	// Terminal state after retry exhaustion.
	DeadLetterJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error

	// CountRunningForTenant returns the number of currently running jobs for a tenant.
	// Uses the idx_jobs_tenant_running partial index for efficiency.
	CountRunningForTenant(ctx context.Context, tenantID string) (int, error)

	// FindStaleRunningJobs finds running jobs with last_heartbeat_at < threshold
	// on specified partitions. Used for recovery scan (FAIL-03).
	FindStaleRunningJobs(ctx context.Context, partitionIDs []int, heartbeatThreshold time.Time) ([]*domain.Job, error)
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
			scheduled_time, priority, partition_key, handler_ref, state,
			payload, timeout_ms, idempotency_key, partition_id,
			version, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW(), NOW())
		ON CONFLICT (idempotency_key, schedule_id) DO NOTHING`,
		job.ID.String(), job.TenantID.String(), job.ScheduleID.String(), job.OccurrenceID.String(),
		job.ScheduledTime, job.Priority, job.PartitionKey, job.HandlerRef, string(job.State),
		job.Payload, job.TimeoutMs, job.IdempotencyKey, job.PartitionID,
		job.Version,
	)
	if err != nil {
		return false, fmt.Errorf("insert job: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimQueuedJobs atomically claims up to limit queued jobs from the given partitions
// using a CTE with SELECT FOR UPDATE SKIP LOCKED to avoid contention.
// The CTE selects queued jobs ordered by scheduled_time, then updates them to 'running'
// in a single round-trip.
func (r *pgxJobRepository) ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error) {
	rows, err := r.pool.Query(ctx, `
		WITH claimable AS (
			SELECT job_id, schedule_id
			FROM jobs
			WHERE state = 'queued'
			  AND partition_id = ANY($1)
			ORDER BY scheduled_time ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET state = 'running',
		    last_heartbeat_at = NOW(),
		    version = version + 1,
		    updated_at = NOW()
		FROM claimable c
		WHERE j.job_id = c.job_id AND j.schedule_id = c.schedule_id
		RETURNING j.job_id, j.tenant_id, j.schedule_id, j.occurrence_id,
		          j.scheduled_time, j.priority, j.partition_key, j.handler_ref, j.state,
		          j.payload, j.timeout_ms, j.idempotency_key, j.partition_id,
		          j.version, j.created_at, j.updated_at`,
		partitionIDs, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("claim queued jobs: %w", err)
	}
	defer rows.Close()

	var jobs []*domain.Job
	for rows.Next() {
		job, err := scanJobRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan claimed job: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed jobs: %w", err)
	}

	return jobs, nil
}

// UpdateHeartbeat updates last_heartbeat_at for a running job. Best-effort; errors
// are non-fatal since the Dispatcher retries on the next interval.
func (r *pgxJobRepository) UpdateHeartbeat(ctx context.Context, jobID, scheduleID string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET last_heartbeat_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("update heartbeat: %w", err)
	}
	return nil
}

// CompleteJob transitions a running job to succeeded state.
func (r *pgxJobRepository) CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'succeeded', version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("complete job: no running job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// FailJob transitions a running job to failed state.
func (r *pgxJobRepository) FailJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'failed', version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("fail job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("fail job: no running job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// RetryJob transitions a failed job back to queued state with a scheduled retry time.
// The scheduled_time is updated to retryAt so the job is picked up at the right time.
func (r *pgxJobRepository) RetryJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'queued', scheduled_time = $3,
		    version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'failed'`,
		jobID, scheduleID, retryAt,
	)
	if err != nil {
		return fmt.Errorf("retry job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("retry job: no failed job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// TimeoutJob transitions a running job to timed_out state.
func (r *pgxJobRepository) TimeoutJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'timed_out', version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state = 'running'`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("timeout job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("timeout job: no running job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// DeadLetterJob transitions a job to dead_lettered state. Accepts jobs in failed
// or timed_out state (terminal after retry exhaustion).
func (r *pgxJobRepository) DeadLetterJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = 'dead_lettered', version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2 AND state IN ('failed', 'timed_out')`,
		jobID, scheduleID,
	)
	if err != nil {
		return fmt.Errorf("dead-letter job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("dead-letter job: no failed or timed_out job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// CountRunningForTenant returns the count of running jobs for a tenant.
// Leverages the idx_jobs_tenant_running partial index (WHERE state = 'running').
func (r *pgxJobRepository) CountRunningForTenant(ctx context.Context, tenantID string) (int, error) {
	var count int
	err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM jobs
		WHERE tenant_id = $1 AND state = 'running'`,
		tenantID,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count running jobs for tenant: %w", err)
	}
	return count, nil
}

// FindStaleRunningJobs finds running jobs with last_heartbeat_at before the threshold
// on specified partitions. Used by the recovery scan to detect stuck/orphaned jobs.
func (r *pgxJobRepository) FindStaleRunningJobs(ctx context.Context, partitionIDs []int, heartbeatThreshold time.Time) ([]*domain.Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT job_id, tenant_id, schedule_id, occurrence_id,
		       scheduled_time, priority, partition_key, handler_ref, state,
		       payload, timeout_ms, idempotency_key, partition_id,
		       version, created_at, updated_at
		FROM jobs
		WHERE state = 'running'
		  AND partition_id = ANY($1)
		  AND (last_heartbeat_at IS NULL OR last_heartbeat_at < $2)
		ORDER BY scheduled_time ASC`,
		partitionIDs, heartbeatThreshold,
	)
	if err != nil {
		return nil, fmt.Errorf("find stale running jobs: %w", err)
	}
	defer rows.Close()

	var jobs []*domain.Job
	for rows.Next() {
		job, err := scanJobRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan stale running job: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stale running jobs: %w", err)
	}

	return jobs, nil
}

// scanJobRow scans a single Job from query results.
// Column order: job_id, tenant_id, schedule_id, occurrence_id, scheduled_time,
// priority, partition_key, handler_ref, state, payload, timeout_ms, idempotency_key,
// partition_id, version, created_at, updated_at.
func scanJobRow(rows pgx.Rows) (*domain.Job, error) {
	var (
		job            domain.Job
		jobIDStr       string
		tenantIDStr    string
		scheduleIDStr  string
		occurrenceIDStr string
		stateStr       string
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

	job.ID, err = ulid.Parse(jobIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse job_id: %w", err)
	}
	job.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", err)
	}
	job.ScheduleID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", err)
	}
	job.OccurrenceID, err = ulid.Parse(occurrenceIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse occurrence_id: %w", err)
	}
	job.State = domain.State(stateStr)

	return &job, nil
}

// Ensure pgxJobRepository implements JobRepository at compile time.
var _ JobRepository = (*pgxJobRepository)(nil)
