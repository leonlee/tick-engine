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

// RunRepository defines the data access interface for execution attempt tracking.
// Each run represents a single execution attempt of a job.
type RunRepository interface {
	// InsertRun inserts a new run record when execution starts.
	InsertRun(ctx context.Context, tx pgx.Tx, run *domain.Run) error

	// CompleteRun sets state = 'completed', ended_at = NOW(), and result_code.
	CompleteRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, resultCode *string) error

	// FailRun sets state = 'aborted', ended_at = NOW(), error, result_code, and retry_at.
	FailRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, errMsg string, resultCode *string, retryAt *time.Time) error

	// ListByJobID returns all runs for a job, ordered by attempt ASC.
	// Used for building dead-letter metadata with full execution history.
	ListByJobID(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error)
}

// pgxRunRepository implements RunRepository using pgx.
type pgxRunRepository struct {
	pool *pgxpool.Pool
}

// NewRunRepository creates a new pgx-based run repository.
func NewRunRepository(pool *pgxpool.Pool) RunRepository {
	return &pgxRunRepository{pool: pool}
}

// InsertRun inserts a new run record within a transaction.
func (r *pgxRunRepository) InsertRun(ctx context.Context, tx pgx.Tx, run *domain.Run) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO runs (
			run_id, job_id, schedule_id, tenant_id,
			attempt, state, started_at, ended_at,
			result_code, error, retry_at,
			version, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW(), NOW())`,
		run.ID.String(), run.JobID.String(), run.ScheduleID.String(), run.TenantID.String(),
		run.Attempt, string(run.State), run.StartedAt, run.EndedAt,
		run.ResultCode, run.Error, run.RetryAt,
		run.Version,
	)
	if err != nil {
		return fmt.Errorf("insert run: %w", err)
	}
	return nil
}

// CompleteRun transitions a run to completed state with ended_at and optional result_code.
func (r *pgxRunRepository) CompleteRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, resultCode *string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE runs
		SET state = 'completed', ended_at = NOW(), result_code = $3,
		    version = version + 1, updated_at = NOW()
		WHERE run_id = $1 AND schedule_id = $2 AND state = 'started'`,
		runID, scheduleID, resultCode,
	)
	if err != nil {
		return fmt.Errorf("complete run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("complete run: no started run found for run_id=%s schedule_id=%s", runID, scheduleID)
	}
	return nil
}

// FailRun transitions a run to aborted state with error details and optional retry info.
func (r *pgxRunRepository) FailRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, errMsg string, resultCode *string, retryAt *time.Time) error {
	tag, err := tx.Exec(ctx, `
		UPDATE runs
		SET state = 'aborted', ended_at = NOW(), error = $3, result_code = $4, retry_at = $5,
		    version = version + 1, updated_at = NOW()
		WHERE run_id = $1 AND schedule_id = $2 AND state = 'started'`,
		runID, scheduleID, errMsg, resultCode, retryAt,
	)
	if err != nil {
		return fmt.Errorf("fail run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("fail run: no started run found for run_id=%s schedule_id=%s", runID, scheduleID)
	}
	return nil
}

// ListByJobID returns all runs for a job ordered by attempt ascending.
// Used to build the full execution history for dead-letter metadata.
func (r *pgxRunRepository) ListByJobID(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT run_id, job_id, schedule_id, tenant_id,
		       attempt, state, started_at, ended_at,
		       result_code, error, retry_at,
		       version, created_at, updated_at
		FROM runs
		WHERE job_id = $1 AND schedule_id = $2
		ORDER BY attempt ASC`,
		jobID, scheduleID,
	)
	if err != nil {
		return nil, fmt.Errorf("list runs by job_id: %w", err)
	}
	defer rows.Close()

	var runs []*domain.Run
	for rows.Next() {
		run, err := scanRunRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan run row: %w", err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate run rows: %w", err)
	}

	return runs, nil
}

// scanRunRow scans a single Run from query results.
func scanRunRow(rows pgx.Rows) (*domain.Run, error) {
	var (
		run           domain.Run
		runIDStr      string
		jobIDStr      string
		scheduleIDStr string
		tenantIDStr   string
		stateStr      string
	)

	err := rows.Scan(
		&runIDStr, &jobIDStr, &scheduleIDStr, &tenantIDStr,
		&run.Attempt, &stateStr, &run.StartedAt, &run.EndedAt,
		&run.ResultCode, &run.Error, &run.RetryAt,
		&run.Version, &run.CreatedAt, &run.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	run.ID, err = ulid.Parse(runIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse run_id: %w", err)
	}
	run.JobID, err = ulid.Parse(jobIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse job_id: %w", err)
	}
	run.ScheduleID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse schedule_id: %w", err)
	}
	run.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", err)
	}
	run.State = domain.State(stateStr)

	return &run, nil
}

// Ensure pgxRunRepository implements RunRepository at compile time.
var _ RunRepository = (*pgxRunRepository)(nil)
