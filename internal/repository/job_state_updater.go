package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
)

// JobStateUpdater provides transactional job state mutation operations
// needed by the DAG dependency resolver. Separated from JobRepository
// because these methods use SELECT ... FOR UPDATE with expected-state
// guards and return tenant_id for metric recording.
type JobStateUpdater struct {
	pool *pgxpool.Pool
}

// NewJobStateUpdater creates a new JobStateUpdater.
func NewJobStateUpdater(pool *pgxpool.Pool) *JobStateUpdater {
	return &JobStateUpdater{pool: pool}
}

// TransitionJobInTx transitions a job from expectedState to newState within
// a transaction. Uses SELECT ... FOR UPDATE to prevent concurrent resolution
// races. Returns the job's tenant_id for metric recording and cascade
// propagation.
func (u *JobStateUpdater) TransitionJobInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, expectedState, newState domain.State) (tenantID string, err error) {
	// Lock the job row and verify state.
	err = tx.QueryRow(ctx, `
		SELECT tenant_id FROM jobs
		WHERE job_id = $1 AND schedule_id = $2 AND state = $3
		FOR UPDATE`,
		jobID, scheduleID, string(expectedState),
	).Scan(&tenantID)
	if err != nil {
		return "", &domain.ErrInvalidTransition{
			EntityType: "job",
			From:       expectedState,
			To:         newState,
		}
	}

	// Transition to new state.
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET state = $3, version = version + 1, updated_at = NOW()
		WHERE job_id = $1 AND schedule_id = $2`,
		jobID, scheduleID, string(newState),
	)
	if err != nil {
		return "", fmt.Errorf("transition job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return "", fmt.Errorf("transition job %s: no rows affected", jobID)
	}

	// Centralized PendingDepsGauge accounting at the state transition boundary.
	if newState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Inc()
	}
	if expectedState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Dec()
	}

	return tenantID, nil
}

// SetDepMetadataInTx writes upstream failure details to the job's
// dep_metadata column within a transaction.
func (u *JobStateUpdater) SetDepMetadataInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, metadata json.RawMessage) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET dep_metadata = $3
		WHERE job_id = $1 AND schedule_id = $2`,
		jobID, scheduleID, metadata,
	)
	if err != nil {
		return fmt.Errorf("set dep metadata for job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("set dep metadata: no job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}

// BoostPriorityInTx decreases the job's priority value (lower = higher
// priority) by boostAmount. Clamps at priority 0 (highest).
func (u *JobStateUpdater) BoostPriorityInTx(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, boostAmount int) error {
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET priority = GREATEST(0, priority - $3)
		WHERE job_id = $1 AND schedule_id = $2`,
		jobID, scheduleID, boostAmount,
	)
	if err != nil {
		return fmt.Errorf("boost priority for job %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("boost priority: no job found for job_id=%s schedule_id=%s", jobID, scheduleID)
	}
	return nil
}
