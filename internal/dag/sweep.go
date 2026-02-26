package dag

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// SweepStore abstracts the repository operations needed by the timeout sweep.
type SweepStore interface {
	FindPendingDepsJobsPastDeadline(ctx context.Context, depTimeoutDefaultMs int64) ([]repository.PendingDepsJob, error)
}

// DepTimeoutSweep periodically scans for jobs stuck in pending_deps beyond
// their configurable timeout and transitions them to dep_failed.
// Follows the RecoveryScanner.RunPeriodic pattern from dispatch/recovery.go.
type DepTimeoutSweep struct {
	depStore       SweepStore
	jobUpdater     JobStateUpdater
	txPool         TxBeginner
	depTimeoutMs   int64         // Default timeout in milliseconds
	sweepInterval  time.Duration // Default: 10s
	completionHook CompletionHook
	logger         *slog.Logger
}

// NewDepTimeoutSweep creates a new DepTimeoutSweep.
func NewDepTimeoutSweep(
	depStore SweepStore,
	jobUpdater JobStateUpdater,
	txPool TxBeginner,
	depTimeoutMs int64,
	sweepInterval time.Duration,
	hook CompletionHook,
	logger *slog.Logger,
) *DepTimeoutSweep {
	if logger == nil {
		logger = slog.Default()
	}
	if sweepInterval <= 0 {
		sweepInterval = 10 * time.Second
	}
	return &DepTimeoutSweep{
		depStore:       depStore,
		jobUpdater:     jobUpdater,
		txPool:         txPool,
		depTimeoutMs:   depTimeoutMs,
		sweepInterval:  sweepInterval,
		completionHook: hook,
		logger:         logger,
	}
}

// Run starts the periodic timeout sweep. It blocks until ctx is cancelled.
func (s *DepTimeoutSweep) Run(ctx context.Context) {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "dep_timeout_sweep"),
	)

	ticker := time.NewTicker(s.sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expired, err := s.sweep(ctx)
			if err != nil {
				s.logger.Error("dep timeout sweep failed", "error", err)
				continue
			}
			s.logger.Debug("dep timeout sweep completed", "expired", expired)
		}
	}
}

// sweep performs a single pass: finds and transitions expired pending_deps jobs.
func (s *DepTimeoutSweep) sweep(ctx context.Context) (int, error) {
	jobs, err := s.depStore.FindPendingDepsJobsPastDeadline(ctx, s.depTimeoutMs)
	if err != nil {
		return 0, fmt.Errorf("find expired jobs: %w", err)
	}

	if len(jobs) == 0 {
		return 0, nil
	}

	expired := 0
	for _, pdj := range jobs {
		if err := s.timeoutJob(ctx, pdj); err != nil {
			s.logger.Error("failed to timeout pending_deps job",
				"job_id", pdj.JobID,
				"schedule_id", pdj.ScheduleID,
				"error", err,
			)
			continue // Best effort: continue with remaining jobs.
		}
		expired++
	}

	return expired, nil
}

// timeoutJob transitions a single job from pending_deps to dep_failed,
// sets timeout metadata, and cascades via the completion hook.
func (s *DepTimeoutSweep) timeoutJob(ctx context.Context, pdj repository.PendingDepsJob) error {
	tx, err := s.txPool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// SELECT ... FOR UPDATE to prevent race with resolver.
	// Re-check state is still pending_deps after acquiring the lock.
	_, err = s.jobUpdater.TransitionJobInTx(ctx, tx, pdj.JobID, pdj.ScheduleID, domain.JobStatePendingDeps, domain.JobStateDepFailed)
	if err != nil {
		// State changed between query and lock (race with resolver) -- skip.
		return fmt.Errorf("transition to dep_failed: %w", err)
	}

	// Set dep_metadata with timeout reason.
	metadata, _ := json.Marshal(map[string]interface{}{
		"reason":     "dep_timeout",
		"timeout_ms": s.depTimeoutMs,
	})
	if err := s.jobUpdater.SetDepMetadataInTx(ctx, tx, pdj.JobID, pdj.ScheduleID, metadata); err != nil {
		return fmt.Errorf("set dep metadata: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	// Increment timeout metric. PendingDepsGauge Dec is handled centrally by TransitionJobInTx.
	observability.DepTimeoutTotal.Inc()

	// Cascade dep_failed to downstream dependents.
	if s.completionHook != nil {
		if err := s.completionHook.OnJobCompleted(ctx, pdj.JobID, pdj.ScheduleID, pdj.TenantID, domain.JobStateDepFailed); err != nil {
			s.logger.Error("cascade dep_failed failed after timeout",
				"job_id", pdj.JobID,
				"error", err,
			)
			// Non-fatal: the job is already dep_failed.
		}
	}

	s.logger.Info("dep timeout expired",
		"job_id", pdj.JobID,
		"schedule_id", pdj.ScheduleID,
		"tenant_id", pdj.TenantID,
	)

	return nil
}
