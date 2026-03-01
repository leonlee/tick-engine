package dag

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// ShutdownTimeoutError is returned when a background goroutine does not
// terminate within the configured shutdown timeout.
type ShutdownTimeoutError struct {
	Component string
	Timeout   time.Duration
}

func (e *ShutdownTimeoutError) Error() string {
	return fmt.Sprintf("%s did not shut down within %s", e.Component, e.Timeout)
}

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

	// Shutdown coordination fields.
	stop            chan struct{} // closed by Shutdown to signal Run
	done            chan struct{} // closed by Run to signal completion
	once            sync.Once
	shutdownTimeout time.Duration // configurable hard timeout, default 30s
}

// NewDepTimeoutSweep creates a new DepTimeoutSweep. The shutdownTimeout
// parameter controls how long Shutdown() waits for the Run goroutine to
// exit before returning ShutdownTimeoutError. If zero, defaults to 30s.
func NewDepTimeoutSweep(
	depStore SweepStore,
	jobUpdater JobStateUpdater,
	txPool TxBeginner,
	depTimeoutMs int64,
	sweepInterval time.Duration,
	shutdownTimeout time.Duration,
	hook CompletionHook,
	logger *slog.Logger,
) *DepTimeoutSweep {
	if logger == nil {
		logger = slog.Default()
	}
	if sweepInterval <= 0 {
		sweepInterval = 10 * time.Second
	}
	if shutdownTimeout <= 0 {
		shutdownTimeout = 30 * time.Second
	}
	return &DepTimeoutSweep{
		depStore:        depStore,
		jobUpdater:      jobUpdater,
		txPool:          txPool,
		depTimeoutMs:    depTimeoutMs,
		sweepInterval:   sweepInterval,
		completionHook:  hook,
		logger:          logger,
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
		shutdownTimeout: shutdownTimeout,
	}
}

// Run starts the periodic timeout sweep. It blocks until ctx is cancelled
// or Shutdown is called. The done channel is closed when Run returns,
// signaling goroutine completion to Shutdown.
func (s *DepTimeoutSweep) Run(ctx context.Context) {
	defer close(s.done)

	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "dag_sweep"),
	)
	logger := observability.LogFromContext(ctx)

	ticker := time.NewTicker(s.sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return
		case <-ticker.C:
			expired, err := s.sweep(ctx)
			if err != nil {
				logger.Error("dep timeout sweep failed", "error", err)
				continue
			}
			s.logger.Debug("dep timeout sweep completed", "expired", expired)
		}
	}
}

// Shutdown cancels the Run goroutine and waits for it to exit. Returns nil
// on clean join, or *ShutdownTimeoutError if the goroutine does not
// terminate within the configured shutdown timeout.
func (s *DepTimeoutSweep) Shutdown() error {
	s.once.Do(func() { close(s.stop) })
	select {
	case <-s.done:
		return nil
	case <-time.After(s.shutdownTimeout):
		return &ShutdownTimeoutError{Component: "dag_sweep", Timeout: s.shutdownTimeout}
	}
}

// sweep performs a single pass: finds and transitions expired pending_deps jobs.
func (s *DepTimeoutSweep) sweep(ctx context.Context) (int, error) {
	logger := observability.LogFromContext(ctx)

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
			logger.Error("failed to timeout pending_deps job",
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
	ctx = observability.WithCorrelation(ctx,
		slog.String("job_id", pdj.JobID),
		slog.String("schedule_id", pdj.ScheduleID),
	)
	logger := observability.LogFromContext(ctx)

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
			logger.Error("cascade dep_failed failed after timeout",
				"error", err,
			)
			// Non-fatal: the job is already dep_failed.
		}
	}

	logger.Info("dep timeout expired",
		"tenant_id", pdj.TenantID,
	)

	return nil
}
