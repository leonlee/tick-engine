package dispatch

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
)

// RecoveryJobStore extends JobStore with methods needed for recovery scanning.
type RecoveryJobStore interface {
	JobStore
	FindStaleRunningJobs(ctx context.Context, partitionIDs []int, heartbeatThreshold time.Time) ([]*domain.Job, error)
	ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error)
}

// RetryConfigLoader loads the RetryConfig for a schedule.
// Returns (retryConfig, found, error). If the schedule is not found
// (deleted), returns (nil, false, nil) -- caller falls back to default.
type RetryConfigLoader interface {
	GetRetryConfig(ctx context.Context, scheduleID string) (json.RawMessage, bool, error)
}

// RecoveryScanner scans acquired partitions for stale running jobs and
// orphaned queued jobs. Called on partition acquisition/reassignment.
//
// Per CONTEXT.md:
// - "Re-scan and fail stale jobs" -- new partition owner fails running jobs
//   with expired heartbeats, retry policy handles the rest.
// - "Recover queued jobs too" -- new owner re-dispatches queued jobs from
//   dead node's partitions.
type RecoveryScanner struct {
	jobStore         RecoveryJobStore
	dispatcher       JobDispatcher
	txPool           TxBeginner
	retryLoader      RetryConfigLoader
	heartbeatTimeout time.Duration
	batchSize        int
	batchPause       time.Duration // Pause between batches to avoid retry storm (Pitfall 2)
	logger           *slog.Logger
}

// NewRecoveryScanner creates a new RecoveryScanner.
// The dispatcher is the unified JobDispatcher interface (in-process or WebSocket).
// The txPool is used by failStaleJob for transaction management, decoupled from
// the dispatcher to keep the interface narrow.
func NewRecoveryScanner(
	jobStore RecoveryJobStore,
	dispatcher JobDispatcher,
	txPool TxBeginner,
	retryLoader RetryConfigLoader,
	heartbeatTimeout time.Duration,
	batchSize int,
	logger *slog.Logger,
) *RecoveryScanner {
	if logger == nil {
		logger = slog.Default()
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	return &RecoveryScanner{
		jobStore:         jobStore,
		dispatcher:       dispatcher,
		txPool:           txPool,
		retryLoader:      retryLoader,
		heartbeatTimeout: heartbeatTimeout,
		batchSize:        batchSize,
		batchPause:       100 * time.Millisecond, // Small pause between batches
		logger:           logger,
	}
}

// ScanPartitions scans the given partition IDs for stale running jobs and
// orphaned queued jobs. Called when partitions are acquired.
//
// Processes in batches per RESEARCH.md recommendation (Pitfall 2: retry storm).
func (rs *RecoveryScanner) ScanPartitions(ctx context.Context, partitionIDs []int) error {
	if len(partitionIDs) == 0 {
		return nil
	}

	// Enrich context with component for structured logging.
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "recovery"),
	)
	logger := observability.LogFromContext(ctx)

	logger.Info("starting recovery scan",
		"partition_ids", partitionIDs,
	)

	// Step 1: Fail stale running jobs.
	staleCount, err := rs.failStaleRunningJobs(ctx, partitionIDs)
	if err != nil {
		return err
	}

	// Step 2: Re-dispatch orphaned queued jobs.
	queuedCount, err := rs.reDispatchQueuedJobs(ctx, partitionIDs)
	if err != nil {
		return err
	}

	logger.Info("recovery scan complete",
		"partition_ids", partitionIDs,
		"stale_jobs_failed", staleCount,
		"queued_jobs_dispatched", queuedCount,
	)

	return nil
}

// failStaleRunningJobs finds and fails running jobs with expired heartbeats.
func (rs *RecoveryScanner) failStaleRunningJobs(ctx context.Context, partitionIDs []int) (int, error) {
	logger := observability.LogFromContext(ctx)
	threshold := time.Now().UTC().Add(-rs.heartbeatTimeout)

	staleJobs, err := rs.jobStore.FindStaleRunningJobs(ctx, partitionIDs, threshold)
	if err != nil {
		logger.Error("failed to find stale running jobs",
			"partition_ids", partitionIDs,
			"error", err,
		)
		return 0, err
	}

	if len(staleJobs) == 0 {
		return 0, nil
	}

	logger.Info("found stale running jobs",
		"count", len(staleJobs),
		"partition_ids", partitionIDs,
	)

	// Process in batches with pauses to avoid retry storm.
	total := 0
	for i := 0; i < len(staleJobs); i += rs.batchSize {
		end := i + rs.batchSize
		if end > len(staleJobs) {
			end = len(staleJobs)
		}
		batch := staleJobs[i:end]

		for _, job := range batch {
			// Per-job correlation context.
			jobCtx := observability.WithCorrelation(ctx,
				slog.String("tenant_id", job.TenantID.String()),
				slog.String("schedule_id", job.ScheduleID.String()),
				slog.String("job_id", job.ID.String()),
				slog.Int("partition_id", job.PartitionID),
			)
			jobLogger := observability.LogFromContext(jobCtx)

			if err := rs.failStaleJob(ctx, job); err != nil {
				jobLogger.Error("failed to fail stale job", "error", err)
				continue // Best effort: continue with remaining jobs.
			}
			total++
		}

		// Pause between batches (unless this is the last batch).
		if end < len(staleJobs) {
			select {
			case <-ctx.Done():
				return total, ctx.Err()
			case <-time.After(rs.batchPause):
			}
		}
	}

	return total, nil
}

// failStaleJob transitions a single stale running job to timed_out.
func (rs *RecoveryScanner) failStaleJob(ctx context.Context, job *domain.Job) error {
	tx, err := rs.txPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Timeout the job (running -> timed_out).
	if err := rs.jobStore.TimeoutJob(ctx, tx, job.ID.String(), job.ScheduleID.String()); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

// reDispatchQueuedJobs claims and dispatches orphaned queued jobs.
func (rs *RecoveryScanner) reDispatchQueuedJobs(ctx context.Context, partitionIDs []int) (int, error) {
	logger := observability.LogFromContext(ctx)
	total := 0

	for {
		claimed, err := rs.jobStore.ClaimQueuedJobs(ctx, partitionIDs, rs.batchSize)
		if err != nil {
			logger.Error("failed to claim queued jobs",
				"partition_ids", partitionIDs,
				"error", err,
			)
			return total, err
		}

		if len(claimed) == 0 {
			break // No more queued jobs.
		}

		for _, job := range claimed {
			// Per-job correlation context.
			jobCtx := observability.WithCorrelation(ctx,
				slog.String("tenant_id", job.TenantID.String()),
				slog.String("schedule_id", job.ScheduleID.String()),
				slog.String("job_id", job.ID.String()),
				slog.Int("partition_id", job.PartitionID),
			)
			jobLogger := observability.LogFromContext(jobCtx)

			// Load the schedule's RetryConfig to preserve the owner's retry intent.
			var retryConfig json.RawMessage
			if rs.retryLoader != nil {
				rc, found, err := rs.retryLoader.GetRetryConfig(ctx, job.ScheduleID.String())
				if err != nil {
					jobLogger.Warn("failed to load retry config for recovered job, using default retry policy",
						"error", err,
					)
				} else if !found {
					jobLogger.Warn("schedule not found for recovered job, using default retry policy")
				} else {
					retryConfig = rc
				}
			}

			// Dispatch each claimed job. The dispatcher (JobDispatcher) handles execution.
			if err := rs.dispatcher.Dispatch(jobCtx, DispatchRequest{
				Job:         job,
				HandlerRef:  job.HandlerRef,
				RetryConfig: retryConfig,
			}); err != nil {
				jobLogger.Warn("dispatch failed for recovered job", "error", err)
			}
			total++
		}

		// Pause between batches.
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case <-time.After(rs.batchPause):
		}
	}

	return total, nil
}

// RunPeriodic runs a periodic recovery scan at the given interval.
// Checks only partitions owned by the given PartitionOwner.
// Adds jitter of 0-10s before first scan per RESEARCH.md recommendation.
func (rs *RecoveryScanner) RunPeriodic(ctx context.Context, ownedPartitions func() []int, interval time.Duration) {
	// Add startup jitter to prevent thundering herd after cluster restart.
	jitter := time.Duration(rand.Int64N(int64(10 * time.Second)))
	select {
	case <-ctx.Done():
		return
	case <-time.After(jitter):
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			partitions := ownedPartitions()
			if len(partitions) == 0 {
				continue
			}
			if err := rs.ScanPartitions(ctx, partitions); err != nil {
				rs.logger.Error("periodic recovery scan failed",
					"error", err,
				)
			}
		}
	}
}
