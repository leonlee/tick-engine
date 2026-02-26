package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// RecoveryScanner is the interface for scanning partitions on rebalance.
// Defined here to avoid circular import with dispatch package.
type RecoveryScanner interface {
	ScanPartitions(ctx context.Context, partitionIDs []int) error
}

// WheelManagerConfig configures the WheelManager.
type WheelManagerConfig struct {
	PromotionWindow       time.Duration
	DispatchQueueDepth    int
	RebalanceGracePeriod  time.Duration
	PromotionPollInterval time.Duration
}

// wheelState holds per-partition wheel, promoter, and cancellation.
type wheelState struct {
	wheel    *TimeWheel
	promoter *Promoter
	cancel   context.CancelFunc
}

// WheelManager orchestrates per-partition wheel lifecycle: creates wheels on
// acquire, runs tick goroutines, performs per-job DB re-check, pushes to dispatch
// queue, clears wheels on partition loss, and handles rebalance reconciliation.
//
// Implements partition.PartitionChangeListener (OnPartitionAcquired/OnPartitionLost).
type WheelManager struct {
	cfg             WheelManagerConfig
	owner           PartitionOwner
	store           PromotionStore
	stateChecker    ScheduleStateChecker
	skipper         JobSkipper
	dispatchQueue   *DispatchQueue
	recoveryScanner RecoveryScanner
	logger          *slog.Logger

	mu     sync.RWMutex
	wheels map[int]*wheelState
}

// NewWheelManager creates a new WheelManager.
func NewWheelManager(
	cfg WheelManagerConfig,
	owner PartitionOwner,
	store PromotionStore,
	stateChecker ScheduleStateChecker,
	skipper JobSkipper,
	dispatchQueue *DispatchQueue,
	recoveryScanner RecoveryScanner,
	logger *slog.Logger,
) *WheelManager {
	if logger == nil {
		logger = slog.Default()
	}
	return &WheelManager{
		cfg:             cfg,
		owner:           owner,
		store:           store,
		stateChecker:    stateChecker,
		skipper:         skipper,
		dispatchQueue:   dispatchQueue,
		recoveryScanner: recoveryScanner,
		logger:          logger,
		wheels:          make(map[int]*wheelState),
	}
}

// OnPartitionAcquired is called when a partition is acquired. It creates a
// wheel and promoter for the partition, waits the grace period, rebuilds from
// DB, runs recovery, then starts the tick goroutine and promoter loop.
func (wm *WheelManager) OnPartitionAcquired(ctx context.Context, partitionID int) {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "wheel_manager"),
		slog.Int("partition_id", partitionID),
	)
	logger := observability.LogFromContext(ctx)

	logger.Info("partition acquired, initializing wheel")

	// Create a partition-scoped context.
	partCtx, cancel := context.WithCancel(ctx)

	// Create a fresh TimeWheel anchored to now.
	wheel := NewTimeWheel(time.Now().UTC())

	// Create a Promoter for this partition.
	promoter := NewPromoter(PromoterConfig{
		LookaheadWindow: wm.cfg.PromotionWindow,
		PollInterval:    wm.cfg.PromotionPollInterval,
	}, partitionID, wm.store, wm.logger)

	ws := &wheelState{
		wheel:    wheel,
		promoter: promoter,
		cancel:   cancel,
	}

	// Wait grace period before touching in-flight jobs.
	select {
	case <-time.After(wm.cfg.RebalanceGracePeriod):
	case <-partCtx.Done():
		cancel()
		return
	}

	// Load current jobs from DB into wheel.
	now := time.Now().UTC()
	entries, err := wm.store.QueryUpcomingJobs(partCtx, partitionID, now, now.Add(wm.cfg.PromotionWindow), 1000)
	if err != nil {
		logger.Error("failed to query upcoming jobs for wheel rebuild",
			"error", err,
		)
	} else {
		for _, pe := range entries {
			we := promotionEntryToWheelEntry(pe)
			wheel.Add(we)
		}
	}

	// Reconcile in-flight jobs via recovery scanner.
	if wm.recoveryScanner != nil {
		if err := wm.recoveryScanner.ScanPartitions(partCtx, []int{partitionID}); err != nil {
			logger.Error("recovery scan failed during partition acquisition",
				"error", err,
			)
		}
	}

	// Register the wheel state.
	wm.mu.Lock()
	wm.wheels[partitionID] = ws
	wm.mu.Unlock()

	// Start tick goroutine.
	go wm.runTick(partCtx, partitionID, wheel, promoter)

	// Start promoter goroutine.
	go promoter.Run(partCtx)

	logger.Info("wheel initialized for partition",
		"wheel_size", wheel.Size(),
	)
}

// OnPartitionLost is called when a partition is lost. It cancels the partition
// context, clears the wheel, and removes it from the managed set.
func (wm *WheelManager) OnPartitionLost(partitionID int) {
	wm.mu.Lock()
	ws, ok := wm.wheels[partitionID]
	if ok {
		delete(wm.wheels, partitionID)
	}
	wm.mu.Unlock()

	if !ok {
		return
	}

	// Cancel context (stops tick goroutine and promoter).
	ws.cancel()

	// Clear the wheel.
	ws.wheel.Clear()

	// Reset metrics for this partition.
	pidStr := fmt.Sprintf("%d", partitionID)
	observability.TickDrift.WithLabelValues(pidStr).Set(0)
	observability.WheelSize.WithLabelValues(pidStr).Set(0)

	wm.logger.Info("wheel cleared for lost partition", // nolint:bare-slog -- lifecycle method, no ctx
		"partition_id", partitionID,
	)
}

// runTick is the per-partition tick goroutine. It fires every 1 second,
// drains the current slot, performs per-job DB re-check, and pushes to
// the dispatch queue.
func (wm *WheelManager) runTick(ctx context.Context, partitionID int, wheel *TimeWheel, promoter *Promoter) {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "wheel_manager"),
		slog.Int("partition_id", partitionID),
	)
	logger := observability.LogFromContext(ctx)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	pidStr := fmt.Sprintf("%d", partitionID)

	for {
		select {
		case <-ctx.Done():
			return
		case tickTime := <-ticker.C:
			// Check partition still owned via fencing token.
			if _, ok := wm.owner.FencingToken(partitionID); !ok {
				logger.Warn("partition no longer owned, stopping tick goroutine")
				return
			}

			// Drain current slot.
			entries := wheel.Tick()

			// Track tick drift.
			drift := time.Since(tickTime).Seconds()
			observability.TickDrift.WithLabelValues(pidStr).Set(drift)

			// Dispatch all entries in current tick before advancing.
			// Per CONTEXT.md: "Wheel dispatches ALL jobs in current tick
			// before advancing (no spill-to-next-tick)"
			for _, entry := range entries {
				wm.dispatchEntry(ctx, entry, partitionID)
			}

			// Update wheel size metric.
			observability.WheelSize.WithLabelValues(pidStr).Set(float64(wheel.Size()))

			// After each tick, also promote new entries into the wheel.
			// This runs the Promoter inline to load new DB entries.
			promoted, err := promoter.Promote(ctx)
			if err != nil {
				logger.Error("tick-driven promotion failed",
					"error", err,
				)
			} else {
				for _, pe := range promoted {
					we := promotionEntryToWheelEntry(pe)
					wheel.Add(we)
				}
			}
		}
	}
}

// dispatchEntry performs per-job DB re-check and pushes to dispatch queue.
func (wm *WheelManager) dispatchEntry(ctx context.Context, entry *WheelEntry, partitionID int) {
	scheduleID := entry.ScheduleID

	ctx = observability.WithCorrelation(ctx,
		slog.String("job_id", entry.Job.ID.String()),
		slog.String("schedule_id", scheduleID),
	)
	logger := observability.LogFromContext(ctx)

	// Per-job DB re-check: verify schedule is still active.
	active, err := wm.stateChecker.IsScheduleActive(ctx, scheduleID)
	if err != nil {
		logger.Error("dispatch-time schedule state check failed, skipping job for recovery",
			"error", err,
		)
		return
	}

	if !active {
		// Schedule is paused/cancelled: mark job as skipped in DB.
		if err := wm.skipper.SkipJob(ctx, entry.Job.ID.String(), scheduleID); err != nil {
			logger.Error("failed to skip job",
				"error", err,
			)
		}
		observability.DispatchRecheckSkipped.WithLabelValues(entry.Job.TenantID.String()).Inc()
		logger.Info("job skipped: schedule no longer active")
		return
	}

	// Schedule is active: push to dispatch queue.
	ok := wm.dispatchQueue.Push(&DispatchItem{
		Job:         entry.Job,
		HandlerRef:  entry.HandlerRef,
		RetryConfig: entry.RetryConfig,
	})
	if !ok {
		// Queue full: leave for recovery scanner. Per RESEARCH.md: ticker must not block.
		logger.Warn("dispatch queue full, job left for recovery")
	}
}

// NotifyPromotion is called by the materializer after creating jobs in DB.
// It triggers the promoter for the given partitions to load new jobs into wheels.
func (wm *WheelManager) NotifyPromotion(partitionIDs []int) {
	wm.mu.RLock()
	defer wm.mu.RUnlock()

	for _, pid := range partitionIDs {
		if ws, ok := wm.wheels[pid]; ok {
			ws.promoter.Notify()
		}
	}
}

// Stop cancels all partition contexts and closes the dispatch queue.
func (wm *WheelManager) Stop(ctx context.Context) {
	wm.mu.Lock()
	for pid, ws := range wm.wheels {
		ws.cancel()
		ws.wheel.Clear()
		delete(wm.wheels, pid)
	}
	wm.mu.Unlock()

	wm.dispatchQueue.Close()

	wm.logger.Info("wheel manager stopped") // nolint:bare-slog -- shutdown lifecycle
}

// promotionEntryToWheelEntry converts a repository.PromotionEntry to a WheelEntry.
func promotionEntryToWheelEntry(pe *repository.PromotionEntry) *WheelEntry {
	return &WheelEntry{
		Job: &domain.Job{
			ID:             pe.JobID,
			TenantID:       pe.TenantID,
			ScheduleID:     pe.ScheduleID,
			OccurrenceID:   pe.OccurrenceID,
			ScheduledTime:  pe.ScheduledTime,
			HandlerRef:     pe.HandlerRef,
			Payload:        pe.Payload,
			TimeoutMs:      pe.TimeoutMs,
			IdempotencyKey: pe.IdempotencyKey,
			PartitionID:    pe.PartitionID,
			State:          domain.JobStateQueued,
			CreatedAt:      pe.CreatedAt,
			UpdatedAt:      pe.CreatedAt,
		},
		ScheduleID:  pe.ScheduleID.String(),
		HandlerRef:  pe.HandlerRef,
		RetryConfig: pe.RetryConfig,
		ScheduledAt: pe.ScheduledTime,
	}
}

// OwnedPartitionIDs returns the list of partition IDs currently managed.
// Used for diagnostics.
func (wm *WheelManager) OwnedPartitionIDs() []int {
	wm.mu.RLock()
	defer wm.mu.RUnlock()

	ids := make([]int, 0, len(wm.wheels))
	for pid := range wm.wheels {
		ids = append(ids, pid)
	}
	return ids
}
