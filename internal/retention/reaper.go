// Package retention implements data retention purge operations for the
// tick-engine scheduler. The Reaper orchestrates periodic, lease-guarded
// purge cycles that consume the ReaperStore interface defined in
// reaper_store.go.
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
)

// ShutdownTimeoutError is returned when the reaper goroutine does not
// terminate within the configured shutdown timeout.
type ShutdownTimeoutError struct {
	Component string
	Timeout   time.Duration
}

func (e *ShutdownTimeoutError) Error() string {
	return fmt.Sprintf("%s did not shut down within %s", e.Component, e.Timeout)
}

// LeaseAcquirer abstracts lease acquisition for the reaper.
// Implemented by *partition.LeaseStore via AcquireNamed.
type LeaseAcquirer interface {
	AcquireNamed(ctx context.Context, resourceType, resourceID, holderID string, ttl time.Duration) (int64, error)
}

// ReaperConfig holds operational parameters for the Reaper lifecycle.
type ReaperConfig struct {
	PurgeInterval      time.Duration
	BatchSize          int
	MaxBatchesPerCycle int
	BatchSleepMs       int
	JobTTL             time.Duration
	DeadLetterTTL      time.Duration
	AuditLogTTL        time.Duration
	NodeID             string
	LeaseTTL           time.Duration
	ShutdownTimeout    time.Duration // How long Shutdown waits before returning error. Default: 30s.
}

// Reaper runs periodic data retention purge cycles with lease-based
// leader election. Only one node in the cluster runs a purge at a time.
type Reaper struct {
	store    ReaperStore
	leaseAcq LeaseAcquirer
	cfg      ReaperConfig
	logger   *slog.Logger

	// Shutdown coordination fields.
	stop chan struct{} // closed by Shutdown to signal Run
	done chan struct{} // closed by Run to signal completion
	once sync.Once
}

// NewReaper creates a new Reaper with the given configuration, store,
// lease acquirer, and logger.
func NewReaper(cfg ReaperConfig, store ReaperStore, leaseAcq LeaseAcquirer, logger *slog.Logger) *Reaper {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	return &Reaper{
		store:    store,
		leaseAcq: leaseAcq,
		cfg:      cfg,
		logger:   logger,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// Run starts the periodic purge loop. It blocks until ctx is cancelled
// or Shutdown is called. The done channel is closed when Run returns,
// signaling goroutine completion to Shutdown.
func (r *Reaper) Run(ctx context.Context) {
	defer close(r.done)

	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "retention_reaper"),
	)
	logger := observability.LogFromContext(ctx)

	ticker := time.NewTicker(r.cfg.PurgeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("retention reaper stopping") // nolint:bare-slog
			return
		case <-r.stop:
			logger.Info("retention reaper stopping") // nolint:bare-slog
			return
		case <-ticker.C:
			r.TryPurge(ctx)
		}
	}
}

// Shutdown cancels the Run goroutine and waits for it to exit. Returns nil
// on clean join, or *ShutdownTimeoutError if the goroutine does not
// terminate within the configured shutdown timeout.
func (r *Reaper) Shutdown() error {
	r.once.Do(func() { close(r.stop) })
	select {
	case <-r.done:
		return nil
	case <-time.After(r.cfg.ShutdownTimeout):
		return &ShutdownTimeoutError{Component: "retention_reaper", Timeout: r.cfg.ShutdownTimeout}
	}
}

// TryPurge attempts to acquire the reaper lease and run a purge cycle.
// If the lease is held by another node, the cycle is silently skipped.
// Exported for testing.
func (r *Reaper) TryPurge(ctx context.Context) {
	logger := observability.LogFromContext(ctx)

	_, err := r.leaseAcq.AcquireNamed(ctx, "reaper", "data-retention", r.cfg.NodeID, r.cfg.LeaseTTL)
	if err != nil {
		if errors.Is(err, partition.ErrLeaseHeldByOther) {
			logger.Debug("reaper lease held by another node, skipping purge cycle")
			return
		}
		logger.Error("failed to acquire reaper lease", "error", err)
		return
	}

	r.purge(ctx)
}

// entityPurge represents a single entity type's purge function binding.
type entityPurge struct {
	name     string
	purgeFunc func(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	cutoff   time.Time
}

// purge runs a single purge cycle across all entity types in FK-safe order.
func (r *Reaper) purge(ctx context.Context) {
	logger := observability.LogFromContext(ctx)
	start := time.Now()

	// Track total rows deleted per entity type.
	var runsDeleted, jobsDeleted, depsDeleted, dlDeleted, auditDeleted int64

	// Build ordered purge list (FK-safe: runs before jobs before dependencies).
	var entities []entityPurge

	if r.cfg.JobTTL > 0 {
		jobCutoff := time.Now().Add(-r.cfg.JobTTL)
		entities = append(entities,
			entityPurge{name: "runs", purgeFunc: r.store.PurgeTerminalRuns, cutoff: jobCutoff},
			entityPurge{name: "jobs", purgeFunc: r.store.PurgeTerminalJobs, cutoff: jobCutoff},
			entityPurge{name: "job_dependencies", purgeFunc: r.store.PurgeOrphanedDependencies, cutoff: jobCutoff},
		)
	}

	if r.cfg.DeadLetterTTL > 0 {
		dlCutoff := time.Now().Add(-r.cfg.DeadLetterTTL)
		entities = append(entities,
			entityPurge{name: "dead_letters", purgeFunc: r.store.PurgeDeadLetters, cutoff: dlCutoff},
		)
	}

	if r.cfg.AuditLogTTL > 0 {
		auditCutoff := time.Now().Add(-r.cfg.AuditLogTTL)
		entities = append(entities,
			entityPurge{name: "audit_log", purgeFunc: r.store.PurgeAuditLog, cutoff: auditCutoff},
		)
	}

	// Execute purges in order.
	for _, e := range entities {
		deleted, err := r.purgeBatches(ctx, e.name, e.purgeFunc, e.cutoff)
		if err != nil {
			logger.Error("purge entity failed", "entity", e.name, "error", err)
			// Best effort: continue with remaining entity types.
		}
		switch e.name {
		case "runs":
			runsDeleted = deleted
		case "jobs":
			jobsDeleted = deleted
		case "job_dependencies":
			depsDeleted = deleted
		case "dead_letters":
			dlDeleted = deleted
		case "audit_log":
			auditDeleted = deleted
		}
	}

	elapsed := time.Since(start)

	// Record metrics.
	observability.RetentionPurgeDuration.Observe(elapsed.Seconds())
	if runsDeleted > 0 {
		observability.RetentionRowsDeleted.WithLabelValues("runs").Add(float64(runsDeleted))
	}
	if jobsDeleted > 0 {
		observability.RetentionRowsDeleted.WithLabelValues("jobs").Add(float64(jobsDeleted))
	}
	if depsDeleted > 0 {
		observability.RetentionRowsDeleted.WithLabelValues("job_dependencies").Add(float64(depsDeleted))
	}
	if dlDeleted > 0 {
		observability.RetentionRowsDeleted.WithLabelValues("dead_letters").Add(float64(dlDeleted))
	}
	if auditDeleted > 0 {
		observability.RetentionRowsDeleted.WithLabelValues("audit_log").Add(float64(auditDeleted))
	}

	// Summary log: one line per cycle.
	totalDeleted := runsDeleted + jobsDeleted + depsDeleted + dlDeleted + auditDeleted
	if totalDeleted == 0 {
		logger.Debug("purge cycle complete (no rows deleted)", "duration", elapsed)
	} else {
		logger.Info("purge cycle complete",
			"runs", runsDeleted,
			"jobs", jobsDeleted,
			"dead_letters", dlDeleted,
			"audit_log", auditDeleted,
			"dependencies", depsDeleted,
			"duration", elapsed,
		)
	}
}

// purgeBatches runs batched deletes for a single entity type up to
// MaxBatchesPerCycle iterations. Returns total rows deleted.
func (r *Reaper) purgeBatches(ctx context.Context, entityName string, purgeFunc func(ctx context.Context, cutoff time.Time, limit int) (int64, error), cutoff time.Time) (int64, error) {
	logger := observability.LogFromContext(ctx)
	var totalDeleted int64

	for i := 0; i < r.cfg.MaxBatchesPerCycle; i++ {
		deleted, err := purgeFunc(ctx, cutoff, r.cfg.BatchSize)
		if err != nil {
			return totalDeleted, err
		}

		totalDeleted += deleted

		if deleted == 0 {
			break // No more rows to delete.
		}

		logger.Debug("purge batch complete",
			"entity", entityName,
			"batch", i+1,
			"deleted", deleted,
		)

		// Throttle between batches (not hot path -- time.Sleep is fine).
		if i < r.cfg.MaxBatchesPerCycle-1 && deleted > 0 {
			time.Sleep(time.Duration(r.cfg.BatchSleepMs) * time.Millisecond)
		}
	}

	return totalDeleted, nil
}
