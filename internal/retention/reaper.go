// Package retention implements data retention purge operations for the
// tick-engine scheduler. The Reaper orchestrates periodic, lease-guarded
// purge cycles that consume the ReaperStore interface defined in
// reaper_store.go.
package retention

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
)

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
}

// Reaper runs periodic data retention purge cycles with lease-based
// leader election. Only one node in the cluster runs a purge at a time.
type Reaper struct {
	store    ReaperStore
	leaseAcq LeaseAcquirer
	cfg      ReaperConfig
	logger   *slog.Logger
}

// NewReaper creates a new Reaper with the given configuration, store,
// lease acquirer, and logger.
func NewReaper(cfg ReaperConfig, store ReaperStore, leaseAcq LeaseAcquirer, logger *slog.Logger) *Reaper {
	if logger == nil {
		logger = slog.Default()
	}
	return &Reaper{
		store:    store,
		leaseAcq: leaseAcq,
		cfg:      cfg,
		logger:   logger,
	}
}

// Run starts the periodic purge loop. It blocks until ctx is cancelled.
// The first purge fires after PurgeInterval elapses (no immediate startup purge).
func (r *Reaper) Run(ctx context.Context) {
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
		case <-ticker.C:
			r.TryPurge(ctx)
		}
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
