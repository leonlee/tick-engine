package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/repository"
)

// PromoterConfig configures the promotion pipeline.
type PromoterConfig struct {
	// LookaheadWindow is how far ahead of now to query for upcoming jobs.
	// Default: 2 minutes.
	LookaheadWindow time.Duration

	// PollInterval is the fallback periodic poll interval.
	// Event-driven notification is the primary trigger; this is the safety net.
	PollInterval time.Duration
}

// PromotionStore queries the DB for upcoming jobs within the promotion window.
// Implemented by repository.PromotionRepository.
type PromotionStore interface {
	QueryUpcomingJobs(ctx context.Context, partitionID int, from, to time.Time, limit int) ([]*repository.PromotionEntry, error)
}

// Promoter loads upcoming jobs from PostgreSQL for the WheelManager to insert
// into the memory wheel. It runs on two triggers:
//  1. Event-driven: materializer notifies via Notify() when new jobs are created
//  2. Periodic fallback: polls at PollInterval to catch missed events
//
// The Promoter does NOT directly add to the wheel -- it returns PromotionEntry
// slices via Promote(). The WheelManager (Plan 03) calls Promote() and converts
// entries to WheelEntry before adding to wheel. This decouples the Promoter
// from the TimeWheel.
type Promoter struct {
	cfg         PromoterConfig
	partitionID int
	store       PromotionStore
	notifyCh    chan struct{}
	logger      *slog.Logger
}

// NewPromoter creates a new Promoter for a partition.
func NewPromoter(cfg PromoterConfig, partitionID int, store PromotionStore, logger *slog.Logger) *Promoter {
	if logger == nil {
		logger = slog.Default()
	}
	return &Promoter{
		cfg:         cfg,
		partitionID: partitionID,
		store:       store,
		notifyCh:    make(chan struct{}, 1),
		logger:      logger,
	}
}

// Run starts the promotion loop. It blocks until the context is cancelled.
// The loop performs an initial promotion on startup, then responds to either
// event-driven notifications or periodic poll ticks.
func (p *Promoter) Run(ctx context.Context) {
	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "promoter"),
		slog.Int("partition_id", p.partitionID),
	)
	logger := observability.LogFromContext(ctx)

	// Initial promotion on startup.
	if _, err := p.Promote(ctx); err != nil {
		logger.Error("initial promotion failed",
			"error", err,
		)
	}

	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-p.notifyCh:
			if _, err := p.Promote(ctx); err != nil {
				logger.Error("event-driven promotion failed",
					"error", err,
				)
			}
		case <-ticker.C:
			if _, err := p.Promote(ctx); err != nil {
				logger.Error("poll promotion failed",
					"error", err,
				)
			}
		}
	}
}

// Notify triggers an event-driven promotion cycle. Non-blocking: if a
// notification is already pending, the new one is dropped (the upcoming
// promote call will pick up all current entries anyway).
func (p *Promoter) Notify() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
		// Channel full -- promotion already pending.
	}
}

// Promote queries the DB for upcoming jobs within the lookahead window
// and returns them for the WheelManager to load into the wheel.
func (p *Promoter) Promote(ctx context.Context) ([]*repository.PromotionEntry, error) {
	now := time.Now().UTC()
	to := now.Add(p.cfg.LookaheadWindow)

	entries, err := p.store.QueryUpcomingJobs(ctx, p.partitionID, now, to, 1000)
	if err != nil {
		return nil, err
	}

	if len(entries) > 0 {
		partitionLabel := fmt.Sprintf("%d", p.partitionID)
		for _, entry := range entries {
			latency := time.Since(entry.ScheduledTime).Seconds()
			observability.PromotionLatency.WithLabelValues(partitionLabel).Observe(latency)
		}

		p.logger.Debug("promoted jobs into window",
			"partition_id", p.partitionID,
			"count", len(entries),
			"from", now,
			"to", to,
		)
	}

	return entries, nil
}
