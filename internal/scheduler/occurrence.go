package scheduler

import (
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
)

// OccurrenceResult represents a computed occurrence time with metadata
// about whether DST adjustment was applied.
type OccurrenceResult struct {
	ScheduledTime time.Time
	IsDSTAdjusted bool
}

// ComputeOccurrences computes all pending occurrences for a schedule
// between its last checkpoint (last_fire_time or start_at) and now.
// It handles cron, interval, and one-time schedule types with
// timezone-aware evaluation and DST adjustment.
//
// maxCatchupWindow limits how far back to scan for missed occurrences.
// Occurrences older than maxCatchupWindow are silently dropped.
func ComputeOccurrences(def *domain.ScheduleDefinition, state *domain.ScheduleState, now time.Time, maxCatchupWindow time.Duration) []OccurrenceResult {
	return nil
}
