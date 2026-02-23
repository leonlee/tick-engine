package scheduler

import (
	"time"

	"github.com/robfig/cron/v3"
	"github.com/tickengine/tick-engine/internal/domain"
)

// OccurrenceResult represents a computed occurrence time with metadata
// about whether DST adjustment was applied.
type OccurrenceResult struct {
	ScheduledTime time.Time
	IsDSTAdjusted bool
}

// cronParser uses the standard 5-field cron format (minute hour dom month dow)
// with descriptor support (@hourly, @daily, etc.).
var cronParser = cron.NewParser(
	cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// ComputeOccurrences computes all pending occurrences for a schedule
// between its last checkpoint (last_fire_time or start_at) and now.
// It handles cron, interval, and one-time schedule types with
// timezone-aware evaluation and DST adjustment.
//
// maxCatchupWindow limits how far back to scan for missed occurrences.
// Occurrences older than maxCatchupWindow are silently dropped.
func ComputeOccurrences(def *domain.ScheduleDefinition, state *domain.ScheduleState, now time.Time, maxCatchupWindow time.Duration) []OccurrenceResult {
	loc, err := time.LoadLocation(def.Timezone)
	if err != nil {
		// Every schedule MUST have a valid timezone. If invalid,
		// return no occurrences rather than panic.
		return nil
	}

	// Determine scan start.
	var from time.Time
	if state.LastFireTime != nil {
		from = *state.LastFireTime
	} else if def.StartAt != nil {
		from = *def.StartAt
	} else {
		from = def.CreatedAt
	}

	// Apply max catchup window: advance from if too far in the past.
	if maxCatchupWindow > 0 && now.Sub(from) > maxCatchupWindow {
		from = now.Add(-maxCatchupWindow)
	}

	switch def.Type {
	case "cron":
		return computeCronOccurrences(def, from, now, loc)
	case "interval":
		return computeIntervalOccurrences(def, from, now, loc)
	case "one_time":
		return computeOneTimeOccurrence(def, state, now)
	default:
		return nil
	}
}

// computeCronOccurrences iterates cron occurrences from the cursor to now,
// adjusting for DST gaps and filtering fall-back overlaps.
//
// robfig/cron v3 silently skips gap times (per their README: "jobs scheduled
// during daylight-savings leap-ahead transitions will not be run"). We detect
// skipped days and generate gap-adjusted occurrences.
func computeCronOccurrences(def *domain.ScheduleDefinition, from, now time.Time, loc *time.Location) []OccurrenceResult {
	if def.CronExpr == nil {
		return nil
	}

	sched, err := cronParser.Parse(*def.CronExpr)
	if err != nil {
		return nil
	}

	var results []OccurrenceResult
	cursor := from

	for {
		next := sched.Next(cursor)
		if next.After(now) {
			// Before breaking, check if there's a gap-adjusted occurrence
			// between cursor and now that the cron library skipped.
			gapOcc := findGapOccurrence(sched, cursor, now, loc)
			if gapOcc != nil {
				results = append(results, *gapOcc)
			}
			break
		}

		// Respect ends_at.
		if def.EndAt != nil && next.After(*def.EndAt) {
			break
		}

		// Check if the cron library skipped a day due to DST gap.
		// If there are missing days between cursor and next, check
		// each skipped day for gap-adjusted occurrences.
		gapOccs := findGapOccurrencesBetween(sched, cursor, next, loc)
		for _, g := range gapOccs {
			if !g.ScheduledTime.After(now) && (def.EndAt == nil || !g.ScheduledTime.After(*def.EndAt)) {
				results = append(results, g)
			}
		}

		// Convert to the schedule's timezone for DST analysis.
		nextLocal := next.In(loc)

		// Check for fall-back overlap: fire once at the first pass only.
		// If the occurrence is in the second pass (standard time after
		// clocks fell back), skip it.
		if IsInFallBackOverlap(nextLocal, loc) {
			cursor = next
			continue
		}

		results = append(results, OccurrenceResult{
			ScheduledTime: next,
			IsDSTAdjusted: false,
		})
		cursor = next
	}

	return results
}

// findGapOccurrence checks if there's a DST gap-adjusted occurrence
// between cursor and limit. Returns nil if none found.
func findGapOccurrence(sched cron.Schedule, cursor, limit time.Time, loc *time.Location) *OccurrenceResult {
	results := findGapOccurrencesBetween(sched, cursor, limit, loc)
	for i := range results {
		if !results[i].ScheduledTime.After(limit) {
			return &results[i]
		}
	}
	return nil
}

// findGapOccurrencesBetween checks each day between start and end for
// skipped DST gap occurrences. The cron library skips gap times entirely,
// so we check each day's expected cron slot using IsInDSTGap.
func findGapOccurrencesBetween(sched cron.Schedule, start, end time.Time, loc *time.Location) []OccurrenceResult {
	var results []OccurrenceResult

	// Walk day by day from start to end, checking if the cron's intended
	// fire time on each day falls in a DST gap.
	startLocal := start.In(loc)
	endLocal := end.In(loc)

	// Get what the cron schedule would fire: use Next on the day before midnight.
	day := time.Date(startLocal.Year(), startLocal.Month(), startLocal.Day(), 0, 0, 0, 0, loc)
	endDay := time.Date(endLocal.Year(), endLocal.Month(), endLocal.Day(), 23, 59, 59, 0, loc)

	for day.Before(endDay) {
		// Get the cron's intended fire time for this day by asking Next
		// from the start of the day.
		dayStart := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc)
		intended := sched.Next(dayStart.Add(-time.Second))

		// Check if the intended time on this day is within our window.
		if intended.After(start) && intended.Before(end) {
			// This is already covered by the main loop. Skip.
			day = day.AddDate(0, 0, 1)
			continue
		}

		// Check if the cron skipped this day. Try to determine what
		// hour/minute the cron targets by looking at what it produced
		// for other days.
		cronNext := sched.Next(dayStart.Add(-time.Second))
		if cronNext.In(loc).Day() != day.In(loc).Day() {
			// The cron skipped this day entirely. Check if its target
			// time is in a DST gap.
			// We infer the target hour/minute from what the cron
			// produces on adjacent days.
			refNext := sched.Next(end)
			refHour := refNext.In(loc).Hour()
			refMin := refNext.In(loc).Minute()

			inGap, adjusted := IsInDSTGap(
				day.Year(), day.Month(), day.Day(),
				refHour, refMin, 0, loc,
			)
			if inGap && adjusted.After(start) {
				results = append(results, OccurrenceResult{
					ScheduledTime: adjusted,
					IsDSTAdjusted: true,
				})
			}
		}

		day = day.AddDate(0, 0, 1)
	}

	return results
}

// computeIntervalOccurrences iterates interval occurrences using
// wall-clock arithmetic, adjusting for DST transitions.
func computeIntervalOccurrences(def *domain.ScheduleDefinition, from, now time.Time, loc *time.Location) []OccurrenceResult {
	if def.IntervalMs == nil || *def.IntervalMs <= 0 {
		return nil
	}

	var results []OccurrenceResult
	cursor := from

	for {
		next := NextIntervalOccurrence(cursor, *def.IntervalMs, loc)
		if next.After(now) {
			break
		}

		// Respect ends_at.
		if def.EndAt != nil && next.After(*def.EndAt) {
			break
		}

		// Determine if DST adjustment happened. We compute the
		// wall-clock intended time and compare with what we got.
		wall := cursor.In(loc)
		baseYear, baseMonth, baseDay := wall.Date()
		baseHour, baseMin, baseSec := wall.Clock()
		intervalDur := time.Duration(*def.IntervalMs) * time.Millisecond
		ref := time.Date(baseYear, baseMonth, baseDay, baseHour, baseMin, baseSec, 0, time.UTC)
		newRef := ref.Add(intervalDur)
		newHour, newMin := newRef.Hour(), newRef.Minute()
		isDSTAdj := next.In(loc).Hour() != newHour || next.In(loc).Minute() != newMin

		results = append(results, OccurrenceResult{
			ScheduledTime: next,
			IsDSTAdjusted: isDSTAdj,
		})
		cursor = next
	}

	return results
}

// computeOneTimeOccurrence returns at most one occurrence for one-time
// schedules. If the schedule has already fired, returns empty.
func computeOneTimeOccurrence(def *domain.ScheduleDefinition, state *domain.ScheduleState, now time.Time) []OccurrenceResult {
	// Already fired: no more occurrences.
	if state.LastFireTime != nil {
		return nil
	}

	if def.StartAt == nil {
		return nil
	}

	// The scheduled time must be at or before now to be due.
	if def.StartAt.After(now) {
		return nil
	}

	return []OccurrenceResult{
		{
			ScheduledTime: *def.StartAt,
			IsDSTAdjusted: false,
		},
	}
}
