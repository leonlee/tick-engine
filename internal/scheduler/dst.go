// Package scheduler provides timezone-aware occurrence computation,
// DST transition handling, and misfire policy logic for the
// materialization loop.
package scheduler

import "time"

// IsInDSTGap checks whether a specific wall-clock time (year, month,
// day, hour, minute, second) falls within a DST spring-forward gap in
// the given location. Returns (true, gapEnd) if the time is in a gap,
// where gapEnd is the first valid instant after the gap. Returns
// (false, constructed) otherwise, where constructed is the valid time
// built from the provided components.
//
// Go's time.Date normalizes non-existent times (see Go issue #24551),
// so we detect the gap by comparing the requested hour/minute against
// what time.Date actually produces. If they differ, the requested
// time falls in a gap.
func IsInDSTGap(year int, month time.Month, day, hour, min, sec int, loc *time.Location) (bool, time.Time) {
	constructed := time.Date(year, month, day, hour, min, sec, 0, loc)

	// Go's time.Date normalizes non-existent times. If the resulting
	// hour or minute differs from what we asked for, the time is in
	// a gap.
	if constructed.Hour() != hour || constructed.Minute() != min {
		// Find the first valid instant after the gap using ZoneBounds.
		_, end := constructed.ZoneBounds()
		if !end.IsZero() {
			return true, end
		}
	}

	return false, constructed
}

// AdjustForDSTGap checks whether a time constructed via wall-clock
// component addition falls in a DST gap. If so, it returns the first
// valid instant after the gap. This is used after computing a new
// wall-clock time (e.g., via interval addition) to handle gap times.
func AdjustForDSTGap(year int, month time.Month, day, hour, min, sec int, loc *time.Location) (time.Time, bool) {
	inGap, result := IsInDSTGap(year, month, day, hour, min, sec, loc)
	return result, inGap
}

// IsInFallBackOverlap detects whether a time is in the second pass of
// a fall-back overlap (the ambiguous hour after clocks fall back). The
// scheduler fires once at the first occurrence only.
//
// During fall-back, the same wall-clock hour occurs twice. The first
// pass is in daylight saving time (e.g., EDT, IsDST=true), the second
// pass is in standard time (e.g., EST, IsDST=false). We detect the
// second pass by checking that: (1) the time is NOT in DST, and (2)
// the zone start boundary is recent (within the same hour), indicating
// a transition just happened.
func IsInFallBackOverlap(t time.Time, loc *time.Location) bool {
	// Ensure we are in the target location.
	local := t.In(loc)

	// If the time is in DST, it's the first pass -- not an overlap issue.
	if local.IsDST() {
		return false
	}

	// Check ZoneBounds: during an overlap, the zone start will be
	// very close to the current time (within the overlap window).
	start, _ := local.ZoneBounds()
	if start.IsZero() {
		return false
	}

	// If the zone boundary started less than 1 hour ago, we are in
	// the second pass of the overlap (standard time after clocks
	// fell back).
	diff := local.Sub(start)
	return diff >= 0 && diff < time.Hour
}

// NextIntervalOccurrence computes the next interval-based occurrence
// using wall-clock arithmetic in the given timezone. It adjusts for
// DST gaps (fire at first valid instant) and fall-back overlaps
// (fire once at first pass only).
//
// Wall-clock semantics: the interval is added to the wall-clock
// reading (hour, minute, second), not to the absolute UTC instant.
// This means "every 30 minutes" fires at :00, :30, :00, :30 even
// across DST transitions where the absolute elapsed time differs.
func NextIntervalOccurrence(lastFire time.Time, intervalMs int64, loc *time.Location) time.Time {
	// Convert to wall clock in the schedule's timezone.
	wall := lastFire.In(loc)

	// Extract base wall-clock components.
	baseYear, baseMonth, baseDay := wall.Date()
	baseHour, baseMin, baseSec := wall.Clock()

	// Add interval in UTC space to avoid DST interference with
	// component arithmetic.
	intervalDur := time.Duration(intervalMs) * time.Millisecond
	ref := time.Date(baseYear, baseMonth, baseDay, baseHour, baseMin, baseSec, 0, time.UTC)
	newRef := ref.Add(intervalDur)
	newYear, newMonth, newDay := newRef.Date()
	newHour, newMin, newSec := newRef.Clock()

	// Reconstruct in the target location. IsInDSTGap detects whether
	// the intended wall-clock time falls in a spring-forward gap.
	inGap, result := IsInDSTGap(newYear, newMonth, newDay, newHour, newMin, newSec, loc)
	if inGap {
		return result
	}

	// For fall-back overlap: time.Date produces the first valid time
	// with those wall-clock components (DST/first pass), which is
	// what we want per CONTEXT.md ("fire once at first occurrence").
	return result
}
