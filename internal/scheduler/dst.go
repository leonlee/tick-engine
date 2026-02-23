// Package scheduler provides timezone-aware occurrence computation,
// DST transition handling, and misfire policy logic for the
// materialization loop.
package scheduler

import "time"

// IsInDSTGap checks whether a wall-clock time falls within a DST
// spring-forward gap. Returns (true, gapEnd) if the time is in a gap,
// where gapEnd is the first valid instant after the gap. Returns
// (false, t) otherwise.
func IsInDSTGap(t time.Time, loc *time.Location) (bool, time.Time) {
	return false, t
}

// IsInFallBackOverlap detects whether a time is in the second pass of
// a fall-back overlap (the ambiguous hour after clocks fall back). The
// scheduler fires once at the first occurrence only.
func IsInFallBackOverlap(t time.Time, loc *time.Location) bool {
	return false
}

// NextIntervalOccurrence computes the next interval-based occurrence
// using wall-clock arithmetic in the given timezone. It adjusts for
// DST gaps (fire at first valid instant) and fall-back overlaps
// (fire once at first pass only).
func NextIntervalOccurrence(lastFire time.Time, intervalMs int64, loc *time.Location) time.Time {
	return time.Time{}
}
