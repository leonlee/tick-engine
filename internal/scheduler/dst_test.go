package scheduler

import (
	"testing"
	"time"
)

func TestIsInDSTGap_SpringForward(t *testing.T) {
	// America/New_York springs forward on second Sunday of March.
	// In 2026, March 8 at 2:00 AM -> clocks jump to 3:00 AM.
	// 2:30 AM does not exist.
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Construct 2:30 AM on March 8, 2026 in UTC-5 (EST), then
	// represent as if it were a wall-clock time in that zone.
	// 2:30 AM EST = 07:30 UTC. But 2:30 AM doesn't exist in the
	// gap. We construct the wall-clock components manually.
	gapTime := time.Date(2026, time.March, 8, 2, 30, 0, 0, loc)

	inGap, adjusted := IsInDSTGap(gapTime, loc)
	if !inGap {
		t.Errorf("expected 2:30 AM on spring-forward day to be in DST gap, got inGap=false")
	}

	// The first valid instant after the gap is 3:00 AM EDT.
	expected := time.Date(2026, time.March, 8, 3, 0, 0, 0, loc)
	if !adjusted.Equal(expected) {
		t.Errorf("expected adjusted time %v, got %v", expected, adjusted)
	}
}

func TestIsInDSTGap_NormalTime(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// 10:00 AM on a normal day - not in any gap.
	normalTime := time.Date(2026, time.June, 15, 10, 0, 0, 0, loc)

	inGap, adjusted := IsInDSTGap(normalTime, loc)
	if inGap {
		t.Errorf("expected 10:00 AM on normal day not to be in DST gap, got inGap=true")
	}
	if !adjusted.Equal(normalTime) {
		t.Errorf("expected unadjusted time %v, got %v", normalTime, adjusted)
	}
}

func TestIsInDSTGap_FallBack(t *testing.T) {
	// Fall-back creates an overlap, not a gap. 1:30 AM exists twice.
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// November 1, 2026 - fall-back day. 1:30 AM exists (it's an overlap, not a gap).
	fallBackTime := time.Date(2026, time.November, 1, 1, 30, 0, 0, loc)

	inGap, _ := IsInDSTGap(fallBackTime, loc)
	if inGap {
		t.Errorf("expected 1:30 AM during fall-back not to be in a DST gap (it's an overlap), got inGap=true")
	}
}

func TestIsInFallBackOverlap(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// November 1, 2026 is fall-back day in America/New_York.
	// At 2:00 AM EDT, clocks fall back to 1:00 AM EST.
	// The second pass of 1:30 AM is in EST (not DST).

	// First pass: 1:30 AM EDT (UTC-4) = 05:30 UTC
	firstPass := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC).In(loc)

	if IsInFallBackOverlap(firstPass, loc) {
		t.Errorf("expected first pass of 1:30 AM (EDT) not to be detected as fall-back overlap")
	}

	// Second pass: 1:30 AM EST (UTC-5) = 06:30 UTC
	secondPass := time.Date(2026, time.November, 1, 6, 30, 0, 0, time.UTC).In(loc)

	if !IsInFallBackOverlap(secondPass, loc) {
		t.Errorf("expected second pass of 1:30 AM (EST) to be detected as fall-back overlap")
	}
}

func TestNextIntervalOccurrence_Normal(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// 10:00 AM + 30 minutes = 10:30 AM on a normal day.
	lastFire := time.Date(2026, time.June, 15, 10, 0, 0, 0, loc)
	intervalMs := int64(30 * 60 * 1000) // 30 minutes

	next := NextIntervalOccurrence(lastFire, intervalMs, loc)
	expected := time.Date(2026, time.June, 15, 10, 30, 0, 0, loc)

	if !next.Equal(expected) {
		t.Errorf("expected %v, got %v", expected, next)
	}
}

func TestNextIntervalOccurrence_AcrossDSTGap(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// March 8, 2026 spring-forward: 2:00 AM -> 3:00 AM.
	// Last fire at 1:45 AM EST. Adding 30 minutes wall-clock = 2:15 AM which
	// doesn't exist. Fire at first valid instant after gap = 3:00 AM EDT.
	lastFire := time.Date(2026, time.March, 8, 1, 45, 0, 0, loc)
	intervalMs := int64(30 * 60 * 1000) // 30 minutes

	next := NextIntervalOccurrence(lastFire, intervalMs, loc)
	expected := time.Date(2026, time.March, 8, 3, 0, 0, 0, loc)

	if !next.Equal(expected) {
		t.Errorf("expected %v (first valid after gap), got %v", expected, next)
	}
}

func TestNextIntervalOccurrence_AcrossFallBack(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// November 1, 2026 fall-back: 2:00 AM EDT -> 1:00 AM EST.
	// Last fire at 1:00 AM EDT (first pass). 30 minutes later wall-clock = 1:30 AM.
	// Should fire at 1:30 AM EDT (first pass), not 1:30 AM EST (second pass).
	lastFire := time.Date(2026, time.November, 1, 5, 0, 0, 0, time.UTC).In(loc) // 1:00 AM EDT
	intervalMs := int64(30 * 60 * 1000)                                          // 30 minutes

	next := NextIntervalOccurrence(lastFire, intervalMs, loc)

	// Expected: 1:30 AM EDT (first pass) = 05:30 UTC
	expected := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC).In(loc)

	if !next.Equal(expected) {
		t.Errorf("expected %v (first pass 1:30 AM EDT), got %v", expected, next)
	}

	// Verify it is NOT the second pass (EST)
	if !next.IsDST() {
		t.Errorf("expected result to be in DST (EDT, first pass), but IsDST() returned false")
	}
}
