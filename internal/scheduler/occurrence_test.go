package scheduler

import (
	"testing"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
)

func ptrTime(t time.Time) *time.Time { return &t }
func ptrInt64(v int64) *int64        { return &v }
func ptrString(s string) *string     { return &s }
func ptrInt(v int) *int              { return &v }

func TestComputeOccurrences_Cron_Basic(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Cron "0 9 * * *" (daily at 9 AM) from March 1 to March 4, 2026.
	// Expect 3 occurrences: Mar 1, 2, 3 at 9 AM.
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("0 9 * * *"),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.March, 1, 0, 0, 0, 0, loc)),
	}
	now := time.Date(2026, time.March, 4, 0, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 7*24*time.Hour)

	if len(results) != 3 {
		t.Fatalf("expected 3 occurrences, got %d", len(results))
	}

	for i, day := range []int{1, 2, 3} {
		expected := time.Date(2026, time.March, day, 9, 0, 0, 0, loc)
		if !results[i].ScheduledTime.Equal(expected) {
			t.Errorf("occurrence %d: expected %v, got %v", i, expected, results[i].ScheduledTime)
		}
		if results[i].IsDSTAdjusted {
			t.Errorf("occurrence %d: expected no DST adjustment", i)
		}
	}
}

func TestComputeOccurrences_Cron_SpringForward(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Cron "30 2 * * *" (2:30 AM daily) across March 8, 2026 spring-forward.
	// On March 8, 2:30 AM doesn't exist -> fire at 3:00 AM EDT.
	// From last fire March 7 to now March 10 covers: Mar 8 (gap), Mar 9 (normal).
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("30 2 * * *"),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.March, 7, 2, 30, 0, 0, loc)),
	}
	now := time.Date(2026, time.March, 10, 0, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 7*24*time.Hour)

	if len(results) != 2 {
		t.Fatalf("expected 2 occurrences (Mar 8 gap-adjusted + Mar 9 normal), got %d", len(results))
	}

	// March 8: 2:30 AM is in gap -> adjusted to 3:00 AM EDT
	springForwardOcc := results[0]
	expectedGapAdj := time.Date(2026, time.March, 8, 3, 0, 0, 0, loc)
	if !springForwardOcc.ScheduledTime.Equal(expectedGapAdj) {
		t.Errorf("spring-forward occurrence: expected %v, got %v", expectedGapAdj, springForwardOcc.ScheduledTime)
	}
	if !springForwardOcc.IsDSTAdjusted {
		t.Errorf("spring-forward occurrence: expected IsDSTAdjusted=true")
	}

	// March 9: 2:30 AM EDT is a normal occurrence
	normalOcc := results[1]
	expectedNormal := time.Date(2026, time.March, 9, 2, 30, 0, 0, loc)
	if !normalOcc.ScheduledTime.Equal(expectedNormal) {
		t.Errorf("normal occurrence: expected %v, got %v", expectedNormal, normalOcc.ScheduledTime)
	}
	if normalOcc.IsDSTAdjusted {
		t.Errorf("normal occurrence: expected IsDSTAdjusted=false")
	}
}

func TestComputeOccurrences_Cron_FallBack(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Cron "30 1 * * *" (1:30 AM daily) across November 1, 2026 fall-back.
	// 1:30 AM occurs twice. Should fire once at first pass only.
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("30 1 * * *"),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.October, 31, 1, 30, 0, 0, loc)),
	}
	now := time.Date(2026, time.November, 2, 0, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 7*24*time.Hour)

	if len(results) != 1 {
		t.Fatalf("expected 1 occurrence (fire once at first pass), got %d", len(results))
	}

	// The occurrence should be 1:30 AM EDT (first pass), not 1:30 AM EST (second pass).
	occ := results[0]
	if occ.ScheduledTime.IsDST() == false {
		// If it's not DST, it's the second pass (EST) which is wrong.
		// Note: Go 1.25's IsDST() returns true for EDT (summer time).
		// We want the first pass which is EDT (IsDST=true).
		t.Errorf("expected occurrence to be at first pass (EDT/DST=true), got DST=%v", occ.ScheduledTime.IsDST())
	}
}

func TestComputeOccurrences_Interval_Basic(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// 1-hour interval starting from 10:00 AM. Now is 1:00 PM.
	// Expect 3 occurrences: 11 AM, 12 PM, 1 PM... but 1 PM = now, include it.
	// Actually: from 10:00, next at 11:00, 12:00, 13:00. If now = 13:00 exactly,
	// then 13:00 <= now so include it. 3 occurrences.
	intervalMs := int64(60 * 60 * 1000) // 1 hour
	def := &domain.ScheduleDefinition{
		Type:          "interval",
		IntervalMs:    ptrInt64(intervalMs),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.June, 15, 10, 0, 0, 0, loc)),
	}
	now := time.Date(2026, time.June, 15, 13, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	if len(results) != 3 {
		t.Fatalf("expected 3 occurrences, got %d", len(results))
	}

	for i, hour := range []int{11, 12, 13} {
		expected := time.Date(2026, time.June, 15, hour, 0, 0, 0, loc)
		if !results[i].ScheduledTime.Equal(expected) {
			t.Errorf("occurrence %d: expected %v, got %v", i, expected, results[i].ScheduledTime)
		}
	}
}

func TestComputeOccurrences_Interval_WallClock(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// 30-minute interval across spring-forward (March 8, 2026).
	// Last fire: 1:45 AM EST. Next: 2:15 AM which is in gap -> 3:00 AM EDT.
	intervalMs := int64(30 * 60 * 1000) // 30 minutes
	def := &domain.ScheduleDefinition{
		Type:          "interval",
		IntervalMs:    ptrInt64(intervalMs),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.March, 8, 1, 45, 0, 0, loc)),
	}
	now := time.Date(2026, time.March, 8, 4, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	if len(results) < 1 {
		t.Fatalf("expected at least 1 occurrence, got %d", len(results))
	}

	// First occurrence after gap should be at 3:00 AM EDT (first valid instant).
	expected := time.Date(2026, time.March, 8, 3, 0, 0, 0, loc)
	if !results[0].ScheduledTime.Equal(expected) {
		t.Errorf("expected first occurrence at %v (gap-adjusted), got %v", expected, results[0].ScheduledTime)
	}
	if !results[0].IsDSTAdjusted {
		t.Errorf("expected IsDSTAdjusted=true for gap-adjusted occurrence")
	}
}

func TestComputeOccurrences_OneTime(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// One-time schedule at a specific future time that is now due.
	startAt := time.Date(2026, time.June, 15, 14, 0, 0, 0, loc)
	def := &domain.ScheduleDefinition{
		Type:          "one_time",
		Timezone:      "America/New_York",
		StartAt:       ptrTime(startAt),
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: nil, // Never fired
	}
	now := time.Date(2026, time.June, 15, 15, 0, 0, 0, loc) // 1 hour after start_at

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	if len(results) != 1 {
		t.Fatalf("expected 1 occurrence for one-time schedule, got %d", len(results))
	}
	if !results[0].ScheduledTime.Equal(startAt) {
		t.Errorf("expected occurrence at %v, got %v", startAt, results[0].ScheduledTime)
	}
}

func TestComputeOccurrences_OneTime_AlreadyFired(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	startAt := time.Date(2026, time.June, 15, 14, 0, 0, 0, loc)
	def := &domain.ScheduleDefinition{
		Type:          "one_time",
		Timezone:      "America/New_York",
		StartAt:       ptrTime(startAt),
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(startAt), // Already fired
	}
	now := time.Date(2026, time.June, 15, 15, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	if len(results) != 0 {
		t.Fatalf("expected 0 occurrences for already-fired one-time schedule, got %d", len(results))
	}
}

func TestComputeOccurrences_WithEndsAt(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Cron daily at 9 AM, ends March 3 at 10 AM.
	// From March 1 to March 5. Should only get March 1, 2, 3 (not 4 or 5).
	endsAt := time.Date(2026, time.March, 3, 10, 0, 0, 0, loc)
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("0 9 * * *"),
		Timezone:      "America/New_York",
		EndAt:         ptrTime(endsAt),
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(time.Date(2026, time.March, 1, 0, 0, 0, 0, loc)),
	}
	now := time.Date(2026, time.March, 5, 0, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 7*24*time.Hour)

	if len(results) != 3 {
		t.Fatalf("expected 3 occurrences (Mar 1-3 at 9 AM, ends before Mar 4), got %d", len(results))
	}
}

func TestComputeOccurrences_MaxCatchupWindow(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Cron every hour. Last fire 3 days ago. Max catchup 24h.
	// Only occurrences within the last 24 hours should be returned.
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("0 * * * *"),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	lastFire := time.Date(2026, time.June, 12, 10, 0, 0, 0, loc) // 3 days ago
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(lastFire),
	}
	now := time.Date(2026, time.June, 15, 10, 0, 0, 0, loc)

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	// Max catchup 24h: only occurrences from June 14 10:00 to June 15 10:00.
	// That's 24 occurrences (one per hour).
	if len(results) != 24 {
		t.Fatalf("expected 24 occurrences within 24h catchup window, got %d", len(results))
	}

	// First occurrence should be at June 14 11:00 AM (first hour after catchup start).
	earliest := time.Date(2026, time.June, 14, 11, 0, 0, 0, loc)
	if !results[0].ScheduledTime.Equal(earliest) {
		t.Errorf("expected earliest occurrence at %v, got %v", earliest, results[0].ScheduledTime)
	}
}

func TestComputeOccurrences_EmptyWindow(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("failed to load location: %v", err)
	}

	// Last fire is now. No occurrences should be produced.
	now := time.Date(2026, time.June, 15, 10, 0, 0, 0, loc)
	def := &domain.ScheduleDefinition{
		Type:          "cron",
		CronExpr:      ptrString("0 * * * *"),
		Timezone:      "America/New_York",
		MisfirePolicy: "fire_now",
	}
	state := &domain.ScheduleState{
		LastFireTime: ptrTime(now),
	}

	results := ComputeOccurrences(def, state, now, 24*time.Hour)

	if len(results) != 0 {
		t.Fatalf("expected 0 occurrences when last_fire_time equals now, got %d", len(results))
	}
}
