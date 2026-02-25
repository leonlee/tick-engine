package scheduler

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
)

func makeWheelEntry(t *testing.T, second int, createdAt time.Time) *WheelEntry {
	t.Helper()
	job := &domain.Job{
		ID:        domain.NewID(),
		TenantID:  domain.NewID(),
		ScheduleID: domain.NewID(),
		OccurrenceID: domain.NewID(),
		State:     domain.JobStateQueued,
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
	}
	base := time.Date(2026, 2, 25, 12, 0, second, 0, time.UTC)
	return &WheelEntry{
		Job:         job,
		ScheduleID:  job.ScheduleID.String(),
		HandlerRef:  "test-handler",
		RetryConfig: json.RawMessage(`{}`),
		ScheduledAt: base,
	}
}

func TestWheel_NewTimeWheel_SetsCurrentToNowSecond(t *testing.T) {
	tests := []struct {
		name    string
		now     time.Time
		wantCur int
	}{
		{"second_0", time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC), 0},
		{"second_30", time.Date(2026, 2, 25, 12, 0, 30, 0, time.UTC), 30},
		{"second_59", time.Date(2026, 2, 25, 12, 0, 59, 0, time.UTC), 59},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := NewTimeWheel(tt.now)
			if w.current != tt.wantCur {
				t.Errorf("NewTimeWheel current = %d, want %d", w.current, tt.wantCur)
			}
		})
	}
}

func TestWheel_Add_PlacesEntryInCorrectSlot(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	entry := makeWheelEntry(t, 15, now)
	ok := w.Add(entry)
	if !ok {
		t.Fatal("Add returned false for new entry")
	}

	if w.Size() != 1 {
		t.Errorf("Size = %d, want 1", w.Size())
	}

	// Verify entry is in slot 15
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.slots[15]) != 1 {
		t.Errorf("slot[15] has %d entries, want 1", len(w.slots[15]))
	}
}

func TestWheel_Add_ReturnsFalseForDuplicateJobID(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	entry := makeWheelEntry(t, 10, now)
	ok1 := w.Add(entry)
	if !ok1 {
		t.Fatal("first Add returned false")
	}

	// Second add of same entry (same Job ID) should return false
	ok2 := w.Add(entry)
	if ok2 {
		t.Error("second Add returned true for duplicate job ID")
	}

	if w.Size() != 1 {
		t.Errorf("Size = %d, want 1 (duplicate should not increase)", w.Size())
	}
}

func TestWheel_Tick_ReturnsEntriesAndClearsSlot(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 5, 0, time.UTC) // second=5, current starts at 5
	w := NewTimeWheel(now)

	entry := makeWheelEntry(t, 5, now)
	w.Add(entry)

	entries := w.Tick()
	if len(entries) != 1 {
		t.Fatalf("Tick returned %d entries, want 1", len(entries))
	}

	// Slot should be empty now
	w.mu.Lock()
	slotLen := len(w.slots[5])
	w.mu.Unlock()
	if slotLen != 0 {
		t.Errorf("slot[5] has %d entries after Tick, want 0", slotLen)
	}
}

func TestWheel_Tick_AdvancesCurrentWithWraparound(t *testing.T) {
	tests := []struct {
		name     string
		startSec int
		wantCur  int
	}{
		{"normal_advance", 10, 11},
		{"wraparound_59_to_0", 59, 0},
		{"from_0_to_1", 0, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Date(2026, 2, 25, 12, 0, tt.startSec, 0, time.UTC)
			w := NewTimeWheel(now)
			w.Tick()
			if w.current != tt.wantCur {
				t.Errorf("after Tick current = %d, want %d", w.current, tt.wantCur)
			}
		})
	}
}

func TestWheel_MultipleEntriesSameSlot_SortedByCreatedAt(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	// Add entries with different creation times but same second
	early := makeWheelEntry(t, 0, now.Add(-2*time.Second))
	late := makeWheelEntry(t, 0, now.Add(-1*time.Second))
	latest := makeWheelEntry(t, 0, now)

	// Add in reverse order to verify sorting
	w.Add(latest)
	w.Add(early)
	w.Add(late)

	entries := w.Tick()
	if len(entries) != 3 {
		t.Fatalf("Tick returned %d entries, want 3", len(entries))
	}

	// Verify FIFO order by CreatedAt
	if !entries[0].Job.CreatedAt.Equal(early.Job.CreatedAt) {
		t.Errorf("entries[0] CreatedAt = %v, want earliest %v", entries[0].Job.CreatedAt, early.Job.CreatedAt)
	}
	if !entries[1].Job.CreatedAt.Equal(late.Job.CreatedAt) {
		t.Errorf("entries[1] CreatedAt = %v, want middle %v", entries[1].Job.CreatedAt, late.Job.CreatedAt)
	}
	if !entries[2].Job.CreatedAt.Equal(latest.Job.CreatedAt) {
		t.Errorf("entries[2] CreatedAt = %v, want latest %v", entries[2].Job.CreatedAt, latest.Job.CreatedAt)
	}
}

func TestWheel_Clear_EmptiesAllSlotsAndPromoted(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	// Add entries across multiple slots
	for s := 0; s < 10; s++ {
		entry := makeWheelEntry(t, s, now)
		w.Add(entry)
	}

	if w.Size() != 10 {
		t.Fatalf("Size before Clear = %d, want 10", w.Size())
	}

	w.Clear()

	if w.Size() != 0 {
		t.Errorf("Size after Clear = %d, want 0", w.Size())
	}

	// Promoted set should also be cleared, allowing re-add
	entry := makeWheelEntry(t, 5, now)
	ok := w.Add(entry)
	if !ok {
		t.Error("Add after Clear returned false, promoted set not cleared")
	}
}

func TestWheel_Size_ReturnsSumAcrossAllSlots(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	if w.Size() != 0 {
		t.Errorf("empty wheel Size = %d, want 0", w.Size())
	}

	// Add 3 entries in different slots
	for s := 0; s < 3; s++ {
		entry := makeWheelEntry(t, s*10, now.Add(time.Duration(s)*time.Millisecond))
		w.Add(entry)
	}

	if w.Size() != 3 {
		t.Errorf("Size = %d, want 3", w.Size())
	}
}

func TestWheel_Rebuild_ClearsAndRepopulates(t *testing.T) {
	now := time.Date(2026, 2, 25, 12, 0, 0, 0, time.UTC)
	w := NewTimeWheel(now)

	// Add initial entries
	old1 := makeWheelEntry(t, 5, now)
	old2 := makeWheelEntry(t, 10, now)
	w.Add(old1)
	w.Add(old2)

	if w.Size() != 2 {
		t.Fatalf("Size before Rebuild = %d, want 2", w.Size())
	}

	// Rebuild with new entries
	new1 := makeWheelEntry(t, 20, now)
	new2 := makeWheelEntry(t, 30, now)
	new3 := makeWheelEntry(t, 40, now)

	w.Rebuild([]*WheelEntry{new1, new2, new3})

	if w.Size() != 3 {
		t.Errorf("Size after Rebuild = %d, want 3", w.Size())
	}

	// Old entries should not be present (promoted set cleared)
	// Re-adding old entry should succeed since promoted set was cleared
	ok := w.Add(old1)
	if !ok {
		t.Error("Add of old entry after Rebuild returned false, promoted set not cleared")
	}
}
