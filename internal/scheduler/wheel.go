package scheduler

import (
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
)

// SlotCount is the number of slots in the time wheel (one per second in a minute).
const SlotCount = 60

// WheelEntry represents a job promoted into the wheel awaiting dispatch.
type WheelEntry struct {
	Job         *domain.Job
	ScheduleID  string
	HandlerRef  string
	RetryConfig json.RawMessage
	ScheduledAt time.Time
}

// TimeWheel is a 60-slot circular buffer for per-partition job dispatch.
// Each slot corresponds to a second within the current minute. The wheel
// advances one slot per Tick call, draining entries from the current slot.
type TimeWheel struct {
	mu       sync.Mutex
	slots    [SlotCount][]*WheelEntry
	current  int
	baseTime time.Time
	promoted map[string]struct{} // dedup by job ID (per RESEARCH.md Pitfall 5)
}

// NewTimeWheel creates a wheel anchored to the given time. Slot 0 corresponds
// to the start of the minute, and current is set to now.Second().
func NewTimeWheel(now time.Time) *TimeWheel {
	return &TimeWheel{
		baseTime: now.Truncate(time.Minute),
		current:  now.Second(),
		promoted: make(map[string]struct{}),
	}
}

// Add places an entry in the correct slot by its ScheduledAt second. Returns
// false if the job was already promoted (dedup check using Job.ID). Entries
// within the same slot are sorted by Job.CreatedAt for FIFO ordering.
func (w *TimeWheel) Add(entry *WheelEntry) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	jobID := entry.Job.ID.String()
	if _, exists := w.promoted[jobID]; exists {
		return false
	}
	w.promoted[jobID] = struct{}{}

	slot := entry.ScheduledAt.Second()
	w.slots[slot] = append(w.slots[slot], entry)

	// Sort by CreatedAt for FIFO within same tick (per CONTEXT.md locked decision)
	sort.Slice(w.slots[slot], func(i, j int) bool {
		return w.slots[slot][i].Job.CreatedAt.Before(w.slots[slot][j].Job.CreatedAt)
	})

	return true
}

// Tick drains the current slot, returns its entries, clears the slot, and
// advances the current pointer. The pointer wraps around at SlotCount.
func (w *TimeWheel) Tick() []*WheelEntry {
	w.mu.Lock()
	defer w.mu.Unlock()

	entries := w.slots[w.current]
	w.slots[w.current] = nil
	w.current = (w.current + 1) % SlotCount
	return entries
}

// Clear removes all entries from all slots and resets the promoted set.
// Used on partition rebalance.
func (w *TimeWheel) Clear() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for i := range w.slots {
		w.slots[i] = nil
	}
	w.promoted = make(map[string]struct{})
}

// Size returns the total number of entries across all slots.
func (w *TimeWheel) Size() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	n := 0
	for _, slot := range w.slots {
		n += len(slot)
	}
	return n
}

// Rebuild clears the wheel and repopulates it with the given entries.
// Used after partition rebalance to reconstruct wheel state from DB.
func (w *TimeWheel) Rebuild(entries []*WheelEntry) {
	w.Clear()
	for _, entry := range entries {
		w.Add(entry)
	}
}
