package backpressure

import (
	"sync"
	"testing"
)

func TestTracker_IncDec(t *testing.T) {
	tracker := NewQueueDepthTracker()

	v := tracker.Inc("tenant-1")
	if v != 1 {
		t.Errorf("Inc returned %d, want 1", v)
	}

	v = tracker.Inc("tenant-1")
	if v != 2 {
		t.Errorf("Inc returned %d, want 2", v)
	}

	got := tracker.Get("tenant-1")
	if got != 2 {
		t.Errorf("Get = %d, want 2", got)
	}

	v = tracker.Dec("tenant-1")
	if v != 1 {
		t.Errorf("Dec returned %d, want 1", v)
	}

	got = tracker.Get("tenant-1")
	if got != 1 {
		t.Errorf("Get = %d, want 1", got)
	}
}

func TestTracker_FloorAtZero(t *testing.T) {
	tracker := NewQueueDepthTracker()

	// Dec on unknown tenant: should floor at zero.
	v := tracker.Dec("tenant-1")
	if v != 0 {
		t.Errorf("Dec below zero returned %d, want 0", v)
	}

	got := tracker.Get("tenant-1")
	if got != 0 {
		t.Errorf("Get after floor = %d, want 0", got)
	}

	// Inc then Dec twice: should floor at zero.
	tracker.Inc("tenant-2")
	tracker.Dec("tenant-2")
	v = tracker.Dec("tenant-2")
	if v != 0 {
		t.Errorf("Dec below zero returned %d, want 0", v)
	}
}

func TestTracker_Global(t *testing.T) {
	tracker := NewQueueDepthTracker()

	tracker.Inc("tenant-1")
	tracker.Inc("tenant-1")
	tracker.Inc("tenant-2")

	g := tracker.Global()
	if g != 3 {
		t.Errorf("Global = %d, want 3", g)
	}

	tracker.Dec("tenant-1")
	g = tracker.Global()
	if g != 2 {
		t.Errorf("Global after Dec = %d, want 2", g)
	}
}

func TestTracker_GlobalFloorAtZero(t *testing.T) {
	tracker := NewQueueDepthTracker()

	tracker.Inc("tenant-1")
	tracker.Dec("tenant-1")
	tracker.Dec("tenant-1") // Global should floor at zero.

	g := tracker.Global()
	if g != 0 {
		t.Errorf("Global = %d, want 0 (floored)", g)
	}
}

func TestTracker_Reset(t *testing.T) {
	tracker := NewQueueDepthTracker()

	tracker.Inc("tenant-1")
	tracker.Inc("tenant-1")
	tracker.Inc("tenant-2")

	// Reset tenant-1 to 10.
	tracker.Reset("tenant-1", 10)

	got := tracker.Get("tenant-1")
	if got != 10 {
		t.Errorf("Get after Reset = %d, want 10", got)
	}

	// Global should be recalculated: tenant-1=10, tenant-2=1.
	g := tracker.Global()
	if g != 11 {
		t.Errorf("Global after Reset = %d, want 11", g)
	}
}

func TestTracker_GetUnknownTenant(t *testing.T) {
	tracker := NewQueueDepthTracker()

	got := tracker.Get("nonexistent")
	if got != 0 {
		t.Errorf("Get unknown tenant = %d, want 0", got)
	}
}

func TestTracker_ConcurrentAccess(t *testing.T) {
	tracker := NewQueueDepthTracker()
	const goroutines = 100
	const opsPerGoroutine = 100

	var wg sync.WaitGroup
	wg.Add(goroutines * 2)

	// Half increment, half decrement concurrently.
	// With floor-at-zero semantics, the final value is non-deterministic
	// because Dec on a zero counter is a no-op while its paired Inc still
	// applies. The race detector validates no data races occur.
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				tracker.Inc("tenant-1")
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				tracker.Dec("tenant-1")
			}
		}()
	}

	wg.Wait()

	// Verify no negative values and no panics occurred.
	got := tracker.Get("tenant-1")
	if got < 0 {
		t.Errorf("concurrent Get = %d, want >= 0", got)
	}
	g := tracker.Global()
	if g < 0 {
		t.Errorf("concurrent Global = %d, want >= 0", g)
	}
}
