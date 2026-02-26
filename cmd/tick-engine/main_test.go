package main

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestShutdownDrainOrdering verifies the drain-done channel pattern:
// the drain goroutine processes all remaining items from the channel
// and signals completion via drainDone before the hub stop would occur.
func TestShutdownDrainOrdering(t *testing.T) {
	// Simulate dispatch queue.
	queue := make(chan int, 10)
	for i := 0; i < 5; i++ {
		queue <- i
	}

	var processed int32
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for range queue {
			atomic.AddInt32(&processed, 1)
			time.Sleep(10 * time.Millisecond) // simulate work
		}
	}()

	// Simulate wheelMgr.Stop() closing the queue.
	close(queue)

	// Wait for drain with timeout (same pattern as production code).
	select {
	case <-drainDone:
		// Success: drain completed before timeout.
	case <-time.After(5 * time.Second):
		t.Fatal("drain goroutine did not complete within timeout")
	}

	// Verify all items were processed.
	if got := atomic.LoadInt32(&processed); got != 5 {
		t.Errorf("expected 5 items processed, got %d", got)
	}
}

// TestShutdownDrainTimeout verifies that the timeout path fires when
// the drain goroutine is stuck, ensuring shutdown proceeds without hanging.
func TestShutdownDrainTimeout(t *testing.T) {
	drainDone := make(chan struct{})
	// Intentionally never close drainDone -- simulates stuck drain.

	start := time.Now()
	timeout := 50 * time.Millisecond
	select {
	case <-drainDone:
		t.Fatal("drain should not have completed")
	case <-time.After(timeout):
		// Expected: timeout fired.
	}

	elapsed := time.Since(start)
	if elapsed > 200*time.Millisecond {
		t.Errorf("timeout took too long: %v (expected ~%v)", elapsed, timeout)
	}
}
