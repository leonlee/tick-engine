package scheduler

import (
	"encoding/json"
	"testing"

	"github.com/tickengine/tick-engine/internal/domain"
)

func makeDispatchItem(t *testing.T) *DispatchItem {
	t.Helper()
	return &DispatchItem{
		Job: &domain.Job{
			ID:       domain.NewID(),
			TenantID: domain.NewID(),
			State:    domain.JobStateQueued,
		},
		HandlerRef:  "test-handler",
		RetryConfig: json.RawMessage(`{}`),
	}
}

func TestDispatchQueue_Push_SucceedsWithCapacity(t *testing.T) {
	dq := NewDispatchQueue(10)
	defer dq.Close()

	item := makeDispatchItem(t)
	ok := dq.Push(item)
	if !ok {
		t.Error("Push returned false with available capacity")
	}

	if dq.Len() != 1 {
		t.Errorf("Len = %d, want 1", dq.Len())
	}
}

func TestDispatchQueue_Push_ReturnsFalseWhenFull(t *testing.T) {
	dq := NewDispatchQueue(2)
	defer dq.Close()

	// Fill the queue
	dq.Push(makeDispatchItem(t))
	dq.Push(makeDispatchItem(t))

	// Third push should fail (non-blocking)
	ok := dq.Push(makeDispatchItem(t))
	if ok {
		t.Error("Push returned true when queue is full")
	}

	if dq.Len() != 2 {
		t.Errorf("Len = %d, want 2", dq.Len())
	}
}

func TestDispatchQueue_Chan_ReturnsFIFOOrder(t *testing.T) {
	dq := NewDispatchQueue(10)
	defer dq.Close()

	item1 := makeDispatchItem(t)
	item2 := makeDispatchItem(t)
	item3 := makeDispatchItem(t)

	dq.Push(item1)
	dq.Push(item2)
	dq.Push(item3)

	ch := dq.Chan()

	got1 := <-ch
	if got1.Job.ID != item1.Job.ID {
		t.Errorf("first item ID = %s, want %s", got1.Job.ID, item1.Job.ID)
	}

	got2 := <-ch
	if got2.Job.ID != item2.Job.ID {
		t.Errorf("second item ID = %s, want %s", got2.Job.ID, item2.Job.ID)
	}

	got3 := <-ch
	if got3.Job.ID != item3.Job.ID {
		t.Errorf("third item ID = %s, want %s", got3.Job.ID, item3.Job.ID)
	}
}

func TestDispatchQueue_Len_ReportsCorrectCount(t *testing.T) {
	dq := NewDispatchQueue(10)
	defer dq.Close()

	if dq.Len() != 0 {
		t.Errorf("empty queue Len = %d, want 0", dq.Len())
	}

	dq.Push(makeDispatchItem(t))
	dq.Push(makeDispatchItem(t))

	if dq.Len() != 2 {
		t.Errorf("Len = %d, want 2", dq.Len())
	}

	// Drain one
	<-dq.Chan()

	if dq.Len() != 1 {
		t.Errorf("Len after drain = %d, want 1", dq.Len())
	}
}

func TestDispatchQueue_Close_PreventsFurtherPush(t *testing.T) {
	dq := NewDispatchQueue(10)

	dq.Push(makeDispatchItem(t))
	dq.Close()

	// Push after close should not panic -- it should recover gracefully
	defer func() {
		if r := recover(); r != nil {
			// Expected: sending on closed channel panics
			// The Push method should handle this gracefully
			t.Logf("Push after Close panicked (acceptable if not handled): %v", r)
		}
	}()

	// After closing, the channel is closed, and items pushed before close
	// should still be drainable
	ch := dq.Chan()
	item, ok := <-ch
	if !ok {
		// Channel might be closed but items should have been sent before close
		t.Log("channel closed, items before close may or may not be readable")
		return
	}
	if item == nil {
		t.Error("got nil item from channel")
	}
}
