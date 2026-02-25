package scheduler

import (
	"encoding/json"

	"github.com/tickengine/tick-engine/internal/domain"
)

// DispatchItem represents a job ready for dispatch to an executor.
type DispatchItem struct {
	Job         *domain.Job
	HandlerRef  string
	RetryConfig json.RawMessage
}

// DispatchQueue wraps a buffered Go channel with non-blocking Push and
// context-aware Drain. It sits between the wheel ticker and the dispatcher,
// decoupling tick timing from executor availability.
type DispatchQueue struct {
	ch chan *DispatchItem
}

// NewDispatchQueue creates a dispatch queue backed by a buffered channel
// of the given maximum depth.
func NewDispatchQueue(maxDepth int) *DispatchQueue {
	return &DispatchQueue{
		ch: make(chan *DispatchItem, maxDepth),
	}
}

// Push attempts to enqueue a dispatch item. Returns false without blocking
// if the queue is full. Per RESEARCH.md: the ticker must not block on a
// full queue.
func (dq *DispatchQueue) Push(item *DispatchItem) bool {
	select {
	case dq.ch <- item:
		return true
	default:
		return false
	}
}

// Chan returns the read-only channel for consumers to drain dispatch items.
func (dq *DispatchQueue) Chan() <-chan *DispatchItem {
	return dq.ch
}

// Len returns the number of items currently in the queue.
func (dq *DispatchQueue) Len() int {
	return len(dq.ch)
}

// Close closes the underlying channel. After Close, further Push calls will
// panic. Consumers draining via Chan will receive remaining items and then
// observe channel closure.
func (dq *DispatchQueue) Close() {
	close(dq.ch)
}
