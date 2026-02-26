package backpressure

import (
	"sync"
	"sync/atomic"

	"github.com/tickengine/tick-engine/internal/observability"
)

// QueueDepthQuerier provides current queue depth for backpressure decisions.
type QueueDepthQuerier interface {
	Get(tenantID string) int64
	Global() int64
}

// QueueDepthTracker maintains per-tenant atomic counters and a global counter.
// It is the authoritative source for backpressure decisions and syncs the
// Prometheus QueueDepth gauge on each change.
type QueueDepthTracker struct {
	counts sync.Map    // tenantID -> *atomic.Int64
	global atomic.Int64
}

// NewQueueDepthTracker creates a new QueueDepthTracker.
func NewQueueDepthTracker() *QueueDepthTracker {
	return &QueueDepthTracker{}
}

// Inc increments the queue depth for a tenant and the global counter.
// Updates the Prometheus gauge. Returns new tenant depth.
func (t *QueueDepthTracker) Inc(tenantID string) int64 {
	counter := t.getOrCreate(tenantID)
	newVal := counter.Add(1)
	t.global.Add(1)
	observability.QueueDepth.WithLabelValues(tenantID).Set(float64(newVal))
	return newVal
}

// Dec decrements the queue depth for a tenant and the global counter.
// Floors at zero to prevent negative drift. Updates the Prometheus gauge.
func (t *QueueDepthTracker) Dec(tenantID string) int64 {
	counter := t.getOrCreate(tenantID)
	newVal := counter.Add(-1)
	if newVal < 0 {
		counter.Store(0)
		newVal = 0
	}
	gv := t.global.Add(-1)
	if gv < 0 {
		t.global.Store(0)
	}
	observability.QueueDepth.WithLabelValues(tenantID).Set(float64(newVal))
	return newVal
}

// Get returns current queue depth for a tenant.
func (t *QueueDepthTracker) Get(tenantID string) int64 {
	v, ok := t.counts.Load(tenantID)
	if !ok {
		return 0
	}
	val := v.(*atomic.Int64).Load()
	if val < 0 {
		return 0
	}
	return val
}

// Global returns the total queue depth across all tenants.
func (t *QueueDepthTracker) Global() int64 {
	val := t.global.Load()
	if val < 0 {
		return 0
	}
	return val
}

// Reset sets a tenant's counter to a specific value. Used for convergence
// on partition acquisition (rebuild from DB state). Recalculates global.
func (t *QueueDepthTracker) Reset(tenantID string, depth int64) {
	counter := t.getOrCreate(tenantID)
	counter.Store(depth)
	observability.QueueDepth.WithLabelValues(tenantID).Set(float64(depth))

	// Recalculate global from all entries.
	var total int64
	t.counts.Range(func(_, value any) bool {
		v := value.(*atomic.Int64).Load()
		if v > 0 {
			total += v
		}
		return true
	})
	t.global.Store(total)
}

// getOrCreate returns the atomic counter for a tenant, creating it if needed.
func (t *QueueDepthTracker) getOrCreate(tenantID string) *atomic.Int64 {
	v, loaded := t.counts.LoadOrStore(tenantID, &atomic.Int64{})
	_ = loaded
	return v.(*atomic.Int64)
}
