package backpressure

import (
	"log/slog"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/observability"
)

// State represents the backpressure state for a tenant.
type State int

const (
	// StateNormal indicates the tenant is operating normally.
	StateNormal State = iota
	// StateActive indicates backpressure is active for the tenant.
	StateActive
)

// TenantState tracks per-tenant hysteresis state.
type TenantState struct {
	state       State
	activatedAt time.Time
	highWater   int // Resolved threshold (tenant override or system default)
	lowWater    int // Resolved threshold (tenant override or system default)
}

// TenantConfigResolver resolves per-tenant backpressure overrides.
// Returns (highWater, lowWater) for the tenant. Zero values mean "use system default."
type TenantConfigResolver interface {
	ResolveThresholds(tenantID string) (highWater, lowWater int)
}

// QueueDepthChecker is the interface the materializer calls to check backpressure.
// Returns (shouldSuppress, currentDepth).
type QueueDepthChecker interface {
	ShouldSuppress(tenantID string) (bool, int)
}

// BackpressureMonitor manages per-tenant hysteresis state machines and a
// global ceiling check. It is the integration point called by the Materializer
// to decide whether to suppress materialization.
//
// Thread-safe: protected by mutex. Called from the materializer tick loop.
type BackpressureMonitor struct {
	mu       sync.Mutex
	tenants  map[string]*TenantState
	cfg      BackpressureConfig
	depth    QueueDepthQuerier
	resolver TenantConfigResolver // optional, nil = always use system defaults
	logger   *slog.Logger
	now      func() time.Time // injectable for testing
}

// NewBackpressureMonitor creates a new BackpressureMonitor.
func NewBackpressureMonitor(
	cfg BackpressureConfig,
	depth QueueDepthQuerier,
	resolver TenantConfigResolver,
	logger *slog.Logger,
) *BackpressureMonitor {
	if logger == nil {
		logger = slog.Default()
	}
	return &BackpressureMonitor{
		tenants:  make(map[string]*TenantState),
		cfg:      cfg,
		depth:    depth,
		resolver: resolver,
		logger:   logger,
		now:      time.Now,
	}
}

// ShouldSuppress evaluates whether materialization should be suppressed for
// the given tenant. Returns (shouldSuppress, currentDepth).
//
// The hysteresis state machine:
//   - Normal -> Active: when tenant depth >= highWater OR global >= GlobalCeiling
//   - Active -> Normal: when tenant depth <= lowWater AND minHoldTime has elapsed
//     AND global < GlobalCeiling
func (m *BackpressureMonitor) ShouldSuppress(tenantID string) (bool, int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ts := m.getOrCreate(tenantID)
	depth := int(m.depth.Get(tenantID))
	globalDepth := int(m.depth.Global())

	// Global ceiling check: if total jobs across all tenants exceed ceiling,
	// suppress ALL materialization to protect the system.
	if globalDepth >= m.cfg.GlobalCeiling {
		if ts.state == StateNormal {
			ts.state = StateActive
			ts.activatedAt = m.now()
			observability.BackpressureActive.WithLabelValues(tenantID).Set(1)
			m.logger.Info("backpressure activated (global ceiling)",
				"tenant_id", tenantID,
				"queue_depth", depth,
				"global_depth", globalDepth,
				"global_ceiling", m.cfg.GlobalCeiling,
			)
		}
		return true, depth
	}

	// Per-tenant hysteresis evaluation.
	switch ts.state {
	case StateNormal:
		if depth >= ts.highWater {
			ts.state = StateActive
			ts.activatedAt = m.now()
			observability.BackpressureActive.WithLabelValues(tenantID).Set(1)
			m.logger.Info("backpressure activated",
				"tenant_id", tenantID,
				"queue_depth", depth,
				"high_water", ts.highWater,
			)
			return true, depth
		}
		return false, depth

	case StateActive:
		holdElapsed := m.now().Sub(ts.activatedAt) >= m.cfg.MinHoldTime
		if depth <= ts.lowWater && holdElapsed {
			duration := m.now().Sub(ts.activatedAt).Seconds()
			ts.state = StateNormal
			observability.BackpressureActive.WithLabelValues(tenantID).Set(0)
			observability.BackpressureDuration.Observe(duration)
			m.logger.Info("backpressure deactivated",
				"tenant_id", tenantID,
				"queue_depth", depth,
				"low_water", ts.lowWater,
				"duration_seconds", duration,
			)
			return false, depth
		}
		return true, depth
	}

	return false, depth
}

// ResetTenant clears a tenant's backpressure state. Used on partition loss
// to allow a clean slate when the tenant is re-acquired.
func (m *BackpressureMonitor) ResetTenant(tenantID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tenants, tenantID)
	observability.BackpressureActive.WithLabelValues(tenantID).Set(0)
}

// getOrCreate returns the TenantState for a tenant, creating it if needed.
// Must be called with m.mu held.
func (m *BackpressureMonitor) getOrCreate(tenantID string) *TenantState {
	ts, ok := m.tenants[tenantID]
	if ok {
		return ts
	}

	highWater := m.cfg.PerTenantHighWater
	lowWater := m.cfg.PerTenantLowWater

	if m.resolver != nil {
		h, l := m.resolver.ResolveThresholds(tenantID)
		if h > 0 {
			highWater = h
		}
		if l > 0 {
			lowWater = l
		}
	}

	ts = &TenantState{
		state:     StateNormal,
		highWater: highWater,
		lowWater:  lowWater,
	}
	m.tenants[tenantID] = ts
	return ts
}
