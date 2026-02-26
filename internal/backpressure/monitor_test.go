package backpressure

import (
	"log/slog"
	"testing"
	"time"
)

// mockDepth is a test double for QueueDepthQuerier.
type mockDepth struct {
	depths map[string]int64
	global int64
}

func (m *mockDepth) Get(tenantID string) int64 { return m.depths[tenantID] }
func (m *mockDepth) Global() int64             { return m.global }

// mockResolver is a test double for TenantConfigResolver.
type mockResolver struct {
	thresholds map[string][2]int // tenantID -> {highWater, lowWater}
}

func (m *mockResolver) ResolveThresholds(tenantID string) (int, int) {
	if t, ok := m.thresholds[tenantID]; ok {
		return t[0], t[1]
	}
	return 0, 0
}

func newTestMonitor(cfg BackpressureConfig, depth *mockDepth, resolver TenantConfigResolver) *BackpressureMonitor {
	return NewBackpressureMonitor(cfg, depth, resolver, slog.Default())
}

func TestShouldSuppress_NormalBelowHighWater(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 500}, global: 500}
	cfg := DefaultConfig() // highWater=1000
	mon := newTestMonitor(cfg, depth, nil)

	suppress, d := mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected no suppression below high water")
	}
	if d != 500 {
		t.Errorf("depth = %d, want 500", d)
	}
}

func TestShouldSuppress_NormalAtHighWater(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	suppress, d := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression at high water")
	}
	if d != 1000 {
		t.Errorf("depth = %d, want 1000", d)
	}
}

func TestShouldSuppress_ActiveAboveLowWater(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	// Activate backpressure.
	mon.ShouldSuppress("t1")

	// Drop depth above low water.
	depth.depths["t1"] = 600
	depth.global = 600

	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression to continue above low water")
	}
}

func TestShouldSuppress_ActiveBelowLowWaterBeforeHoldTime(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig() // MinHoldTime=10s
	mon := newTestMonitor(cfg, depth, nil)

	now := time.Now()
	mon.now = func() time.Time { return now }

	// Activate.
	mon.ShouldSuppress("t1")

	// Drop below low water, but hold time not elapsed.
	depth.depths["t1"] = 400
	depth.global = 400
	now = now.Add(5 * time.Second) // Only 5s elapsed, need 10s

	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression to continue before hold time expires")
	}
}

func TestShouldSuppress_ActiveBelowLowWaterAfterHoldTime(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	now := time.Now()
	mon.now = func() time.Time { return now }

	// Activate.
	mon.ShouldSuppress("t1")

	// Drop below low water, hold time elapsed.
	depth.depths["t1"] = 400
	depth.global = 400
	now = now.Add(11 * time.Second)

	suppress, _ := mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected deactivation after low water and hold time elapsed")
	}
}

func TestShouldSuppress_GlobalCeiling(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 100}, global: 10000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	suppress, d := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression at global ceiling")
	}
	if d != 100 {
		t.Errorf("depth = %d, want 100", d)
	}
}

func TestShouldSuppress_GlobalCeilingDoesNotAffectLowTenant(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 100}, global: 9999}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	suppress, _ := mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected no suppression just below global ceiling")
	}
}

func TestShouldSuppress_PerTenantOverrides(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 500}, global: 500}
	cfg := DefaultConfig()
	resolver := &mockResolver{thresholds: map[string][2]int{
		"t1": {500, 200}, // Custom: highWater=500, lowWater=200
	}}
	mon := newTestMonitor(cfg, depth, resolver)

	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression with per-tenant override highWater=500")
	}
}

func TestShouldSuppress_ZeroOverridesFallToDefaults(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 500}, global: 500}
	cfg := DefaultConfig()
	resolver := &mockResolver{thresholds: map[string][2]int{
		"t1": {0, 0}, // Zero means use system defaults
	}}
	mon := newTestMonitor(cfg, depth, resolver)

	suppress, _ := mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected no suppression with zero overrides (falls to system default highWater=1000)")
	}
}

func TestShouldSuppress_HysteresisPreventFlapping(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 900}, global: 900}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	now := time.Now()
	mon.now = func() time.Time { return now }

	// Below high water: no suppression.
	suppress, _ := mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected no suppression at 900")
	}

	// Hit high water: activate.
	depth.depths["t1"] = 1000
	depth.global = 1000
	suppress, _ = mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression at 1000")
	}

	// Oscillate below high water but above low water within hold time:
	// stays active (hysteresis prevents flapping).
	depth.depths["t1"] = 900
	depth.global = 900
	now = now.Add(1 * time.Second)
	suppress, _ = mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression to continue at 900 (above low water)")
	}

	depth.depths["t1"] = 1000
	depth.global = 1000
	now = now.Add(1 * time.Second)
	suppress, _ = mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression to continue at 1000 (already active)")
	}

	depth.depths["t1"] = 900
	depth.global = 900
	now = now.Add(1 * time.Second)
	suppress, _ = mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression to continue during oscillation")
	}
}

func TestResetTenant(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	// Activate.
	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Fatal("expected suppression")
	}

	// Reset tenant state.
	mon.ResetTenant("t1")

	// After reset, with depth below high water, should not suppress.
	depth.depths["t1"] = 500
	depth.global = 500
	suppress, _ = mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected no suppression after reset with depth below high water")
	}
}

func TestShouldSuppress_NilLogger(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 1000}, global: 1000}
	cfg := DefaultConfig()
	// Passing nil logger should not panic.
	mon := NewBackpressureMonitor(cfg, depth, nil, nil)

	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Error("expected suppression")
	}
}

func TestShouldSuppress_GlobalCeilingActivatesThenDeactivates(t *testing.T) {
	depth := &mockDepth{depths: map[string]int64{"t1": 100}, global: 10000}
	cfg := DefaultConfig()
	mon := newTestMonitor(cfg, depth, nil)

	now := time.Now()
	mon.now = func() time.Time { return now }

	// Activate via global ceiling.
	suppress, _ := mon.ShouldSuppress("t1")
	if !suppress {
		t.Fatal("expected suppression from global ceiling")
	}

	// Global drops below ceiling and tenant is below low water, hold time elapsed.
	depth.global = 400
	depth.depths["t1"] = 100
	now = now.Add(11 * time.Second)

	suppress, _ = mon.ShouldSuppress("t1")
	if suppress {
		t.Error("expected deactivation after global drops and hold time elapsed")
	}
}
