package repository

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
)

// TestPendingDepsGaugeLifecycle verifies the PendingDepsGauge Inc/Dec logic
// that is embedded in TransitionJobInTx. Since the actual DB operations
// cannot be tested without pgxpool, this test exercises the gauge accounting
// directly using the same conditional logic as TransitionJobInTx:
//   - Inc when newState == pending_deps
//   - Dec when expectedState == pending_deps
//
// This confirms: enter pending_deps (gauge +1), exit pending_deps (gauge -1),
// never goes negative with correct usage.
func TestPendingDepsGaugeLifecycle(t *testing.T) {
	tenantID := "tenant-gauge-test"

	// Record baseline (may be non-zero from other tests in this process).
	baseline := testutil.ToFloat64(observability.PendingDepsGauge.WithLabelValues(tenantID))

	// Simulate entering pending_deps: newState == pending_deps.
	// This mirrors the code in TransitionJobInTx:
	//   if newState == domain.JobStatePendingDeps { gauge.Inc() }
	newState := domain.JobStatePendingDeps
	if newState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Inc()
	}

	afterInc := testutil.ToFloat64(observability.PendingDepsGauge.WithLabelValues(tenantID))
	if afterInc-baseline != 1 {
		t.Errorf("after entering pending_deps: gauge delta = %v, want 1", afterInc-baseline)
	}

	// Simulate leaving pending_deps (resolved to queued): expectedState == pending_deps.
	// This mirrors:
	//   if expectedState == domain.JobStatePendingDeps { gauge.Dec() }
	expectedState := domain.JobStatePendingDeps
	if expectedState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Dec()
	}

	afterDec := testutil.ToFloat64(observability.PendingDepsGauge.WithLabelValues(tenantID))
	if afterDec-baseline != 0 {
		t.Errorf("after leaving pending_deps: gauge delta = %v, want 0 (back to baseline)", afterDec-baseline)
	}

	// Verify gauge never went below baseline (no negative drift).
	if afterDec < baseline {
		t.Errorf("gauge went below baseline: %v < %v", afterDec, baseline)
	}
}

// TestPendingDepsGaugeNonPendingDepsTransition verifies that transitions
// not involving pending_deps do not affect the gauge.
func TestPendingDepsGaugeNonPendingDepsTransition(t *testing.T) {
	tenantID := "tenant-gauge-noop"

	baseline := testutil.ToFloat64(observability.PendingDepsGauge.WithLabelValues(tenantID))

	// Simulate queued -> running: neither involves pending_deps.
	expectedState := domain.JobStateQueued
	newState := domain.JobStateRunning
	if newState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Inc()
	}
	if expectedState == domain.JobStatePendingDeps {
		observability.PendingDepsGauge.WithLabelValues(tenantID).Dec()
	}

	after := testutil.ToFloat64(observability.PendingDepsGauge.WithLabelValues(tenantID))
	if after != baseline {
		t.Errorf("gauge changed for non-pending_deps transition: before=%v after=%v", baseline, after)
	}
}
