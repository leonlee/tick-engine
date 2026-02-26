package domain

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestTenantTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"active to suspended", TenantStateActive, TenantStateSuspended},
		{"active to deactivated", TenantStateActive, TenantStateDeactivated},
		{"suspended to active", TenantStateSuspended, TenantStateActive},
		{"suspended to deactivated", TenantStateSuspended, TenantStateDeactivated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenant := &Tenant{
				ID:        NewID(),
				Name:      "test-tenant",
				State:     tt.from,
				Version:   1,
				CreatedAt: time.Now().UTC(),
				UpdatedAt: time.Now().UTC(),
			}

			err := tenant.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if tenant.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, tenant.State)
			}
		})
	}
}

func TestTenantTransitionTo_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"active to active", TenantStateActive, TenantStateActive},
		{"suspended to suspended", TenantStateSuspended, TenantStateSuspended},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenant := &Tenant{
				ID:      NewID(),
				Name:    "test-tenant",
				State:   tt.from,
				Version: 1,
			}

			err := tenant.TransitionTo(tt.to)
			if err == nil {
				t.Errorf("expected error for invalid transition %s -> %s", tt.from, tt.to)
			}

			var invalidErr *ErrInvalidTransition
			if !errors.As(err, &invalidErr) {
				t.Fatalf("expected *ErrInvalidTransition, got %T", err)
			}
		})
	}
}

func TestTenantTransitionTo_TerminalState(t *testing.T) {
	tenant := &Tenant{
		ID:      NewID(),
		Name:    "test-tenant",
		State:   TenantStateDeactivated,
		Version: 1,
	}

	// Deactivated is terminal -- no transitions allowed
	targets := []State{TenantStateActive, TenantStateSuspended, TenantStateDeactivated}
	for _, to := range targets {
		err := tenant.TransitionTo(to)
		if err == nil {
			t.Errorf("expected error for transition from terminal state deactivated -> %s", to)
		}
	}
}

func TestTenantTransitionTo_VersionIncrements(t *testing.T) {
	tenant := &Tenant{
		ID:      NewID(),
		Name:    "test-tenant",
		State:   TenantStateActive,
		Version: 1,
	}

	err := tenant.TransitionTo(TenantStateSuspended)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if tenant.Version != 2 {
		t.Errorf("expected version 2, got %d", tenant.Version)
	}
}

func TestTenantTransitionTo_UpdatedAtChanges(t *testing.T) {
	originalTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	tenant := &Tenant{
		ID:        NewID(),
		Name:      "test-tenant",
		State:     TenantStateActive,
		Version:   1,
		UpdatedAt: originalTime,
	}

	err := tenant.TransitionTo(TenantStateSuspended)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !tenant.UpdatedAt.After(originalTime) {
		t.Errorf("expected UpdatedAt to change after transition, got %v", tenant.UpdatedAt)
	}
}

func TestParseQuotaConfig_BackpressureFields(t *testing.T) {
	t.Run("with_backpressure_overrides", func(t *testing.T) {
		raw := json.RawMessage(`{
			"quotas": {
				"max_schedules": 500,
				"max_concurrent_jobs": 50,
				"qps_limit": 25.0,
				"qps_burst": 5,
				"backpressure_high_water": 2000,
				"backpressure_low_water": 800
			}
		}`)

		cfg := ParseQuotaConfig(raw)
		if cfg.BackpressureHighWater != 2000 {
			t.Errorf("BackpressureHighWater = %d, want 2000", cfg.BackpressureHighWater)
		}
		if cfg.BackpressureLowWater != 800 {
			t.Errorf("BackpressureLowWater = %d, want 800", cfg.BackpressureLowWater)
		}
	})

	t.Run("without_backpressure_fields", func(t *testing.T) {
		raw := json.RawMessage(`{
			"quotas": {
				"max_schedules": 500,
				"max_concurrent_jobs": 50
			}
		}`)

		cfg := ParseQuotaConfig(raw)
		if cfg.BackpressureHighWater != 0 {
			t.Errorf("BackpressureHighWater = %d, want 0 (use system default)", cfg.BackpressureHighWater)
		}
		if cfg.BackpressureLowWater != 0 {
			t.Errorf("BackpressureLowWater = %d, want 0 (use system default)", cfg.BackpressureLowWater)
		}
	})
}

func TestTenantTransitionTo_StateChangesToTarget(t *testing.T) {
	tenant := &Tenant{
		ID:      NewID(),
		Name:    "test-tenant",
		State:   TenantStateActive,
		Version: 1,
	}

	err := tenant.TransitionTo(TenantStateSuspended)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if tenant.State != TenantStateSuspended {
		t.Errorf("expected state %s, got %s", TenantStateSuspended, tenant.State)
	}
}
