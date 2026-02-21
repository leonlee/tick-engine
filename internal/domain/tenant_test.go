package domain

import (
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
