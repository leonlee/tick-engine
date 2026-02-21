package domain

import (
	"errors"
	"testing"
	"time"
)

func TestLeaseTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"acquired to active", LeaseStateAcquired, LeaseStateActive},
		{"acquired to released", LeaseStateAcquired, LeaseStateReleased},
		{"acquired to expired", LeaseStateAcquired, LeaseStateExpired},
		{"active to released", LeaseStateActive, LeaseStateReleased},
		{"active to expired", LeaseStateActive, LeaseStateExpired},
		{"active to fenced", LeaseStateActive, LeaseStateFenced},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lease := &Lease{
				ID:           NewID(),
				ResourceType: "partition",
				ResourceID:   "p00",
				Holder:       "node-1",
				State:        tt.from,
				FencingToken: 1,
				ExpiresAt:    time.Now().Add(30 * time.Second).UTC(),
				RenewedAt:    time.Now().UTC(),
				Version:      1,
				CreatedAt:    time.Now().UTC(),
				UpdatedAt:    time.Now().UTC(),
			}

			err := lease.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if lease.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, lease.State)
			}
		})
	}
}

func TestLeaseTransitionTo_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"acquired to acquired", LeaseStateAcquired, LeaseStateAcquired},
		{"acquired to fenced", LeaseStateAcquired, LeaseStateFenced},
		{"active to acquired", LeaseStateActive, LeaseStateAcquired},
		{"active to active", LeaseStateActive, LeaseStateActive},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lease := &Lease{
				ID:           NewID(),
				ResourceType: "partition",
				ResourceID:   "p00",
				Holder:       "node-1",
				State:        tt.from,
				FencingToken: 1,
				ExpiresAt:    time.Now().Add(30 * time.Second).UTC(),
				RenewedAt:    time.Now().UTC(),
				Version:      1,
			}

			err := lease.TransitionTo(tt.to)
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

func TestLeaseTransitionTo_TerminalStates(t *testing.T) {
	terminalStates := []State{
		LeaseStateReleased,
		LeaseStateExpired,
		LeaseStateFenced,
	}

	for _, terminal := range terminalStates {
		t.Run(string(terminal)+" is terminal", func(t *testing.T) {
			lease := &Lease{
				ID:           NewID(),
				ResourceType: "partition",
				ResourceID:   "p00",
				Holder:       "node-1",
				State:        terminal,
				FencingToken: 1,
				ExpiresAt:    time.Now().Add(30 * time.Second).UTC(),
				RenewedAt:    time.Now().UTC(),
				Version:      1,
			}

			allStates := []State{
				LeaseStateAcquired, LeaseStateActive,
				LeaseStateReleased, LeaseStateExpired, LeaseStateFenced,
			}
			for _, to := range allStates {
				err := lease.TransitionTo(to)
				if err == nil {
					t.Errorf("expected error for transition from terminal state %s -> %s", terminal, to)
				}
				// Reset for next iteration
				lease.State = terminal
			}
		})
	}
}

func TestLeaseTransitionTo_VersionIncrements(t *testing.T) {
	lease := &Lease{
		ID:           NewID(),
		ResourceType: "partition",
		ResourceID:   "p00",
		Holder:       "node-1",
		State:        LeaseStateAcquired,
		FencingToken: 1,
		ExpiresAt:    time.Now().Add(30 * time.Second).UTC(),
		RenewedAt:    time.Now().UTC(),
		Version:      1,
	}

	err := lease.TransitionTo(LeaseStateActive)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if lease.Version != 2 {
		t.Errorf("expected version 2, got %d", lease.Version)
	}
}

func TestLeaseTransitionTo_UpdatedAtChanges(t *testing.T) {
	originalTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	lease := &Lease{
		ID:           NewID(),
		ResourceType: "partition",
		ResourceID:   "p00",
		Holder:       "node-1",
		State:        LeaseStateAcquired,
		FencingToken: 1,
		ExpiresAt:    time.Now().Add(30 * time.Second).UTC(),
		RenewedAt:    time.Now().UTC(),
		Version:      1,
		UpdatedAt:    originalTime,
	}

	err := lease.TransitionTo(LeaseStateActive)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !lease.UpdatedAt.After(originalTime) {
		t.Errorf("expected UpdatedAt to change after transition, got %v", lease.UpdatedAt)
	}
}
