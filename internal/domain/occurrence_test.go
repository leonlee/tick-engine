package domain

import (
	"errors"
	"testing"
	"time"
)

func TestOccurrenceTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"pending to fired", OccurrenceStatePending, OccurrenceStateFired},
		{"pending to skipped_misfire", OccurrenceStatePending, OccurrenceStateSkippedMisfire},
		{"pending to caught_up", OccurrenceStatePending, OccurrenceStateCaughtUp},
		{"pending to clamped", OccurrenceStatePending, OccurrenceStateClamped},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			occ := &Occurrence{
				ID:            NewID(),
				ScheduleID:    NewID(),
				TenantID:      NewID(),
				ScheduledTime: time.Now().UTC(),
				Generation:    1,
				State:         tt.from,
				DedupeKey:     "test-key",
				CreatedAt:     time.Now().UTC(),
			}

			err := occ.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if occ.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, occ.State)
			}
		})
	}
}

func TestOccurrenceTransitionTo_TerminalStates(t *testing.T) {
	terminalStates := []State{
		OccurrenceStateFired,
		OccurrenceStateSkippedMisfire,
		OccurrenceStateCaughtUp,
		OccurrenceStateClamped,
	}

	for _, terminal := range terminalStates {
		t.Run(string(terminal)+" is terminal", func(t *testing.T) {
			occ := &Occurrence{
				ID:            NewID(),
				ScheduleID:    NewID(),
				TenantID:      NewID(),
				ScheduledTime: time.Now().UTC(),
				Generation:    1,
				State:         terminal,
				DedupeKey:     "test-key",
				CreatedAt:     time.Now().UTC(),
			}

			// Try transitioning to every other state
			allStates := []State{
				OccurrenceStatePending,
				OccurrenceStateFired,
				OccurrenceStateSkippedMisfire,
				OccurrenceStateCaughtUp,
				OccurrenceStateClamped,
			}
			for _, to := range allStates {
				err := occ.TransitionTo(to)
				if err == nil {
					t.Errorf("expected error for transition from terminal state %s -> %s", terminal, to)
				}

				var invalidErr *ErrInvalidTransition
				if !errors.As(err, &invalidErr) {
					t.Fatalf("expected *ErrInvalidTransition, got %T", err)
				}
				// Reset state for next iteration
				occ.State = terminal
			}
		})
	}
}

func TestOccurrenceTransitionTo_InvalidFromPending(t *testing.T) {
	occ := &Occurrence{
		ID:            NewID(),
		ScheduleID:    NewID(),
		TenantID:      NewID(),
		ScheduledTime: time.Now().UTC(),
		Generation:    1,
		State:         OccurrenceStatePending,
		DedupeKey:     "test-key",
		CreatedAt:     time.Now().UTC(),
	}

	// pending to pending is not a valid transition
	err := occ.TransitionTo(OccurrenceStatePending)
	if err == nil {
		t.Error("expected error for pending -> pending")
	}
}

func TestOccurrenceTransitionTo_VersionIncrements(t *testing.T) {
	occ := &Occurrence{
		ID:            NewID(),
		ScheduleID:    NewID(),
		TenantID:      NewID(),
		ScheduledTime: time.Now().UTC(),
		Generation:    1,
		State:         OccurrenceStatePending,
		DedupeKey:     "test-key",
		CreatedAt:     time.Now().UTC(),
		Version:       1,
	}

	err := occ.TransitionTo(OccurrenceStateFired)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if occ.Version != 2 {
		t.Errorf("expected version 2, got %d", occ.Version)
	}
}
