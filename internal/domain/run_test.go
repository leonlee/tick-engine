package domain

import (
	"errors"
	"testing"
	"time"
)

func TestRunTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"started to completed", RunStateStarted, RunStateCompleted},
		{"started to timed_out", RunStateStarted, RunStateTimedOut},
		{"started to aborted", RunStateStarted, RunStateAborted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := &Run{
				ID:         NewID(),
				JobID:      NewID(),
				ScheduleID: NewID(),
				TenantID:   NewID(),
				Attempt:    1,
				State:      tt.from,
				StartedAt:  time.Now().UTC(),
				Version:    1,
				CreatedAt:  time.Now().UTC(),
				UpdatedAt:  time.Now().UTC(),
			}

			err := run.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if run.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, run.State)
			}
		})
	}
}

func TestRunTransitionTo_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"started to started", RunStateStarted, RunStateStarted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := &Run{
				ID:         NewID(),
				JobID:      NewID(),
				ScheduleID: NewID(),
				TenantID:   NewID(),
				Attempt:    1,
				State:      tt.from,
				StartedAt:  time.Now().UTC(),
				Version:    1,
			}

			err := run.TransitionTo(tt.to)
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

func TestRunTransitionTo_TerminalStates(t *testing.T) {
	terminalStates := []State{
		RunStateCompleted,
		RunStateTimedOut,
		RunStateAborted,
	}

	for _, terminal := range terminalStates {
		t.Run(string(terminal)+" is terminal", func(t *testing.T) {
			run := &Run{
				ID:         NewID(),
				JobID:      NewID(),
				ScheduleID: NewID(),
				TenantID:   NewID(),
				Attempt:    1,
				State:      terminal,
				StartedAt:  time.Now().UTC(),
				Version:    1,
			}

			allStates := []State{
				RunStateStarted, RunStateCompleted, RunStateTimedOut, RunStateAborted,
			}
			for _, to := range allStates {
				err := run.TransitionTo(to)
				if err == nil {
					t.Errorf("expected error for transition from terminal state %s -> %s", terminal, to)
				}
				// Reset for next iteration
				run.State = terminal
			}
		})
	}
}

func TestRunTransitionTo_VersionIncrements(t *testing.T) {
	run := &Run{
		ID:         NewID(),
		JobID:      NewID(),
		ScheduleID: NewID(),
		TenantID:   NewID(),
		Attempt:    1,
		State:      RunStateStarted,
		StartedAt:  time.Now().UTC(),
		Version:    1,
	}

	err := run.TransitionTo(RunStateCompleted)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if run.Version != 2 {
		t.Errorf("expected version 2, got %d", run.Version)
	}
}

func TestRunTransitionTo_UpdatedAtChanges(t *testing.T) {
	originalTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	run := &Run{
		ID:         NewID(),
		JobID:      NewID(),
		ScheduleID: NewID(),
		TenantID:   NewID(),
		Attempt:    1,
		State:      RunStateStarted,
		StartedAt:  time.Now().UTC(),
		Version:    1,
		UpdatedAt:  originalTime,
	}

	err := run.TransitionTo(RunStateCompleted)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !run.UpdatedAt.After(originalTime) {
		t.Errorf("expected UpdatedAt to change after transition, got %v", run.UpdatedAt)
	}
}
