package domain

import (
	"errors"
	"testing"
	"time"
)

func TestJobTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		// From queued
		{"queued to running", JobStateQueued, JobStateRunning},
		{"queued to cancelled", JobStateQueued, JobStateCancelled},
		{"queued to paused", JobStateQueued, JobStatePaused},
		{"queued to skipped", JobStateQueued, JobStateSkipped},
		// From running
		{"running to succeeded", JobStateRunning, JobStateSucceeded},
		{"running to failed", JobStateRunning, JobStateFailed},
		{"running to timed_out", JobStateRunning, JobStateTimedOut},
		{"running to cancelled", JobStateRunning, JobStateCancelled},
		// From paused
		{"paused to queued", JobStatePaused, JobStateQueued},
		{"paused to cancelled", JobStatePaused, JobStateCancelled},
		// From failed (retry)
		{"failed to queued", JobStateFailed, JobStateQueued},
		{"failed to dead_lettered", JobStateFailed, JobStateDeadLettered},
		// From pending_deps (DAG resolution)
		{"pending_deps to queued", JobStatePendingDeps, JobStateQueued},
		{"pending_deps to dep_failed", JobStatePendingDeps, JobStateDepFailed},
		{"pending_deps to cancelled", JobStatePendingDeps, JobStateCancelled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{
				ID:        NewID(),
				TenantID:  NewID(),
				ScheduleID: NewID(),
				OccurrenceID: NewID(),
				State:     tt.from,
				Version:   1,
				CreatedAt: time.Now().UTC(),
				UpdatedAt: time.Now().UTC(),
			}

			err := job.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if job.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, job.State)
			}
		})
	}
}

func TestJobTransitionTo_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"queued to succeeded", JobStateQueued, JobStateSucceeded},
		{"queued to failed", JobStateQueued, JobStateFailed},
		{"queued to timed_out", JobStateQueued, JobStateTimedOut},
		{"queued to dead_lettered", JobStateQueued, JobStateDeadLettered},
		{"running to queued", JobStateRunning, JobStateQueued},
		{"running to paused", JobStateRunning, JobStatePaused},
		{"running to dead_lettered", JobStateRunning, JobStateDeadLettered},
		{"paused to running", JobStatePaused, JobStateRunning},
		{"paused to failed", JobStatePaused, JobStateFailed},
		{"paused to succeeded", JobStatePaused, JobStateSucceeded},
		{"failed to running", JobStateFailed, JobStateRunning},
		{"failed to paused", JobStateFailed, JobStatePaused},
		{"failed to cancelled", JobStateFailed, JobStateCancelled},
		// Invalid: pending_deps cannot skip to running
		{"pending_deps to running", JobStatePendingDeps, JobStateRunning},
		// Invalid: dep_failed is terminal
		{"dep_failed to queued", JobStateDepFailed, JobStateQueued},
		{"dep_failed to pending_deps", JobStateDepFailed, JobStatePendingDeps},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &Job{
				ID:      NewID(),
				TenantID: NewID(),
				ScheduleID: NewID(),
				OccurrenceID: NewID(),
				State:   tt.from,
				Version: 1,
			}

			err := job.TransitionTo(tt.to)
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

func TestJobTransitionTo_TerminalStates(t *testing.T) {
	terminalStates := []State{
		JobStateSucceeded,
		JobStateCancelled,
		JobStateTimedOut,
		JobStateDeadLettered,
		JobStateSkipped,
		JobStateDepFailed,
	}

	for _, terminal := range terminalStates {
		t.Run(string(terminal)+" is terminal", func(t *testing.T) {
			job := &Job{
				ID:      NewID(),
				TenantID: NewID(),
				ScheduleID: NewID(),
				OccurrenceID: NewID(),
				State:   terminal,
				Version: 1,
			}

			allStates := []State{
				JobStateQueued, JobStateRunning, JobStatePaused,
				JobStateCancelled, JobStateTimedOut, JobStateSucceeded,
				JobStateFailed, JobStateDeadLettered, JobStatePendingDeps, JobStateDepFailed,
			}
			for _, to := range allStates {
				err := job.TransitionTo(to)
				if err == nil {
					t.Errorf("expected error for transition from terminal state %s -> %s", terminal, to)
				}
				// Reset for next iteration
				job.State = terminal
			}
		})
	}
}

func TestJobTransitionTo_VersionIncrements(t *testing.T) {
	job := &Job{
		ID:      NewID(),
		TenantID: NewID(),
		ScheduleID: NewID(),
		OccurrenceID: NewID(),
		State:   JobStateQueued,
		Version: 1,
	}

	err := job.TransitionTo(JobStateRunning)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if job.Version != 2 {
		t.Errorf("expected version 2, got %d", job.Version)
	}
}

func TestJobTransitionTo_UpdatedAtChanges(t *testing.T) {
	originalTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	job := &Job{
		ID:      NewID(),
		TenantID: NewID(),
		ScheduleID: NewID(),
		OccurrenceID: NewID(),
		State:     JobStateQueued,
		Version:   1,
		UpdatedAt: originalTime,
	}

	err := job.TransitionTo(JobStateRunning)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !job.UpdatedAt.After(originalTime) {
		t.Errorf("expected UpdatedAt to change after transition, got %v", job.UpdatedAt)
	}
}

func TestJobTransitionTo_StateChangesToTarget(t *testing.T) {
	job := &Job{
		ID:      NewID(),
		TenantID: NewID(),
		ScheduleID: NewID(),
		OccurrenceID: NewID(),
		State:   JobStateQueued,
		Version: 1,
	}

	err := job.TransitionTo(JobStateRunning)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if job.State != JobStateRunning {
		t.Errorf("expected state %s, got %s", JobStateRunning, job.State)
	}
}
