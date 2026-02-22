package domain

import (
	"errors"
	"testing"
	"time"
)

func TestScheduleStateTransitionTo_ValidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"active to paused", ScheduleStateActive, ScheduleStatePaused},
		{"active to disabled", ScheduleStateActive, ScheduleStateDisabled},
		{"active to deleted", ScheduleStateActive, ScheduleStateDeleted},
		{"active to archived", ScheduleStateActive, ScheduleStateArchived},
		{"paused to active", ScheduleStatePaused, ScheduleStateActive},
		{"paused to disabled", ScheduleStatePaused, ScheduleStateDisabled},
		{"paused to deleted", ScheduleStatePaused, ScheduleStateDeleted},
		{"disabled to deleted", ScheduleStateDisabled, ScheduleStateDeleted},
		{"deleted to active", ScheduleStateDeleted, ScheduleStateActive},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ss := &ScheduleState{
				ScheduleID: NewID(),
				TenantID:   NewID(),
				State:      tt.from,
				Version:    1,
				CreatedAt:  time.Now().UTC(),
				UpdatedAt:  time.Now().UTC(),
			}

			err := ss.TransitionTo(tt.to)
			if err != nil {
				t.Errorf("expected valid transition %s -> %s, got error: %v", tt.from, tt.to, err)
			}
			if ss.State != tt.to {
				t.Errorf("expected state %s, got %s", tt.to, ss.State)
			}
		})
	}
}

func TestScheduleStateTransitionTo_InvalidTransitions(t *testing.T) {
	tests := []struct {
		name string
		from State
		to   State
	}{
		{"active to active", ScheduleStateActive, ScheduleStateActive},
		{"paused to paused", ScheduleStatePaused, ScheduleStatePaused},
		{"disabled to active", ScheduleStateDisabled, ScheduleStateActive},
		{"disabled to paused", ScheduleStateDisabled, ScheduleStatePaused},
		{"disabled to disabled", ScheduleStateDisabled, ScheduleStateDisabled},
		{"deleted to paused", ScheduleStateDeleted, ScheduleStatePaused},
		{"deleted to disabled", ScheduleStateDeleted, ScheduleStateDisabled},
		{"deleted to deleted", ScheduleStateDeleted, ScheduleStateDeleted},
		{"archived to active", ScheduleStateArchived, ScheduleStateActive},
		{"archived to paused", ScheduleStateArchived, ScheduleStatePaused},
		{"archived to disabled", ScheduleStateArchived, ScheduleStateDisabled},
		{"archived to deleted", ScheduleStateArchived, ScheduleStateDeleted},
		{"archived to archived", ScheduleStateArchived, ScheduleStateArchived},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ss := &ScheduleState{
				ScheduleID: NewID(),
				TenantID:   NewID(),
				State:      tt.from,
				Version:    1,
			}

			err := ss.TransitionTo(tt.to)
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

func TestScheduleStateTransitionTo_VersionIncrements(t *testing.T) {
	ss := &ScheduleState{
		ScheduleID: NewID(),
		TenantID:   NewID(),
		State:      ScheduleStateActive,
		Version:    1,
	}

	err := ss.TransitionTo(ScheduleStatePaused)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ss.Version != 2 {
		t.Errorf("expected version 2, got %d", ss.Version)
	}
}

func TestScheduleStateTransitionTo_UpdatedAtChanges(t *testing.T) {
	originalTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	ss := &ScheduleState{
		ScheduleID: NewID(),
		TenantID:   NewID(),
		State:      ScheduleStateActive,
		Version:    1,
		UpdatedAt:  originalTime,
	}

	err := ss.TransitionTo(ScheduleStatePaused)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !ss.UpdatedAt.After(originalTime) {
		t.Errorf("expected UpdatedAt to change after transition, got %v", ss.UpdatedAt)
	}
}

func TestScheduleStateTransitionTo_DeletedCanRestoreToActive(t *testing.T) {
	// Soft delete is reversible per CONTEXT.md
	ss := &ScheduleState{
		ScheduleID: NewID(),
		TenantID:   NewID(),
		State:      ScheduleStateDeleted,
		Version:    1,
	}

	err := ss.TransitionTo(ScheduleStateActive)
	if err != nil {
		t.Errorf("deleted -> active should be valid (soft delete is reversible), got error: %v", err)
	}

	if ss.State != ScheduleStateActive {
		t.Errorf("expected state active, got %s", ss.State)
	}
}

func TestScheduleStateTransitionTo_ActiveToArchived(t *testing.T) {
	// One-time schedules can transition to archived after firing
	ss := &ScheduleState{
		ScheduleID: NewID(),
		TenantID:   NewID(),
		State:      ScheduleStateActive,
		Version:    1,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}

	err := ss.TransitionTo(ScheduleStateArchived)
	if err != nil {
		t.Errorf("active -> archived should be valid for one-time schedules, got error: %v", err)
	}

	if ss.State != ScheduleStateArchived {
		t.Errorf("expected state archived, got %s", ss.State)
	}
	if ss.Version != 2 {
		t.Errorf("expected version 2, got %d", ss.Version)
	}
}

func TestScheduleStateTransitionTo_ArchivedIsTerminal(t *testing.T) {
	// Archived is a terminal state -- no outbound transitions allowed
	allStates := []State{
		ScheduleStateActive,
		ScheduleStatePaused,
		ScheduleStateDisabled,
		ScheduleStateDeleted,
		ScheduleStateArchived,
	}

	for _, target := range allStates {
		t.Run("archived to "+string(target), func(t *testing.T) {
			ss := &ScheduleState{
				ScheduleID: NewID(),
				TenantID:   NewID(),
				State:      ScheduleStateArchived,
				Version:    1,
			}

			err := ss.TransitionTo(target)
			if err == nil {
				t.Errorf("archived -> %s should be invalid (archived is terminal)", target)
			}

			var invalidErr *ErrInvalidTransition
			if !errors.As(err, &invalidErr) {
				t.Fatalf("expected *ErrInvalidTransition, got %T", err)
			}
		})
	}
}
