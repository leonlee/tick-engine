package domain

import (
	"time"

	"github.com/oklog/ulid/v2"
)

// ScheduleState states.
const (
	ScheduleStateActive   State = "active"
	ScheduleStatePaused   State = "paused"
	ScheduleStateDisabled State = "disabled"
	ScheduleStateDeleted  State = "deleted"
	ScheduleStateArchived State = "archived"
)

// ScheduleStateTransitions defines valid state transitions for schedule states.
// Note: deleted -> active is valid because soft delete is reversible per CONTEXT.md.
var ScheduleStateTransitions = map[State][]State{
	ScheduleStateActive:   {ScheduleStatePaused, ScheduleStateDisabled, ScheduleStateDeleted, ScheduleStateArchived},
	ScheduleStatePaused:   {ScheduleStateActive, ScheduleStateDisabled, ScheduleStateDeleted},
	ScheduleStateDisabled: {ScheduleStateDeleted},
	ScheduleStateDeleted:  {ScheduleStateActive},
	ScheduleStateArchived: {},
}

// ScheduleState tracks the mutable runtime state of a schedule.
type ScheduleState struct {
	ScheduleID           ulid.ULID
	TenantID             ulid.ULID
	PartitionID          int
	State                State
	LastFireTime         *time.Time
	NextFireTime         *time.Time
	LastMaterializedTime *time.Time
	PauseReason          *string
	Version              int64
	DeletedAt            *time.Time
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// TransitionTo attempts to transition the schedule state to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (ss *ScheduleState) TransitionTo(to State) error {
	if err := ValidateTransition("schedule_state", ScheduleStateTransitions, ss.State, to); err != nil {
		return err
	}
	ss.State = to
	ss.Version++
	ss.UpdatedAt = time.Now().UTC()
	return nil
}
