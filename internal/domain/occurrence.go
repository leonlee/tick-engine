package domain

import (
	"time"

	"github.com/oklog/ulid/v2"
)

// Occurrence states.
const (
	OccurrenceStatePending        State = "pending"
	OccurrenceStateFired          State = "fired"
	OccurrenceStateSkippedMisfire State = "skipped_misfire"
	OccurrenceStateCaughtUp       State = "caught_up"
	OccurrenceStateClamped        State = "clamped"
)

// OccurrenceTransitions defines valid state transitions for occurrences.
// Only pending has outbound transitions; all others are terminal.
var OccurrenceTransitions = map[State][]State{
	OccurrenceStatePending: {
		OccurrenceStateFired,
		OccurrenceStateSkippedMisfire,
		OccurrenceStateCaughtUp,
		OccurrenceStateClamped,
	},
}

// Occurrence represents a single scheduled time point for a schedule.
type Occurrence struct {
	ID            ulid.ULID
	ScheduleID    ulid.ULID
	TenantID      ulid.ULID
	ScheduledTime time.Time
	Generation    int
	State         State
	DedupeKey     string
	PartitionID   int
	Version       int64
	CreatedAt     time.Time
}

// TransitionTo attempts to transition the occurrence to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version.
func (o *Occurrence) TransitionTo(to State) error {
	if err := ValidateTransition("occurrence", OccurrenceTransitions, o.State, to); err != nil {
		return err
	}
	o.State = to
	o.Version++
	return nil
}
