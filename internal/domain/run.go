package domain

import (
	"time"

	"github.com/oklog/ulid/v2"
)

// Run states.
const (
	RunStateStarted   State = "started"
	RunStateCompleted State = "completed"
	RunStateTimedOut  State = "timed_out"
	RunStateAborted   State = "aborted"
)

// RunTransitions defines valid state transitions for runs.
// Terminal: completed, timed_out, aborted.
var RunTransitions = map[State][]State{
	RunStateStarted: {RunStateCompleted, RunStateTimedOut, RunStateAborted},
}

// Run represents a single execution attempt of a job.
type Run struct {
	ID         ulid.ULID
	JobID      ulid.ULID
	ScheduleID ulid.ULID
	TenantID   ulid.ULID
	Attempt    int
	State      State
	StartedAt  time.Time
	EndedAt    *time.Time
	ResultCode *string
	Error      *string
	RetryAt    *time.Time
	Version    int64
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// TransitionTo attempts to transition the run to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (r *Run) TransitionTo(to State) error {
	if err := ValidateTransition("run", RunTransitions, r.State, to); err != nil {
		return err
	}
	r.State = to
	r.Version++
	r.UpdatedAt = time.Now().UTC()
	return nil
}
