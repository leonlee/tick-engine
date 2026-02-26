package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// Job states.
const (
	JobStateQueued       State = "queued"
	JobStateRunning      State = "running"
	JobStatePaused       State = "paused"
	JobStateCancelled    State = "cancelled"
	JobStateTimedOut     State = "timed_out"
	JobStateSucceeded    State = "succeeded"
	JobStateFailed       State = "failed"
	JobStateDeadLettered State = "dead_lettered"
	JobStateSkipped      State = "skipped"      // Dispatch-time skip: schedule was paused/cancelled after promotion
	JobStatePendingDeps  State = "pending_deps"  // Waiting for upstream DAG dependencies to resolve
	JobStateDepFailed    State = "dep_failed"    // Upstream dependency gate failed or timed out
)

// JobTransitions defines valid state transitions for jobs.
// Terminal: succeeded, cancelled, timed_out, dead_lettered, skipped, dep_failed.
var JobTransitions = map[State][]State{
	JobStateQueued:      {JobStateRunning, JobStateCancelled, JobStatePaused, JobStateSkipped},
	JobStateRunning:     {JobStateSucceeded, JobStateFailed, JobStateTimedOut, JobStateCancelled},
	JobStatePaused:      {JobStateQueued, JobStateCancelled},
	JobStateFailed:      {JobStateQueued, JobStateDeadLettered}, // queued = retry
	JobStatePendingDeps: {JobStateQueued, JobStateDepFailed, JobStateCancelled},
	// dep_failed is terminal -- no outgoing transitions
}

// Job represents a unit of work created from an occurrence.
type Job struct {
	ID             ulid.ULID
	TenantID       ulid.ULID
	ScheduleID     ulid.ULID
	OccurrenceID   ulid.ULID
	ScheduledTime  time.Time
	Priority       int
	PartitionKey   string
	HandlerRef     string // Denormalized from schedule_definitions for Dispatcher routing
	State          State
	Payload        json.RawMessage
	TimeoutMs      int64
	IdempotencyKey string
	PartitionID    int
	Version        int64
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// TransitionTo attempts to transition the job to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (j *Job) TransitionTo(to State) error {
	if err := ValidateTransition("job", JobTransitions, j.State, to); err != nil {
		return err
	}
	j.State = to
	j.Version++
	j.UpdatedAt = time.Now().UTC()
	return nil
}
