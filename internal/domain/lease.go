package domain

import (
	"time"

	"github.com/oklog/ulid/v2"
)

// Lease states.
const (
	LeaseStateAcquired State = "acquired"
	LeaseStateActive   State = "active"
	LeaseStateReleased State = "released"
	LeaseStateExpired  State = "expired"
	LeaseStateFenced   State = "fenced"
)

// LeaseTransitions defines valid state transitions for leases.
// Terminal: released, expired, fenced.
var LeaseTransitions = map[State][]State{
	LeaseStateAcquired: {LeaseStateActive, LeaseStateReleased, LeaseStateExpired},
	LeaseStateActive:   {LeaseStateReleased, LeaseStateExpired, LeaseStateFenced},
}

// Lease represents a distributed lock on a resource.
type Lease struct {
	ID           ulid.ULID
	ResourceType string
	ResourceID   string
	Holder       string
	State        State
	FencingToken int64
	ExpiresAt    time.Time
	RenewedAt    time.Time
	Version      int64
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// TransitionTo attempts to transition the lease to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (l *Lease) TransitionTo(to State) error {
	if err := ValidateTransition("lease", LeaseTransitions, l.State, to); err != nil {
		return err
	}
	l.State = to
	l.Version++
	l.UpdatedAt = time.Now().UTC()
	return nil
}
