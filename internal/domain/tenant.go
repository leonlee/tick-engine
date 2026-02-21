package domain

import (
	"encoding/json"
	"time"

	"github.com/oklog/ulid/v2"
)

// Tenant states.
const (
	TenantStateActive      State = "active"
	TenantStateSuspended   State = "suspended"
	TenantStateDeactivated State = "deactivated"
)

// TenantTransitions defines valid state transitions for tenants.
// Terminal: deactivated (no outbound transitions).
var TenantTransitions = map[State][]State{
	TenantStateActive:    {TenantStateSuspended, TenantStateDeactivated},
	TenantStateSuspended: {TenantStateActive, TenantStateDeactivated},
}

// Tenant represents a tenant in the system.
type Tenant struct {
	ID        ulid.ULID
	Name      string
	State     State
	Config    json.RawMessage
	Version   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// TransitionTo attempts to transition the tenant to the given state.
// Returns nil on success, *ErrInvalidTransition on failure.
// On success, increments Version and updates UpdatedAt.
func (t *Tenant) TransitionTo(to State) error {
	if err := ValidateTransition("tenant", TenantTransitions, t.State, to); err != nil {
		return err
	}
	t.State = to
	t.Version++
	t.UpdatedAt = time.Now().UTC()
	return nil
}
