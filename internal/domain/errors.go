package domain

import (
	"errors"
	"fmt"
)

// ErrVersionConflict indicates an optimistic concurrency control failure.
// The row's current version does not match the expected version.
var ErrVersionConflict = errors.New("version conflict")

// ErrInvalidTransition is returned when a state transition is not allowed
// by the entity's transition table.
type ErrInvalidTransition struct {
	EntityType string
	From       State
	To         State
}

func (e *ErrInvalidTransition) Error() string {
	return fmt.Sprintf("invalid %s transition: %s -> %s", e.EntityType, e.From, e.To)
}
