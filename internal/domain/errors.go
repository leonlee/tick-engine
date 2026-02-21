package domain

import "fmt"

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
