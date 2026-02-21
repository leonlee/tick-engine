package domain

// State represents the current lifecycle state of a domain entity.
type State string

// ValidateTransition checks if a state transition is valid for the given entity type.
// Returns nil for valid transitions, *ErrInvalidTransition for invalid ones.
func ValidateTransition(entityType string, transitions map[State][]State, from, to State) error {
	allowed, ok := transitions[from]
	if !ok {
		return &ErrInvalidTransition{EntityType: entityType, From: from, To: to}
	}
	for _, s := range allowed {
		if s == to {
			return nil
		}
	}
	return &ErrInvalidTransition{EntityType: entityType, From: from, To: to}
}
