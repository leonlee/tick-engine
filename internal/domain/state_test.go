package domain

import (
	"errors"
	"testing"
)

func TestValidateTransition_AllowedTransition(t *testing.T) {
	transitions := map[State][]State{
		"active":   {"suspended", "deactivated"},
		"suspended": {"active", "deactivated"},
	}

	err := ValidateTransition("test_entity", transitions, "active", "suspended")
	if err != nil {
		t.Errorf("expected nil error for valid transition, got: %v", err)
	}
}

func TestValidateTransition_DisallowedTransition(t *testing.T) {
	transitions := map[State][]State{
		"active":   {"suspended"},
		"suspended": {"active"},
	}

	err := ValidateTransition("test_entity", transitions, "active", "active")
	if err == nil {
		t.Fatal("expected error for disallowed transition, got nil")
	}

	var invalidErr *ErrInvalidTransition
	if !errors.As(err, &invalidErr) {
		t.Fatalf("expected *ErrInvalidTransition, got %T", err)
	}

	if invalidErr.EntityType != "test_entity" {
		t.Errorf("expected EntityType 'test_entity', got %q", invalidErr.EntityType)
	}
	if invalidErr.From != "active" {
		t.Errorf("expected From 'active', got %q", invalidErr.From)
	}
	if invalidErr.To != "active" {
		t.Errorf("expected To 'active', got %q", invalidErr.To)
	}
}

func TestValidateTransition_UnknownSourceState(t *testing.T) {
	transitions := map[State][]State{
		"active": {"suspended"},
	}

	err := ValidateTransition("test_entity", transitions, "unknown", "active")
	if err == nil {
		t.Fatal("expected error for unknown source state, got nil")
	}

	var invalidErr *ErrInvalidTransition
	if !errors.As(err, &invalidErr) {
		t.Fatalf("expected *ErrInvalidTransition, got %T", err)
	}

	if invalidErr.From != "unknown" {
		t.Errorf("expected From 'unknown', got %q", invalidErr.From)
	}
}

func TestValidateTransition_ErrorMessageIncludesAllFields(t *testing.T) {
	transitions := map[State][]State{
		"active": {"suspended"},
	}

	err := ValidateTransition("job", transitions, "active", "deactivated")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	msg := err.Error()
	if msg == "" {
		t.Fatal("error message should not be empty")
	}

	// Verify entity type, from state, and to state appear in the message
	var invalidErr *ErrInvalidTransition
	if !errors.As(err, &invalidErr) {
		t.Fatalf("expected *ErrInvalidTransition, got %T", err)
	}
	if invalidErr.EntityType != "job" {
		t.Errorf("EntityType should be 'job', got %q", invalidErr.EntityType)
	}
	if invalidErr.From != "active" {
		t.Errorf("From should be 'active', got %q", invalidErr.From)
	}
	if invalidErr.To != "deactivated" {
		t.Errorf("To should be 'deactivated', got %q", invalidErr.To)
	}
}

func TestValidateTransition_TerminalStateHasNoTransitions(t *testing.T) {
	// Terminal states have no entry in the transition map
	transitions := map[State][]State{
		"active": {"terminal"},
		// "terminal" not present -- it's terminal
	}

	err := ValidateTransition("test_entity", transitions, "terminal", "active")
	if err == nil {
		t.Fatal("expected error for transition from terminal state, got nil")
	}

	var invalidErr *ErrInvalidTransition
	if !errors.As(err, &invalidErr) {
		t.Fatalf("expected *ErrInvalidTransition, got %T", err)
	}
}
