package service

import "fmt"

// ValidationError represents a business rule or input validation failure.
// Handlers map this to a 400 Bad Request with field-level details.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation: %s: %s", e.Field, e.Message)
}

// QuotaExceededError is returned when a tenant exceeds their resource quota.
// Handlers map this to a 429 Too Many Requests response.
type QuotaExceededError struct {
	Resource string
	Limit    int
	Current  int
}

func (e *QuotaExceededError) Error() string {
	return fmt.Sprintf("quota exceeded: %s limit %d, current %d", e.Resource, e.Limit, e.Current)
}

// NotFoundError is returned when a requested entity does not exist.
// Handlers map this to a 404 Not Found response.
type NotFoundError struct {
	Entity string
	ID     string
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("%s not found: %s", e.Entity, e.ID)
}

// ConflictError is returned when an optimistic locking conflict is detected.
// Handlers map this to a 409 Conflict response.
type ConflictError struct {
	Entity string
	ID     string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("conflict: %s %s was modified by another request", e.Entity, e.ID)
}
