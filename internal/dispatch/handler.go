// Package dispatch provides the job execution engine including handler routing,
// retry policies, and timeout management.
package dispatch

import (
	"context"

	"github.com/tickengine/tick-engine/internal/domain"
)

// Handler is the interface that job executors implement.
// Modeled after http.Handler for Go developer familiarity.
type Handler interface {
	Execute(ctx context.Context, job *domain.Job) Result
}

// HandleFunc is an adapter to allow use of ordinary functions as Handlers.
type HandleFunc func(ctx context.Context, job *domain.Job) Result

// Execute calls f(ctx, job).
func (f HandleFunc) Execute(ctx context.Context, job *domain.Job) Result {
	return f(ctx, job)
}

// Result captures the outcome of a handler execution.
type Result struct {
	Err       error             // nil = success
	Code      string            // machine-readable error code (e.g., "TIMEOUT", "INVALID_PAYLOAD")
	Retryable bool              // hint to Dispatcher: should this be retried?
	Metadata  map[string]string // optional key-value pairs for debugging
}
