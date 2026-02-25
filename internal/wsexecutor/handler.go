// Package wsexecutor provides client-side WebSocket infrastructure for
// executors connecting to the scheduler. It includes a reconnecting client
// with exponential backoff, hint dispatch to application handlers, and
// result reporting.
package wsexecutor

import (
	"context"

	"github.com/tickengine/tick-engine/internal/wsconn"
)

// HintResult is the outcome of executing a dispatched hint. The executor's
// HintHandler returns this after processing a job.
type HintResult struct {
	Status     string  // "succeeded" or "failed"
	Error      *string // non-nil on failure
	ResultCode *string // application-defined result code
	DurationMs int64   // execution duration in milliseconds
}

// HintHandler is implemented by application code to execute dispatched jobs.
// The executor client calls HandleHint when it receives a hint from the
// scheduler. Implementations should be safe for concurrent use.
type HintHandler interface {
	HandleHint(ctx context.Context, hint *wsconn.HintMessage) HintResult
}

// CommandHandler is an optional handler for control commands received by the
// executor (e.g., drain, pause). If nil is passed to NewExecutorClient,
// commands are acknowledged but not processed.
type CommandHandler interface {
	HandleCommand(ctx context.Context, cmd *wsconn.ControlCommand) error
}
