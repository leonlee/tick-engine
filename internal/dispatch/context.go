package dispatch

import (
	"context"
	"time"
)

// JobContext wraps context.Context with ExtendTimeout capability.
// Handlers receive this and can call ExtendTimeout() for long-running work.
// The Dispatcher reads from the extend channel to adjust deadlines.
type JobContext struct {
	context.Context
	extendCh chan time.Duration
}

// NewJobContext creates a JobContext wrapping the given parent context.
// The extendCh channel is used to communicate timeout extension requests
// back to the Dispatcher's heartbeat goroutine.
func NewJobContext(parent context.Context, extendCh chan time.Duration) *JobContext {
	return &JobContext{
		Context:  parent,
		extendCh: extendCh,
	}
}

// ExtendTimeout requests additional time for the running job.
// The call is non-blocking: if the Dispatcher is not ready to receive,
// the request is silently dropped. Handlers should call this proactively
// for long-running work rather than relying on it as a guarantee.
func (jc *JobContext) ExtendTimeout(extra time.Duration) {
	select {
	case jc.extendCh <- extra:
	default:
		// Non-blocking: drop if channel is full.
	}
}
