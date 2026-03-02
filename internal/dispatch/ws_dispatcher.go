package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// HintDispatcher sends a hint to a connected WebSocket executor.
// Implemented by *wsconn.ExecutorHub. Defined as a narrow interface so that
// the dispatch package does not depend on the full hub implementation,
// enabling straightforward test doubles.
type HintDispatcher interface {
	DispatchHint(hint *wsconn.HintMessage) error
}

// WSDispatcher adapts the WebSocket executor hub to the JobDispatcher
// interface. It converts DispatchRequest to a HintMessage and routes
// through the hub. Transport-specific details (hint IDs, message encoding)
// are encapsulated here.
type WSDispatcher struct {
	hub    HintDispatcher
	logger *slog.Logger
}

// Compile-time interface check: WSDispatcher implements JobDispatcher.
var _ JobDispatcher = (*WSDispatcher)(nil)

// NewWSDispatcher creates a WSDispatcher backed by the given hub.
func NewWSDispatcher(hub HintDispatcher, logger *slog.Logger) *WSDispatcher {
	if logger == nil {
		logger = slog.Default()
	}
	return &WSDispatcher{hub: hub, logger: logger}
}

// Dispatch converts a DispatchRequest to a HintMessage and sends it through
// the WebSocket hub. Returns nil on success or an error wrapping the hub's
// error (e.g., ErrNoExecutorAvailable, ErrExecutorOverloaded).
func (w *WSDispatcher) Dispatch(ctx context.Context, req DispatchRequest) error {
	hint := &wsconn.HintMessage{
		HintID:        domain.NewID().String(),
		JobID:         req.Job.ID.String(),
		ScheduleID:    req.Job.ScheduleID.String(),
		ScheduledTime: req.Job.ScheduledTime.Format(time.RFC3339),
		TenantID:      req.Job.TenantID.String(),
	}
	if err := w.hub.DispatchHint(hint); err != nil {
		return fmt.Errorf("ws dispatch: %w", err)
	}
	return nil
}
