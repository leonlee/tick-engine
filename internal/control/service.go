// Package control provides the operator control plane for issuing pause,
// resume, and drain commands to connected executors via the WebSocket hub.
// Commands are tracked in-memory with status polling support.
package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// ForceResolver is called by the control plane to force-resolve a
// pending_deps job to queued, bypassing gate evaluation.
type ForceResolver interface {
	ForceResolve(ctx context.Context, jobID, scheduleID string) error
}

// CommandHub abstracts the WebSocket hub operations needed by the control
// plane. This decouples the control package from the concrete ExecutorHub.
type CommandHub interface {
	DispatchCommand(cmd *wsconn.ControlCommand)
	DrainExecutor(executorID string)
	ConnectedExecutors() []string
}

// ErrCommandNotFound is returned when a command ID is not found in the
// in-memory store.
var ErrCommandNotFound = errors.New("command not found")

// ErrValidation is returned when a control command fails validation.
var ErrValidation = errors.New("validation error")

// validActions are the allowed control command actions.
var validActions = map[string]struct{}{
	"pause":         {},
	"resume":        {},
	"drain":         {},
	"force_resolve": {},
}

// validTargetTypes are the allowed control command target types.
var validTargetTypes = map[string]struct{}{
	"schedule": {},
	"executor": {},
	"system":   {},
	"job":      {},
}

// CommandStatus tracks the lifecycle of a control command.
type CommandStatus struct {
	CommandID  string    `json:"command_id"`
	Action     string    `json:"action"`
	TargetType string    `json:"target_type"`
	TargetID   string    `json:"target_id"`
	Status     string    `json:"status"` // accepted, delivered, expired
	IssuedAt   time.Time `json:"issued_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// CommandService validates, tracks, and dispatches control commands to
// executors via the hub.
type CommandService struct {
	hub           CommandHub
	forceResolver ForceResolver // nil until SetForceResolver is called
	commands      map[string]*CommandStatus
	mu            sync.RWMutex
	defaultTTL    time.Duration
	logger        *slog.Logger
}

// SetForceResolver configures the DAG force-resolve handler.
// Called during wiring in main.go after the resolver is created.
func (s *CommandService) SetForceResolver(resolver ForceResolver) {
	s.forceResolver = resolver
}

// NewCommandService creates a new CommandService. The defaultTTL is used
// when a command does not specify its own TTL.
func NewCommandService(hub CommandHub, defaultTTL time.Duration, logger *slog.Logger) *CommandService {
	if logger == nil {
		logger = slog.Default()
	}
	return &CommandService{
		hub:        hub,
		commands:   make(map[string]*CommandStatus),
		defaultTTL: defaultTTL,
		logger:     logger,
	}
}

// Accept validates and dispatches a control command. It auto-generates a
// command ID if empty, applies the default TTL when TTLSeconds <= 0, and
// stores the command status for later polling.
func (s *CommandService) Accept(ctx context.Context, cmd *wsconn.ControlCommand) error {
	// Validate action.
	if _, ok := validActions[cmd.Action]; !ok {
		return errors.Join(ErrValidation, fmt.Errorf("action must be one of: pause, resume, drain, force_resolve"))
	}
	// Validate target type.
	if _, ok := validTargetTypes[cmd.TargetType]; !ok {
		return errors.Join(ErrValidation, fmt.Errorf("target_type must be one of: schedule, executor, system, job"))
	}

	// Auto-generate command ID if empty.
	if cmd.CommandID == "" {
		cmd.CommandID = domain.NewID().String()
	}

	ctx = observability.WithCorrelation(ctx,
		slog.String("component", "control"),
		slog.String("command_id", cmd.CommandID),
		slog.String("action", cmd.Action),
	)
	logger := observability.LogFromContext(ctx)

	// Apply default TTL if not specified.
	if cmd.TTLSeconds <= 0 {
		cmd.TTLSeconds = int64(s.defaultTTL.Seconds())
	}

	// Set issued time.
	cmd.IssuedAt = time.Now().UTC()

	now := time.Now().UTC()

	// Store command status as accepted.
	status := &CommandStatus{
		CommandID:  cmd.CommandID,
		Action:     cmd.Action,
		TargetType: cmd.TargetType,
		TargetID:   cmd.TargetID,
		Status:     "accepted",
		IssuedAt:   cmd.IssuedAt,
		UpdatedAt:  now,
	}

	s.mu.Lock()
	s.commands[cmd.CommandID] = status
	s.mu.Unlock()

	// Handle force_resolve: direct DB operation, not dispatched via WebSocket.
	if cmd.Action == "force_resolve" && cmd.TargetType == "job" {
		return s.handleForceResolve(ctx, cmd, status)
	}

	// For drain: set server-side isDraining flag immediately, then broadcast.
	if cmd.Action == "drain" {
		s.hub.DrainExecutor(cmd.TargetID)
	}

	// Dispatch to connected executors.
	s.hub.DispatchCommand(cmd)

	// Update status to delivered.
	s.mu.Lock()
	status.Status = "delivered"
	status.UpdatedAt = time.Now().UTC()
	s.mu.Unlock()

	observability.ControlCommandsIssued.WithLabelValues(cmd.Action).Inc()

	logger.Info("control command dispatched",
		"target_type", cmd.TargetType,
		"target_id", cmd.TargetID,
	)

	return nil
}

// handleForceResolve processes a force_resolve command by calling the
// ForceResolver directly. The target_id format is "jobID:scheduleID".
func (s *CommandService) handleForceResolve(ctx context.Context, cmd *wsconn.ControlCommand, status *CommandStatus) error {
	logger := observability.LogFromContext(ctx)

	if s.forceResolver == nil {
		s.mu.Lock()
		status.Status = "failed"
		status.UpdatedAt = time.Now().UTC()
		s.mu.Unlock()
		return errors.Join(ErrValidation, fmt.Errorf("force_resolve not available: DAG resolver not configured"))
	}

	// Parse target_id as "jobID:scheduleID".
	parts := strings.SplitN(cmd.TargetID, ":", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		s.mu.Lock()
		status.Status = "failed"
		status.UpdatedAt = time.Now().UTC()
		s.mu.Unlock()
		return errors.Join(ErrValidation, fmt.Errorf("force_resolve target_id must be 'jobID:scheduleID'"))
	}

	jobID, scheduleID := parts[0], parts[1]

	if err := s.forceResolver.ForceResolve(ctx, jobID, scheduleID); err != nil {
		s.mu.Lock()
		status.Status = "failed"
		status.UpdatedAt = time.Now().UTC()
		s.mu.Unlock()
		return fmt.Errorf("force_resolve failed: %w", err)
	}

	s.mu.Lock()
	status.Status = "delivered"
	status.UpdatedAt = time.Now().UTC()
	s.mu.Unlock()

	observability.ControlCommandsIssued.WithLabelValues(cmd.Action).Inc()

	logger.Info("force_resolve command executed",
		"job_id", jobID,
		"schedule_id", scheduleID,
	)

	return nil
}

// GetStatus returns the status of a previously accepted command.
func (s *CommandService) GetStatus(commandID string) (*CommandStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	status, ok := s.commands[commandID]
	if !ok {
		return nil, ErrCommandNotFound
	}
	return status, nil
}

// ListRecent returns the most recent N commands sorted by IssuedAt descending.
func (s *CommandService) ListRecent(limit int) []*CommandStatus {
	s.mu.RLock()
	all := make([]*CommandStatus, 0, len(s.commands))
	for _, cs := range s.commands {
		all = append(all, cs)
	}
	s.mu.RUnlock()

	sort.Slice(all, func(i, j int) bool {
		return all[i].IssuedAt.After(all[j].IssuedAt)
	})

	if limit > 0 && limit < len(all) {
		return all[:limit]
	}
	return all
}
