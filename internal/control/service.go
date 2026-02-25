// Package control provides the operator control plane for issuing pause,
// resume, and drain commands to connected executors via the WebSocket hub.
// Commands are tracked in-memory with status polling support.
package control

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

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
	"pause":  {},
	"resume": {},
	"drain":  {},
}

// validTargetTypes are the allowed control command target types.
var validTargetTypes = map[string]struct{}{
	"schedule": {},
	"executor": {},
	"system":   {},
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
	hub        CommandHub
	commands   map[string]*CommandStatus
	mu         sync.RWMutex
	defaultTTL time.Duration
	logger     *slog.Logger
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
func (s *CommandService) Accept(_ context.Context, cmd *wsconn.ControlCommand) error {
	// Validate action.
	if _, ok := validActions[cmd.Action]; !ok {
		return errors.Join(ErrValidation, errors.New("action must be one of: pause, resume, drain"))
	}
	// Validate target type.
	if _, ok := validTargetTypes[cmd.TargetType]; !ok {
		return errors.Join(ErrValidation, errors.New("target_type must be one of: schedule, executor, system"))
	}

	// Auto-generate command ID if empty.
	if cmd.CommandID == "" {
		cmd.CommandID = domain.NewID().String()
	}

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

	s.logger.Info("control command dispatched",
		"command_id", cmd.CommandID,
		"action", cmd.Action,
		"target_type", cmd.TargetType,
		"target_id", cmd.TargetID,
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
