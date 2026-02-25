package control

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// CreateCommandRequest is the JSON body for POST /v1/control/commands.
type CreateCommandRequest struct {
	Action     string          `json:"action"`
	TargetType string          `json:"target_type"`
	TargetID   string          `json:"target_id"`
	Version    int64           `json:"version"`
	TTLSeconds int64           `json:"ttl_seconds"`
	Params     json.RawMessage `json:"params,omitempty"`
}

// CreateCommandResponse is returned on successful command creation.
type CreateCommandResponse struct {
	CommandID string `json:"command_id"`
	Status    string `json:"status"`
}

// ControlHandler provides HTTP handlers for the control plane REST API.
type ControlHandler struct {
	service *CommandService
	logger  *slog.Logger
}

// NewControlHandler creates a new ControlHandler.
func NewControlHandler(service *CommandService, logger *slog.Logger) *ControlHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &ControlHandler{
		service: service,
		logger:  logger,
	}
}

// CreateCommand handles POST /v1/control/commands. It decodes the request,
// delegates to CommandService.Accept, and responds with 202 Accepted.
func (h *ControlHandler) CreateCommand(w http.ResponseWriter, r *http.Request) {
	var req CreateCommandRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}

	cmd := &wsconn.ControlCommand{
		Action:     req.Action,
		TargetType: req.TargetType,
		TargetID:   req.TargetID,
		Version:    req.Version,
		TTLSeconds: req.TTLSeconds,
		Params:     req.Params,
	}

	if err := h.service.Accept(r.Context(), cmd); err != nil {
		if errors.Is(err, ErrValidation) {
			h.writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		h.logger.Error("failed to accept command", "error", err)
		h.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		return
	}

	h.writeJSON(w, http.StatusAccepted, CreateCommandResponse{
		CommandID: cmd.CommandID,
		Status:    "accepted",
	})
}

// GetCommandStatus handles GET /v1/control/commands/{commandID}.
func (h *ControlHandler) GetCommandStatus(w http.ResponseWriter, r *http.Request) {
	commandID := chi.URLParam(r, "commandID")
	if commandID == "" {
		h.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing command_id"})
		return
	}

	status, err := h.service.GetStatus(commandID)
	if err != nil {
		if errors.Is(err, ErrCommandNotFound) {
			h.writeJSON(w, http.StatusNotFound, map[string]string{"error": "command not found"})
			return
		}
		h.logger.Error("failed to get command status", "error", err, "command_id", commandID)
		h.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		return
	}

	h.writeJSON(w, http.StatusOK, status)
}

// writeJSON encodes v as JSON and writes it to w with the given status code.
func (h *ControlHandler) writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		h.logger.Error("failed to encode response", "error", err)
	}
}

// RegisterControlRoutes mounts control plane routes on the given chi router.
func RegisterControlRoutes(r chi.Router, h *ControlHandler) {
	r.Route("/v1/control/commands", func(r chi.Router) {
		r.Post("/", h.CreateCommand)
		r.Get("/{commandID}", h.GetCommandStatus)
	})
}
