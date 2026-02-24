package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/service"
)

// DeadLetterHandler handles HTTP requests for dead-letter inspection and replay.
type DeadLetterHandler struct {
	service *service.DeadLetterService
	logger  *slog.Logger
}

// NewDeadLetterHandler creates a new DeadLetterHandler with the given service.
func NewDeadLetterHandler(svc *service.DeadLetterService, logger *slog.Logger) *DeadLetterHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &DeadLetterHandler{service: svc, logger: logger}
}

// List handles GET /v1/dead-letters.
// Query params: schedule_id, since (RFC 3339), until (RFC 3339), limit, offset.
// Returns paginated dead-letter list with total count.
func (h *DeadLetterHandler) List(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())

	// Parse filters from query parameters.
	var filters repository.DeadLetterFilters

	if v := r.URL.Query().Get("schedule_id"); v != "" {
		filters.ScheduleID = &v
	}
	if v := r.URL.Query().Get("since"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.Since = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'since' parameter: expected RFC 3339 format"))
			return
		}
	}
	if v := r.URL.Query().Get("until"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.Until = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'until' parameter: expected RFC 3339 format"))
			return
		}
	}

	// Parse pagination.
	if v := r.URL.Query().Get("limit"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			filters.Limit = parsed
		}
	}
	if v := r.URL.Query().Get("offset"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed >= 0 {
			filters.Offset = parsed
		}
	}

	entries, total, err := h.service.List(r.Context(), tenantID.String(), filters)
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteList(w, http.StatusOK, entries, int64(total), filters.Offset, filters.Limit)
}

// GetByID handles GET /v1/dead-letters/{id}.
// Returns full dead-letter detail including metadata (all run attempts).
func (h *DeadLetterHandler) GetByID(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	deadLetterID := chi.URLParam(r, "id")

	if deadLetterID == "" {
		response.WriteProblem(w, response.BadRequest("missing dead-letter ID"))
		return
	}

	dl, err := h.service.GetByID(r.Context(), deadLetterID, tenantID.String())
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteJSON(w, http.StatusOK, dl)
}

// Replay handles POST /v1/dead-letters/{id}/replay.
// Replays a single dead-letter entry, creating a new job with a fresh idempotency key.
// Returns the newly created job.
func (h *DeadLetterHandler) Replay(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	deadLetterID := chi.URLParam(r, "id")

	if deadLetterID == "" {
		response.WriteProblem(w, response.BadRequest("missing dead-letter ID"))
		return
	}

	job, err := h.service.Replay(r.Context(), deadLetterID, tenantID.String())
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteJSON(w, http.StatusCreated, job)
}

// bulkReplayRequest is the JSON body for the bulk replay endpoint.
type bulkReplayRequest struct {
	ScheduleID *string `json:"schedule_id"`
	Since      *string `json:"since"` // RFC 3339
	Until      *string `json:"until"` // RFC 3339
	Limit      int     `json:"limit"`
}

// bulkReplayResponse is the JSON response for the bulk replay endpoint.
type bulkReplayResponse struct {
	Replayed int `json:"replayed"`
}

// BulkReplay handles POST /v1/dead-letters/replay.
// Body: filters JSON. Returns count of replayed entries.
func (h *DeadLetterHandler) BulkReplay(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())

	var req bulkReplayRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		response.WriteProblem(w, response.BadRequest("invalid JSON body"))
		return
	}

	var filters service.BulkReplayFilters
	filters.ScheduleID = req.ScheduleID
	filters.Limit = req.Limit

	if req.Since != nil {
		if t, err := time.Parse(time.RFC3339, *req.Since); err == nil {
			filters.Since = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'since' parameter: expected RFC 3339 format"))
			return
		}
	}
	if req.Until != nil {
		if t, err := time.Parse(time.RFC3339, *req.Until); err == nil {
			filters.Until = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'until' parameter: expected RFC 3339 format"))
			return
		}
	}

	count, err := h.service.BulkReplay(r.Context(), tenantID.String(), filters)
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteJSON(w, http.StatusOK, bulkReplayResponse{Replayed: count})
}
