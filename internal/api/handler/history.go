package handler

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/service"
)

// validJobStates contains all valid job states for status filter validation.
var validJobStates = map[string]bool{
	string(domain.JobStateQueued):       true,
	string(domain.JobStateRunning):      true,
	string(domain.JobStatePaused):       true,
	string(domain.JobStateCancelled):    true,
	string(domain.JobStateTimedOut):     true,
	string(domain.JobStateSucceeded):    true,
	string(domain.JobStateFailed):       true,
	string(domain.JobStateDeadLettered): true,
	string(domain.JobStateSkipped):      true,
	string(domain.JobStatePendingDeps):  true,
	string(domain.JobStateDepFailed):    true,
}

// validJobStatesList is the sorted list of valid states for error messages.
var validJobStatesList = "queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered, skipped, pending_deps, dep_failed"

// HistoryHandler handles HTTP requests for job history queries.
type HistoryHandler struct {
	service *service.HistoryService
	logger  *slog.Logger
}

// NewHistoryHandler creates a new HistoryHandler with the given service.
func NewHistoryHandler(svc *service.HistoryService, logger *slog.Logger) *HistoryHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &HistoryHandler{service: svc, logger: logger}
}

// ListJobs handles GET /v1/history/jobs.
// Query params: schedule_id, status, since (RFC 3339), until (RFC 3339), cursor, limit.
// Returns cursor-paginated job list.
func (h *HistoryHandler) ListJobs(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())

	var filters repository.JobHistoryFilters

	// Parse optional schedule_id filter.
	if v := r.URL.Query().Get("schedule_id"); v != "" {
		filters.ScheduleID = &v
	}

	// Parse optional status filter with validation.
	if v := r.URL.Query().Get("status"); v != "" {
		if !validJobStates[v] {
			response.WriteProblem(w, response.BadRequest("invalid 'status' parameter: must be one of "+validJobStatesList))
			return
		}
		filters.Status = &v
	}

	// Parse optional since filter (RFC 3339).
	if v := r.URL.Query().Get("since"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.Since = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'since' parameter: expected RFC 3339 format"))
			return
		}
	}

	// Parse optional until filter (RFC 3339).
	if v := r.URL.Query().Get("until"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.Until = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'until' parameter: expected RFC 3339 format"))
			return
		}
	}

	// Parse optional cursor for pagination.
	if v := r.URL.Query().Get("cursor"); v != "" {
		cursor, err := repository.DecodeCursor(v)
		if err != nil {
			response.WriteProblem(w, response.BadRequest("invalid 'cursor' parameter: malformed pagination cursor"))
			return
		}
		filters.Cursor = cursor
	}

	// Parse optional limit (default 20, clamped by repository).
	filters.Limit = 20
	if v := r.URL.Query().Get("limit"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			filters.Limit = parsed
		}
	}

	result, err := h.service.ListJobHistory(r.Context(), tenantID.String(), filters)
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteCursorList(w, http.StatusOK, result.Jobs, result.NextCursor, result.HasMore, filters.Limit)
}

// GetJobDetail handles GET /v1/history/jobs/{jobId}.
// Requires schedule_id query parameter for partition routing.
// Returns job with full run history.
func (h *HistoryHandler) GetJobDetail(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())

	jobID := chi.URLParam(r, "jobId")
	if jobID == "" {
		response.WriteProblem(w, response.BadRequest("missing job ID"))
		return
	}

	scheduleID := r.URL.Query().Get("schedule_id")
	if scheduleID == "" {
		response.WriteProblem(w, response.BadRequest("missing required 'schedule_id' query parameter"))
		return
	}

	result, err := h.service.GetJobDetail(r.Context(), tenantID.String(), jobID, scheduleID)
	if err != nil {
		writeServiceError(w, err)
		return
	}

	response.WriteJSON(w, http.StatusOK, result)
}
