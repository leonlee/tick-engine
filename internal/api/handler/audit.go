package handler

import (
	"net/http"
	"time"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/service"
)

// AuditHandler handles HTTP requests for audit log queries.
type AuditHandler struct {
	service *service.AuditService
}

// NewAuditHandler creates a new AuditHandler with the given service.
func NewAuditHandler(svc *service.AuditService) *AuditHandler {
	return &AuditHandler{service: svc}
}

// List handles GET /v1/audit.
// Supports query filters: schedule_id, action, from (RFC 3339), to (RFC 3339).
func (h *AuditHandler) List(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	offset, limit := response.ParsePagination(r)

	// Parse optional query filters.
	var filters repository.AuditFilters

	if v := r.URL.Query().Get("schedule_id"); v != "" {
		filters.ScheduleID = &v
	}
	if v := r.URL.Query().Get("action"); v != "" {
		filters.Action = &v
	}
	if v := r.URL.Query().Get("from"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.From = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'from' parameter: expected RFC 3339 format"))
			return
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			filters.To = &t
		} else {
			response.WriteProblem(w, response.BadRequest("invalid 'to' parameter: expected RFC 3339 format"))
			return
		}
	}

	entries, total, err := h.service.ListAuditEntries(r.Context(), tenantID, filters, offset, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteList(w, http.StatusOK, entries, total, offset, limit)
}
