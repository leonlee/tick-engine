package handler

import (
	"net/http"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/service"
)

// QuotaHandler handles HTTP requests for quota introspection.
type QuotaHandler struct {
	service *service.QuotaService
}

// NewQuotaHandler creates a new QuotaHandler with the given service.
func NewQuotaHandler(svc *service.QuotaService) *QuotaHandler {
	return &QuotaHandler{service: svc}
}

// Get handles GET /v1/quotas.
// Returns the tenant's quota limits and current usage.
func (h *QuotaHandler) Get(w http.ResponseWriter, r *http.Request) {
	tenant := middleware.TenantFromContext(r.Context())
	tenantID := middleware.TenantIDFromContext(r.Context())
	quotaConfig := getQuotaConfig(tenant)

	info, err := h.service.GetQuotaInfoReadOnly(r.Context(), tenantID, quotaConfig)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusOK, info)
}
