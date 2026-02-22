package handler

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/request"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/service"
)

// BatchHandler handles HTTP requests for batch schedule operations.
type BatchHandler struct {
	service *service.ScheduleService
}

// NewBatchHandler creates a new BatchHandler with the given service.
func NewBatchHandler(svc *service.ScheduleService) *BatchHandler {
	return &BatchHandler{service: svc}
}

// BatchCreateItem represents a single item in a batch create request.
// The "type" discriminator determines which fields are relevant.
type BatchCreateItem struct {
	Type          string            `json:"type"`
	CronExpr      string            `json:"cron_expr,omitempty"`
	IntervalMs    int64             `json:"interval_ms,omitempty"`
	StartAt       *string           `json:"start_at,omitempty"`
	Timezone      string            `json:"timezone"`
	HandlerRef    string            `json:"handler_ref"`
	MisfirePolicy string            `json:"misfire_policy"`
	Payload       json.RawMessage   `json:"payload,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	DependsOn     []string          `json:"depends_on,omitempty"`
}

// Handle handles POST /v1/schedules/batch.
// Supports "create" and "delete" operations, all-or-nothing transactional.
func (h *BatchHandler) Handle(w http.ResponseWriter, r *http.Request) {
	var req request.BatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		response.WriteProblem(w, response.BadRequest("invalid JSON body"))
		return
	}
	if errs := request.Validate(req); errs != nil {
		response.WriteProblem(w, response.ValidationErrors(errs))
		return
	}

	tenantID := middleware.TenantIDFromContext(r.Context())
	tenant := middleware.TenantFromContext(r.Context())
	requestID := middleware.RequestIDFromContext(r.Context())
	quotaConfig := getQuotaConfig(tenant)

	switch req.Operation {
	case "create":
		h.handleBatchCreate(w, r, req, tenantID, quotaConfig, requestID)
	case "delete":
		h.handleBatchDelete(w, r, req, tenantID, requestID)
	default:
		response.WriteProblem(w, response.BadRequest("unsupported batch operation"))
	}
}

// handleBatchCreate processes a batch create operation.
// Validates ALL items upfront, then creates all in a single transaction.
func (h *BatchHandler) handleBatchCreate(w http.ResponseWriter, r *http.Request, req request.BatchRequest, tenantID ulid.ULID, quotaConfig domain.TenantQuotaConfig, requestID string) {
	// Parse items array.
	var items []BatchCreateItem
	if err := json.Unmarshal(req.Items, &items); err != nil {
		response.WriteProblem(w, response.BadRequest("invalid items array for batch create"))
		return
	}

	if len(items) == 0 {
		response.WriteProblem(w, response.BadRequest("items array must not be empty"))
		return
	}

	// Validate all items before starting any transaction (Pitfall 5: batch partial success).
	svcItems := make([]service.BatchCreateItem, 0, len(items))
	for i, item := range items {
		if item.Type == "" {
			response.WriteProblem(w, response.BadRequest(fmt.Sprintf("item %d: type is required", i)))
			return
		}
		if item.Type != "cron" && item.Type != "interval" && item.Type != "one_time" {
			response.WriteProblem(w, response.BadRequest(fmt.Sprintf("item %d: type must be one of: cron, interval, one_time", i)))
			return
		}
		if item.Timezone == "" || item.HandlerRef == "" || item.MisfirePolicy == "" {
			response.WriteProblem(w, response.BadRequest(
				fmt.Sprintf("item %d: timezone, handler_ref, and misfire_policy are required", i),
			))
			return
		}

		svcItem := service.BatchCreateItem{
			Type:          item.Type,
			CronExpr:      item.CronExpr,
			IntervalMs:    item.IntervalMs,
			Timezone:      item.Timezone,
			HandlerRef:    item.HandlerRef,
			MisfirePolicy: item.MisfirePolicy,
			Payload:       item.Payload,
			Labels:        item.Labels,
			DependsOn:     item.DependsOn,
		}
		if item.StartAt != nil {
			svcItem.StartAtRaw = *item.StartAt
		}
		svcItems = append(svcItems, svcItem)
	}

	results, err := h.service.BatchCreate(r.Context(), tenantID, svcItems, quotaConfig, "api", r.RemoteAddr, requestID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusCreated, results)
}

// handleBatchDelete processes a batch delete operation.
// Validates ALL IDs upfront, then deletes all in a single transaction.
func (h *BatchHandler) handleBatchDelete(w http.ResponseWriter, r *http.Request, req request.BatchRequest, tenantID ulid.ULID, requestID string) {
	var items []request.BatchDeleteItem
	if err := json.Unmarshal(req.Items, &items); err != nil {
		response.WriteProblem(w, response.BadRequest("invalid items array for batch delete"))
		return
	}

	if len(items) == 0 {
		response.WriteProblem(w, response.BadRequest("items array must not be empty"))
		return
	}

	// Validate all items.
	for _, item := range items {
		if errs := request.Validate(item); errs != nil {
			response.WriteProblem(w, response.ValidationErrors(errs))
			return
		}
	}

	// Extract IDs.
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.ID
	}

	if err := h.service.BatchDelete(r.Context(), tenantID, ids, "api", r.RemoteAddr, requestID); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
