// Package handler implements HTTP handlers for the schedule management API.
// Handlers follow the thin handler pattern: decode request, call service, encode response.
// Business logic stays in the service layer; handlers only handle HTTP concerns.
package handler

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/api/request"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/service"
)

// ScheduleHandler handles HTTP requests for schedule CRUD and state transitions.
type ScheduleHandler struct {
	service *service.ScheduleService
}

// NewScheduleHandler creates a new ScheduleHandler with the given service.
func NewScheduleHandler(svc *service.ScheduleService) *ScheduleHandler {
	return &ScheduleHandler{service: svc}
}

// CreateCron handles POST /v1/schedules/cron.
func (h *ScheduleHandler) CreateCron(w http.ResponseWriter, r *http.Request) {
	var req request.CreateCronRequest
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
	idempotencyKey := r.Header.Get("Idempotency-Key")
	quotaConfig := getQuotaConfig(tenant)

	// Convert HTTP request to service request.
	svcReq := service.CreateCronRequest{
		CronExpr:      req.CronExpr,
		Timezone:      req.Timezone,
		HandlerRef:    req.HandlerRef,
		MisfirePolicy: req.MisfirePolicy,
		Payload:       req.Payload,
		Labels:        req.Labels,
		DependsOn:     req.DependsOn,
		EndAt:         req.EndAt,
	}
	if req.TimeoutMs != nil {
		svcReq.TimeoutMs = *req.TimeoutMs
	}
	if req.Backoff != nil {
		retryConfig, _ := json.Marshal(req.Backoff)
		svcReq.RetryConfig = retryConfig
	}
	if req.MaxRetries != nil {
		meta := map[string]interface{}{"max_retries": *req.MaxRetries}
		svcReq.Metadata, _ = json.Marshal(meta)
	}

	result, err := h.service.CreateCronSchedule(r.Context(), tenantID, svcReq, idempotencyKey, quotaConfig, "api", r.RemoteAddr, requestID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusCreated, result)
}

// CreateInterval handles POST /v1/schedules/interval.
func (h *ScheduleHandler) CreateInterval(w http.ResponseWriter, r *http.Request) {
	var req request.CreateIntervalRequest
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
	idempotencyKey := r.Header.Get("Idempotency-Key")
	quotaConfig := getQuotaConfig(tenant)

	svcReq := service.CreateIntervalRequest{
		IntervalMs:    req.IntervalMs,
		StartAt:       req.StartAt,
		Timezone:      req.Timezone,
		HandlerRef:    req.HandlerRef,
		MisfirePolicy: req.MisfirePolicy,
		Payload:       req.Payload,
		Labels:        req.Labels,
		DependsOn:     req.DependsOn,
		EndAt:         req.EndAt,
	}
	if req.TimeoutMs != nil {
		svcReq.TimeoutMs = *req.TimeoutMs
	}
	if req.Backoff != nil {
		retryConfig, _ := json.Marshal(req.Backoff)
		svcReq.RetryConfig = retryConfig
	}
	if req.MaxRetries != nil {
		meta := map[string]interface{}{"max_retries": *req.MaxRetries}
		svcReq.Metadata, _ = json.Marshal(meta)
	}

	result, err := h.service.CreateIntervalSchedule(r.Context(), tenantID, svcReq, idempotencyKey, quotaConfig, "api", r.RemoteAddr, requestID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusCreated, result)
}

// CreateOneTime handles POST /v1/schedules/one-time.
func (h *ScheduleHandler) CreateOneTime(w http.ResponseWriter, r *http.Request) {
	var req request.CreateOneTimeRequest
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
	idempotencyKey := r.Header.Get("Idempotency-Key")
	quotaConfig := getQuotaConfig(tenant)

	svcReq := service.CreateOneTimeRequest{
		StartAt:       req.StartAt,
		Timezone:      req.Timezone,
		HandlerRef:    req.HandlerRef,
		MisfirePolicy: req.MisfirePolicy,
		Payload:       req.Payload,
		Labels:        req.Labels,
		DependsOn:     req.DependsOn,
	}
	if req.TimeoutMs != nil {
		svcReq.TimeoutMs = *req.TimeoutMs
	}
	if req.Backoff != nil {
		retryConfig, _ := json.Marshal(req.Backoff)
		svcReq.RetryConfig = retryConfig
	}
	if req.MaxRetries != nil {
		meta := map[string]interface{}{"max_retries": *req.MaxRetries}
		svcReq.Metadata, _ = json.Marshal(meta)
	}

	result, err := h.service.CreateOneTimeSchedule(r.Context(), tenantID, svcReq, idempotencyKey, quotaConfig, "api", r.RemoteAddr, requestID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusCreated, result)
}

// Get handles GET /v1/schedules/{id}.
func (h *ScheduleHandler) Get(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())

	scheduleID, err := parseScheduleID(r)
	if err != nil {
		response.WriteProblem(w, response.BadRequest("invalid schedule ID format"))
		return
	}

	result, err := h.service.GetSchedule(r.Context(), tenantID, scheduleID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusOK, result)
}

// List handles GET /v1/schedules.
func (h *ScheduleHandler) List(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	offset, limit := response.ParsePagination(r)

	result, err := h.service.ListSchedules(r.Context(), tenantID, offset, limit)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteList(w, http.StatusOK, result.Definitions, result.Total, offset, limit)
}

// Update handles PATCH /v1/schedules/{id}.
func (h *ScheduleHandler) Update(w http.ResponseWriter, r *http.Request) {
	var req request.UpdateScheduleRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		response.WriteProblem(w, response.BadRequest("invalid JSON body"))
		return
	}
	if errs := request.Validate(req); errs != nil {
		response.WriteProblem(w, response.ValidationErrors(errs))
		return
	}

	tenantID := middleware.TenantIDFromContext(r.Context())
	requestID := middleware.RequestIDFromContext(r.Context())

	scheduleID, err := parseScheduleID(r)
	if err != nil {
		response.WriteProblem(w, response.BadRequest("invalid schedule ID format"))
		return
	}

	// Convert to service-layer update request.
	svcReq := service.UpdateScheduleRequest{
		CronExpr:      nil,
		Timezone:      req.Timezone,
		HandlerRef:    nil,
		MisfirePolicy: req.MisfirePolicy,
		Payload:       req.Payload,
		Labels:        req.Labels,
		EndAt:         req.EndAt,
		TimeoutMs:     req.TimeoutMs,
		Version:       req.Version,
	}
	if req.DependsOn != nil {
		deps := *req.DependsOn
		svcReq.DependsOn = deps
	}
	if req.Backoff != nil {
		retryConfig, _ := json.Marshal(req.Backoff)
		svcReq.RetryConfig = retryConfig
	}

	result, err := h.service.UpdateSchedule(r.Context(), tenantID, scheduleID, svcReq, "api", r.RemoteAddr, requestID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusOK, result)
}

// Delete handles DELETE /v1/schedules/{id}.
func (h *ScheduleHandler) Delete(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	requestID := middleware.RequestIDFromContext(r.Context())

	scheduleID, err := parseScheduleID(r)
	if err != nil {
		response.WriteProblem(w, response.BadRequest("invalid schedule ID format"))
		return
	}

	if err := h.service.DeleteSchedule(r.Context(), tenantID, scheduleID, "api", r.RemoteAddr, requestID); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Pause handles POST /v1/schedules/{id}/pause.
func (h *ScheduleHandler) Pause(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	requestID := middleware.RequestIDFromContext(r.Context())

	scheduleID, err := parseScheduleID(r)
	if err != nil {
		response.WriteProblem(w, response.BadRequest("invalid schedule ID format"))
		return
	}

	if err := h.service.PauseSchedule(r.Context(), tenantID, scheduleID, "api", r.RemoteAddr, requestID); err != nil {
		writeServiceError(w, err)
		return
	}

	// Return updated state.
	result, err := h.service.GetSchedule(r.Context(), tenantID, scheduleID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusOK, result)
}

// Resume handles POST /v1/schedules/{id}/resume.
func (h *ScheduleHandler) Resume(w http.ResponseWriter, r *http.Request) {
	tenantID := middleware.TenantIDFromContext(r.Context())
	requestID := middleware.RequestIDFromContext(r.Context())

	scheduleID, err := parseScheduleID(r)
	if err != nil {
		response.WriteProblem(w, response.BadRequest("invalid schedule ID format"))
		return
	}

	if err := h.service.ResumeSchedule(r.Context(), tenantID, scheduleID, "api", r.RemoteAddr, requestID); err != nil {
		writeServiceError(w, err)
		return
	}

	// Return updated state.
	result, err := h.service.GetSchedule(r.Context(), tenantID, scheduleID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	response.WriteJSON(w, http.StatusOK, result)
}

// parseScheduleID extracts and parses the {id} URL parameter as a ULID.
func parseScheduleID(r *http.Request) (ulid.ULID, error) {
	raw := chi.URLParam(r, "id")
	return ulid.Parse(raw)
}

// getQuotaConfig extracts quota configuration from the tenant context.
func getQuotaConfig(tenant *domain.Tenant) domain.TenantQuotaConfig {
	if tenant == nil {
		return domain.DefaultQuotaConfig()
	}
	return domain.ParseQuotaConfig(tenant.Config)
}

// writeServiceError maps service-layer errors to HTTP problem detail responses.
// Uses errors.As() for typed error matching, falling back to 500 for unknown errors.
func writeServiceError(w http.ResponseWriter, err error) {
	var validationErr *service.ValidationError
	if errors.As(err, &validationErr) {
		p := response.BadRequest(validationErr.Message)
		p.Errors = []response.FieldError{
			{Field: validationErr.Field, Message: validationErr.Message},
		}
		response.WriteProblem(w, p)
		return
	}

	var quotaErr *service.QuotaExceededError
	if errors.As(err, &quotaErr) {
		w.Header().Set("Retry-After", "60")
		response.WriteProblem(w, response.TooManyRequests(quotaErr.Error()))
		return
	}

	var cycleErr *service.CycleError
	if errors.As(err, &cycleErr) {
		response.WriteProblem(w, response.Conflict(cycleErr.Error()))
		return
	}

	var notFoundErr *service.NotFoundError
	if errors.As(err, &notFoundErr) {
		// Per CONTEXT.md: cross-tenant access returns 404 (no information leak).
		response.WriteProblem(w, response.NotFound("schedule not found"))
		return
	}

	var conflictErr *service.ConflictError
	if errors.As(err, &conflictErr) {
		response.WriteProblem(w, response.Conflict("version conflict, re-fetch and retry"))
		return
	}

	var invalidTransition *domain.ErrInvalidTransition
	if errors.As(err, &invalidTransition) {
		response.WriteProblem(w, response.Conflict("invalid state transition"))
		return
	}

	if errors.Is(err, repository.ErrNotFound) {
		response.WriteProblem(w, response.NotFound("schedule not found"))
		return
	}

	if errors.Is(err, repository.ErrConflict) {
		response.WriteProblem(w, response.Conflict("version conflict"))
		return
	}

	// Unknown error -- log and return 500.
	slog.Error("unhandled service error", "error", err)
	response.WriteProblem(w, response.InternalError("internal server error"))
}
