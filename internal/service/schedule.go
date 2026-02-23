package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
	"github.com/robfig/cron/v3"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
)

// ScheduleService orchestrates schedule CRUD operations with quota enforcement,
// DAG validation, audit logging, and idempotency support.
type ScheduleService struct {
	pool               *pgxpool.Pool
	scheduleRepo       repository.ScheduleRepository
	auditRepo          repository.AuditRepository
	quotaService       *QuotaService
	idempotencyRepo    repository.IdempotencyRepository
	appPartitionCount  int
	cronParser         cron.Parser
}

// NewScheduleService creates a new ScheduleService with all required dependencies.
// appPartitionCount is the number of application-level partitions (e.g., 256) used
// for hash-based partition assignment at schedule creation time.
func NewScheduleService(
	pool *pgxpool.Pool,
	scheduleRepo repository.ScheduleRepository,
	auditRepo repository.AuditRepository,
	quotaService *QuotaService,
	idempotencyRepo repository.IdempotencyRepository,
	appPartitionCount int,
) *ScheduleService {
	return &ScheduleService{
		pool:              pool,
		scheduleRepo:      scheduleRepo,
		auditRepo:         auditRepo,
		quotaService:      quotaService,
		idempotencyRepo:   idempotencyRepo,
		appPartitionCount: appPartitionCount,
		// 5-field cron (minute hour dom month dow) plus descriptors (@daily, @weekly, etc.)
		cronParser: cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor),
	}
}

// ScheduleResponse is the service-level response for schedule operations.
type ScheduleResponse struct {
	Definition    *domain.ScheduleDefinition `json:"definition"`
	State         *domain.ScheduleState      `json:"state"`
	NextFireTimes []time.Time                `json:"next_fire_times,omitempty"`
}

// ScheduleListResponse is the service-level response for listing schedules.
type ScheduleListResponse struct {
	Definitions []*domain.ScheduleDefinition `json:"definitions"`
	Total       int64                        `json:"total"`
}

// CreateCronRequest holds parameters for creating a cron schedule.
type CreateCronRequest struct {
	CronExpr        string            `json:"cron_expr"`
	Timezone        string            `json:"timezone"`
	HandlerRef      string            `json:"handler_ref"`
	MisfirePolicy   string            `json:"misfire_policy"`
	Payload         json.RawMessage   `json:"payload"`
	Labels          map[string]string `json:"labels"`
	DependsOn       []string          `json:"depends_on"`
	EndAt           *time.Time        `json:"end_at"`
	TimeoutMs       int64             `json:"timeout_ms"`
	RetryConfig     json.RawMessage   `json:"retry_config"`
	Metadata        json.RawMessage   `json:"metadata"`
	GraceWindowMs   *int64            `json:"grace_window_ms"`
	MaxCatchup      *int              `json:"max_catchup"`
	IdempotencyTpl  *string           `json:"idempotency_key_tpl"`
}

// CreateIntervalRequest holds parameters for creating an interval schedule.
type CreateIntervalRequest struct {
	IntervalMs      int64             `json:"interval_ms"`
	StartAt         time.Time         `json:"start_at"`
	Timezone        string            `json:"timezone"`
	HandlerRef      string            `json:"handler_ref"`
	MisfirePolicy   string            `json:"misfire_policy"`
	Payload         json.RawMessage   `json:"payload"`
	Labels          map[string]string `json:"labels"`
	DependsOn       []string          `json:"depends_on"`
	EndAt           *time.Time        `json:"end_at"`
	TimeoutMs       int64             `json:"timeout_ms"`
	RetryConfig     json.RawMessage   `json:"retry_config"`
	Metadata        json.RawMessage   `json:"metadata"`
	GraceWindowMs   *int64            `json:"grace_window_ms"`
	MaxCatchup      *int              `json:"max_catchup"`
	IdempotencyTpl  *string           `json:"idempotency_key_tpl"`
}

// CreateOneTimeRequest holds parameters for creating a one-time schedule.
type CreateOneTimeRequest struct {
	StartAt         time.Time         `json:"start_at"`
	Timezone        string            `json:"timezone"`
	HandlerRef      string            `json:"handler_ref"`
	MisfirePolicy   string            `json:"misfire_policy"`
	Payload         json.RawMessage   `json:"payload"`
	Labels          map[string]string `json:"labels"`
	DependsOn       []string          `json:"depends_on"`
	TimeoutMs       int64             `json:"timeout_ms"`
	RetryConfig     json.RawMessage   `json:"retry_config"`
	Metadata        json.RawMessage   `json:"metadata"`
	GraceWindowMs   *int64            `json:"grace_window_ms"`
	IdempotencyTpl  *string           `json:"idempotency_key_tpl"`
}

// UpdateScheduleRequest holds parameters for updating a schedule.
type UpdateScheduleRequest struct {
	CronExpr        *string           `json:"cron_expr,omitempty"`
	IntervalMs      *int64            `json:"interval_ms,omitempty"`
	Timezone        *string           `json:"timezone,omitempty"`
	HandlerRef      *string           `json:"handler_ref,omitempty"`
	MisfirePolicy   *string           `json:"misfire_policy,omitempty"`
	Payload         json.RawMessage   `json:"payload,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	DependsOn       []string          `json:"depends_on,omitempty"`
	EndAt           *time.Time        `json:"end_at,omitempty"`
	TimeoutMs       *int64            `json:"timeout_ms,omitempty"`
	RetryConfig     json.RawMessage   `json:"retry_config,omitempty"`
	Metadata        json.RawMessage   `json:"metadata,omitempty"`
	GraceWindowMs   *int64            `json:"grace_window_ms,omitempty"`
	MaxCatchup      *int              `json:"max_catchup,omitempty"`
	IdempotencyTpl  *string           `json:"idempotency_key_tpl,omitempty"`
	Version         int64             `json:"version"` // Required for optimistic locking
}

// idempotencyTTL is the default time-to-live for idempotency keys.
const idempotencyTTL = 24 * time.Hour

// CreateCronSchedule creates a new cron-type schedule with quota, DAG, audit, and idempotency checks.
func (s *ScheduleService) CreateCronSchedule(ctx context.Context, tenantID ulid.ULID, req CreateCronRequest, idempotencyKey string, quotaConfig domain.TenantQuotaConfig, actor, sourceIP, requestID string) (*ScheduleResponse, error) {
	// 1. Idempotency check.
	if idempotencyKey != "" {
		acquired, stored, err := s.idempotencyRepo.TryAcquire(ctx, idempotencyKey, tenantID, idempotencyTTL)
		if err != nil {
			return nil, fmt.Errorf("idempotency check: %w", err)
		}
		if !acquired {
			// Key already exists -- return the stored response.
			var resp ScheduleResponse
			if err := json.Unmarshal(stored.Body, &resp); err != nil {
				return nil, fmt.Errorf("unmarshal idempotency response: %w", err)
			}
			return &resp, nil
		}
	}

	// 2. Parse cron expression.
	sched, err := s.cronParser.Parse(req.CronExpr)
	if err != nil {
		return nil, &ValidationError{Field: "cron_expr", Message: err.Error()}
	}

	// 3. Validate timezone.
	loc, err := time.LoadLocation(req.Timezone)
	if err != nil {
		return nil, &ValidationError{Field: "timezone", Message: "invalid IANA timezone"}
	}

	// 4. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 5. Check quota.
	if err := s.quotaService.CheckScheduleQuota(ctx, tx, tenantID, quotaConfig); err != nil {
		return nil, err
	}

	// 6. Generate schedule ID.
	scheduleID := domain.NewID()

	// 6a. Assign partition.
	partID, err := partition.AssignPartition(tenantID.String(), scheduleID.String(), s.appPartitionCount)
	if err != nil {
		return nil, fmt.Errorf("assign partition: %w", err)
	}

	// 7. Validate DAG if depends_on is set.
	if len(req.DependsOn) > 0 {
		graph, err := s.scheduleRepo.GetDependsOnGraph(ctx, tenantID)
		if err != nil {
			return nil, fmt.Errorf("load dependency graph: %w", err)
		}
		if err := DetectCycle(graph, scheduleID.String(), req.DependsOn); err != nil {
			return nil, err
		}
	}

	// 8. Parse depends_on ULIDs.
	dependsOn, err := parseULIDs(req.DependsOn)
	if err != nil {
		return nil, &ValidationError{Field: "depends_on", Message: err.Error()}
	}

	// 9. Compute next N fire times for the response.
	nextFireTimes := computeNextCronFireTimes(sched, loc, 5)

	// 10. Build domain objects.
	now := time.Now().UTC()
	cronExpr := req.CronExpr
	def := &domain.ScheduleDefinition{
		ID:                scheduleID,
		TenantID:          tenantID,
		Version:           1,
		Type:              "cron",
		PartitionID:       partID,
		CronExpr:          &cronExpr,
		Timezone:          req.Timezone,
		EndAt:             req.EndAt,
		MisfirePolicy:     req.MisfirePolicy,
		GraceWindowMs:     req.GraceWindowMs,
		MaxCatchup:        req.MaxCatchup,
		PayloadTemplate:   req.Payload,
		HandlerRef:        req.HandlerRef,
		IdempotencyKeyTpl: req.IdempotencyTpl,
		TimeoutMs:         req.TimeoutMs,
		RetryConfig:       req.RetryConfig,
		Metadata:          req.Metadata,
		DependsOn:         dependsOn,
		Labels:            req.Labels,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	var nextFire *time.Time
	if len(nextFireTimes) > 0 {
		nextFire = &nextFireTimes[0]
	}

	state := &domain.ScheduleState{
		ScheduleID:   scheduleID,
		TenantID:     tenantID,
		PartitionID:  partID,
		State:        domain.ScheduleStateActive,
		NextFireTime: nextFire,
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	// 11. Build audit log entry.
	newValueJSON, _ := json.Marshal(def)
	newState := string(domain.ScheduleStateActive)
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     "created",
		NewState:   &newState,
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		NewValue:   newValueJSON,
		CreatedAt:  now,
	}

	// 12. Create in transaction.
	if err := s.scheduleRepo.CreateInTx(ctx, tx, def, state, audit); err != nil {
		return nil, fmt.Errorf("create schedule: %w", err)
	}

	// 13. Store idempotency response if key was provided.
	resp := &ScheduleResponse{
		Definition:    def,
		State:         state,
		NextFireTimes: nextFireTimes,
	}

	if idempotencyKey != "" {
		respJSON, err := json.Marshal(resp)
		if err != nil {
			return nil, fmt.Errorf("marshal idempotency response: %w", err)
		}
		if err := s.idempotencyRepo.Store(ctx, idempotencyKey, respJSON, 201); err != nil {
			return nil, fmt.Errorf("store idempotency response: %w", err)
		}
	}

	// 14. Commit.
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return resp, nil
}

// CreateIntervalSchedule creates a new interval-type schedule.
func (s *ScheduleService) CreateIntervalSchedule(ctx context.Context, tenantID ulid.ULID, req CreateIntervalRequest, idempotencyKey string, quotaConfig domain.TenantQuotaConfig, actor, sourceIP, requestID string) (*ScheduleResponse, error) {
	// 1. Idempotency check.
	if idempotencyKey != "" {
		acquired, stored, err := s.idempotencyRepo.TryAcquire(ctx, idempotencyKey, tenantID, idempotencyTTL)
		if err != nil {
			return nil, fmt.Errorf("idempotency check: %w", err)
		}
		if !acquired {
			var resp ScheduleResponse
			if err := json.Unmarshal(stored.Body, &resp); err != nil {
				return nil, fmt.Errorf("unmarshal idempotency response: %w", err)
			}
			return &resp, nil
		}
	}

	// 2. Validate interval.
	if req.IntervalMs < 1000 {
		return nil, &ValidationError{Field: "interval_ms", Message: "must be at least 1000 (1 second)"}
	}

	// 3. Validate timezone.
	_, err := time.LoadLocation(req.Timezone)
	if err != nil {
		return nil, &ValidationError{Field: "timezone", Message: "invalid IANA timezone"}
	}

	// 4. Validate start_at is required (per CONTEXT.md: interval schedules require explicit start_at).
	if req.StartAt.IsZero() {
		return nil, &ValidationError{Field: "start_at", Message: "required for interval schedules"}
	}

	// 5. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 6. Check quota.
	if err := s.quotaService.CheckScheduleQuota(ctx, tx, tenantID, quotaConfig); err != nil {
		return nil, err
	}

	// 7. Generate schedule ID.
	scheduleID := domain.NewID()

	// 7a. Assign partition.
	partID, err := partition.AssignPartition(tenantID.String(), scheduleID.String(), s.appPartitionCount)
	if err != nil {
		return nil, fmt.Errorf("assign partition: %w", err)
	}

	// 8. Validate DAG if depends_on is set.
	if len(req.DependsOn) > 0 {
		graph, err := s.scheduleRepo.GetDependsOnGraph(ctx, tenantID)
		if err != nil {
			return nil, fmt.Errorf("load dependency graph: %w", err)
		}
		if err := DetectCycle(graph, scheduleID.String(), req.DependsOn); err != nil {
			return nil, err
		}
	}

	dependsOn, err := parseULIDs(req.DependsOn)
	if err != nil {
		return nil, &ValidationError{Field: "depends_on", Message: err.Error()}
	}

	// 9. Compute next fire time.
	nextFire := req.StartAt.Add(time.Duration(req.IntervalMs) * time.Millisecond)
	nextFireTimes := []time.Time{nextFire}

	// 10. Build domain objects.
	now := time.Now().UTC()
	startAt := req.StartAt
	def := &domain.ScheduleDefinition{
		ID:                scheduleID,
		TenantID:          tenantID,
		Version:           1,
		Type:              "interval",
		PartitionID:       partID,
		IntervalMs:        &req.IntervalMs,
		Timezone:          req.Timezone,
		StartAt:           &startAt,
		EndAt:             req.EndAt,
		MisfirePolicy:     req.MisfirePolicy,
		GraceWindowMs:     req.GraceWindowMs,
		MaxCatchup:        req.MaxCatchup,
		PayloadTemplate:   req.Payload,
		HandlerRef:        req.HandlerRef,
		IdempotencyKeyTpl: req.IdempotencyTpl,
		TimeoutMs:         req.TimeoutMs,
		RetryConfig:       req.RetryConfig,
		Metadata:          req.Metadata,
		DependsOn:         dependsOn,
		Labels:            req.Labels,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	state := &domain.ScheduleState{
		ScheduleID:   scheduleID,
		TenantID:     tenantID,
		PartitionID:  partID,
		State:        domain.ScheduleStateActive,
		NextFireTime: &nextFire,
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	newValueJSON, _ := json.Marshal(def)
	newState := string(domain.ScheduleStateActive)
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     "created",
		NewState:   &newState,
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		NewValue:   newValueJSON,
		CreatedAt:  now,
	}

	if err := s.scheduleRepo.CreateInTx(ctx, tx, def, state, audit); err != nil {
		return nil, fmt.Errorf("create schedule: %w", err)
	}

	resp := &ScheduleResponse{
		Definition:    def,
		State:         state,
		NextFireTimes: nextFireTimes,
	}

	if idempotencyKey != "" {
		respJSON, err := json.Marshal(resp)
		if err != nil {
			return nil, fmt.Errorf("marshal idempotency response: %w", err)
		}
		if err := s.idempotencyRepo.Store(ctx, idempotencyKey, respJSON, 201); err != nil {
			return nil, fmt.Errorf("store idempotency response: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return resp, nil
}

// CreateOneTimeSchedule creates a new one-time schedule.
func (s *ScheduleService) CreateOneTimeSchedule(ctx context.Context, tenantID ulid.ULID, req CreateOneTimeRequest, idempotencyKey string, quotaConfig domain.TenantQuotaConfig, actor, sourceIP, requestID string) (*ScheduleResponse, error) {
	// 1. Idempotency check.
	if idempotencyKey != "" {
		acquired, stored, err := s.idempotencyRepo.TryAcquire(ctx, idempotencyKey, tenantID, idempotencyTTL)
		if err != nil {
			return nil, fmt.Errorf("idempotency check: %w", err)
		}
		if !acquired {
			var resp ScheduleResponse
			if err := json.Unmarshal(stored.Body, &resp); err != nil {
				return nil, fmt.Errorf("unmarshal idempotency response: %w", err)
			}
			return &resp, nil
		}
	}

	// 2. Validate timezone.
	_, err := time.LoadLocation(req.Timezone)
	if err != nil {
		return nil, &ValidationError{Field: "timezone", Message: "invalid IANA timezone"}
	}

	// 3. Validate start_at.
	if req.StartAt.IsZero() {
		return nil, &ValidationError{Field: "start_at", Message: "required for one-time schedules"}
	}

	// 4. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 5. Check quota.
	if err := s.quotaService.CheckScheduleQuota(ctx, tx, tenantID, quotaConfig); err != nil {
		return nil, err
	}

	// 6. Generate schedule ID.
	scheduleID := domain.NewID()

	// 6a. Assign partition.
	partID, err := partition.AssignPartition(tenantID.String(), scheduleID.String(), s.appPartitionCount)
	if err != nil {
		return nil, fmt.Errorf("assign partition: %w", err)
	}

	// 7. Validate DAG if depends_on is set.
	if len(req.DependsOn) > 0 {
		graph, err := s.scheduleRepo.GetDependsOnGraph(ctx, tenantID)
		if err != nil {
			return nil, fmt.Errorf("load dependency graph: %w", err)
		}
		if err := DetectCycle(graph, scheduleID.String(), req.DependsOn); err != nil {
			return nil, err
		}
	}

	dependsOn, err := parseULIDs(req.DependsOn)
	if err != nil {
		return nil, &ValidationError{Field: "depends_on", Message: err.Error()}
	}

	// 8. Build domain objects.
	now := time.Now().UTC()
	startAt := req.StartAt
	def := &domain.ScheduleDefinition{
		ID:                scheduleID,
		TenantID:          tenantID,
		Version:           1,
		Type:              "one_time",
		PartitionID:       partID,
		Timezone:          req.Timezone,
		StartAt:           &startAt,
		MisfirePolicy:     req.MisfirePolicy,
		GraceWindowMs:     req.GraceWindowMs,
		PayloadTemplate:   req.Payload,
		HandlerRef:        req.HandlerRef,
		IdempotencyKeyTpl: req.IdempotencyTpl,
		TimeoutMs:         req.TimeoutMs,
		RetryConfig:       req.RetryConfig,
		Metadata:          req.Metadata,
		DependsOn:         dependsOn,
		Labels:            req.Labels,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	state := &domain.ScheduleState{
		ScheduleID:   scheduleID,
		TenantID:     tenantID,
		PartitionID:  partID,
		State:        domain.ScheduleStateActive,
		NextFireTime: &startAt,
		Version:      1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	newValueJSON, _ := json.Marshal(def)
	newState := string(domain.ScheduleStateActive)
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     "created",
		NewState:   &newState,
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		NewValue:   newValueJSON,
		CreatedAt:  now,
	}

	if err := s.scheduleRepo.CreateInTx(ctx, tx, def, state, audit); err != nil {
		return nil, fmt.Errorf("create schedule: %w", err)
	}

	// Only the single fire time for one-time schedules.
	nextFireTimes := []time.Time{startAt}

	resp := &ScheduleResponse{
		Definition:    def,
		State:         state,
		NextFireTimes: nextFireTimes,
	}

	if idempotencyKey != "" {
		respJSON, err := json.Marshal(resp)
		if err != nil {
			return nil, fmt.Errorf("marshal idempotency response: %w", err)
		}
		if err := s.idempotencyRepo.Store(ctx, idempotencyKey, respJSON, 201); err != nil {
			return nil, fmt.Errorf("store idempotency response: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return resp, nil
}

// GetSchedule retrieves a schedule by ID for a tenant.
func (s *ScheduleService) GetSchedule(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*ScheduleResponse, error) {
	def, state, err := s.scheduleRepo.GetByID(ctx, tenantID, scheduleID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "schedule", ID: scheduleID.String()}
		}
		return nil, fmt.Errorf("get schedule: %w", err)
	}
	return &ScheduleResponse{
		Definition: def,
		State:      state,
	}, nil
}

// ListSchedules retrieves schedules for a tenant with pagination.
func (s *ScheduleService) ListSchedules(ctx context.Context, tenantID ulid.ULID, offset, limit int) (*ScheduleListResponse, error) {
	defs, total, err := s.scheduleRepo.List(ctx, tenantID, offset, limit, false)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	return &ScheduleListResponse{
		Definitions: defs,
		Total:       total,
	}, nil
}

// UpdateSchedule applies a partial update to a schedule within a transaction.
func (s *ScheduleService) UpdateSchedule(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID, req UpdateScheduleRequest, actor, sourceIP, requestID string) (*ScheduleResponse, error) {
	// 1. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 2. Get current schedule for before snapshot and version check.
	def, state, err := s.scheduleRepo.GetByID(ctx, tenantID, scheduleID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "schedule", ID: scheduleID.String()}
		}
		return nil, fmt.Errorf("get schedule for update: %w", err)
	}

	// 3. Check version matches for optimistic locking.
	if def.Version != req.Version {
		return nil, &ConflictError{Entity: "schedule", ID: scheduleID.String()}
	}

	// 4. Capture before state for audit.
	oldValueJSON, _ := json.Marshal(def)
	oldState := string(state.State)

	// 5. Apply updates to definition (only non-nil fields).
	if req.CronExpr != nil {
		def.CronExpr = req.CronExpr
	}
	if req.IntervalMs != nil {
		def.IntervalMs = req.IntervalMs
	}
	if req.Timezone != nil {
		if _, err := time.LoadLocation(*req.Timezone); err != nil {
			return nil, &ValidationError{Field: "timezone", Message: "invalid IANA timezone"}
		}
		def.Timezone = *req.Timezone
	}
	if req.HandlerRef != nil {
		def.HandlerRef = *req.HandlerRef
	}
	if req.MisfirePolicy != nil {
		def.MisfirePolicy = *req.MisfirePolicy
	}
	if req.Payload != nil {
		def.PayloadTemplate = req.Payload
	}
	if req.Labels != nil {
		def.Labels = req.Labels
	}
	if req.EndAt != nil {
		def.EndAt = req.EndAt
	}
	if req.TimeoutMs != nil {
		def.TimeoutMs = *req.TimeoutMs
	}
	if req.RetryConfig != nil {
		def.RetryConfig = req.RetryConfig
	}
	if req.Metadata != nil {
		def.Metadata = req.Metadata
	}
	if req.GraceWindowMs != nil {
		def.GraceWindowMs = req.GraceWindowMs
	}
	if req.MaxCatchup != nil {
		def.MaxCatchup = req.MaxCatchup
	}
	if req.IdempotencyTpl != nil {
		def.IdempotencyKeyTpl = req.IdempotencyTpl
	}

	// 6. Validate DAG if depends_on changed.
	if req.DependsOn != nil {
		graph, err := s.scheduleRepo.GetDependsOnGraph(ctx, tenantID)
		if err != nil {
			return nil, fmt.Errorf("load dependency graph: %w", err)
		}
		if err := DetectCycle(graph, scheduleID.String(), req.DependsOn); err != nil {
			return nil, err
		}
		dependsOn, err := parseULIDs(req.DependsOn)
		if err != nil {
			return nil, &ValidationError{Field: "depends_on", Message: err.Error()}
		}
		def.DependsOn = dependsOn
	}

	// 7. Build audit entry.
	newValueJSON, _ := json.Marshal(def)
	newState := string(state.State)
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     "updated",
		OldState:   &oldState,
		NewState:   &newState,
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		OldValue:   oldValueJSON,
		NewValue:   newValueJSON,
		CreatedAt:  time.Now().UTC(),
	}

	// 8. Update in transaction with version check.
	if err := s.scheduleRepo.UpdateInTx(ctx, tx, def, audit); err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, &ConflictError{Entity: "schedule", ID: scheduleID.String()}
		}
		return nil, fmt.Errorf("update schedule: %w", err)
	}

	// 9. Commit.
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return &ScheduleResponse{
		Definition: def,
		State:      state,
	}, nil
}

// PauseSchedule transitions a schedule to the paused state.
func (s *ScheduleService) PauseSchedule(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID, actor, sourceIP, requestID string) error {
	return s.transitionState(ctx, tenantID, scheduleID, domain.ScheduleStatePaused, "paused", actor, sourceIP, requestID)
}

// ResumeSchedule transitions a schedule from paused to active state.
func (s *ScheduleService) ResumeSchedule(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID, actor, sourceIP, requestID string) error {
	return s.transitionState(ctx, tenantID, scheduleID, domain.ScheduleStateActive, "resumed", actor, sourceIP, requestID)
}

// transitionState handles state transitions (pause/resume) with audit logging.
func (s *ScheduleService) transitionState(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID, targetState domain.State, action, actor, sourceIP, requestID string) error {
	// 1. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 2. Get current state.
	_, state, err := s.scheduleRepo.GetByID(ctx, tenantID, scheduleID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return &NotFoundError{Entity: "schedule", ID: scheduleID.String()}
		}
		return fmt.Errorf("get schedule state: %w", err)
	}

	// 3. Attempt state transition.
	oldState := string(state.State)
	if err := state.TransitionTo(targetState); err != nil {
		return err // Returns *domain.ErrInvalidTransition
	}

	// 4. Build audit entry.
	newState := string(state.State)
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     action,
		OldState:   &oldState,
		NewState:   &newState,
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		CreatedAt:  time.Now().UTC(),
	}

	// 5. Update state in transaction.
	if err := s.scheduleRepo.UpdateStateInTx(ctx, tx, state, audit); err != nil {
		return fmt.Errorf("update schedule state: %w", err)
	}

	// 6. Commit.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

// DeleteSchedule soft-deletes a schedule with audit logging.
func (s *ScheduleService) DeleteSchedule(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID, actor, sourceIP, requestID string) error {
	// 1. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// 2. Build audit entry.
	audit := &domain.AuditLog{
		ID:         domain.NewID(),
		TenantID:   tenantID,
		EntityType: "schedule",
		EntityID:   scheduleID.String(),
		Action:     "deleted",
		Actor:      actor,
		SourceIP:   sourceIP,
		RequestID:  requestID,
		CreatedAt:  time.Now().UTC(),
	}

	// 3. Soft delete in transaction.
	if err := s.scheduleRepo.SoftDeleteInTx(ctx, tx, tenantID, scheduleID, audit); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return &NotFoundError{Entity: "schedule", ID: scheduleID.String()}
		}
		return fmt.Errorf("delete schedule: %w", err)
	}

	// 4. Commit.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

// computeNextCronFireTimes calculates the next N fire times for a cron schedule
// in the given timezone.
func computeNextCronFireTimes(sched cron.Schedule, loc *time.Location, count int) []time.Time {
	times := make([]time.Time, 0, count)
	t := time.Now().In(loc)
	for i := 0; i < count; i++ {
		t = sched.Next(t)
		if t.IsZero() {
			break
		}
		times = append(times, t)
	}
	return times
}

// BatchCreateItem represents a single schedule to create in a batch operation.
type BatchCreateItem struct {
	Type          string
	CronExpr      string
	IntervalMs    int64
	StartAtRaw    string // RFC 3339 string; parsed to time.Time
	Timezone      string
	HandlerRef    string
	MisfirePolicy string
	Payload       json.RawMessage
	Labels        map[string]string
	DependsOn     []string
}

// BatchCreate creates multiple schedules in a single all-or-nothing transaction.
// All items are validated before any database operations begin.
func (s *ScheduleService) BatchCreate(ctx context.Context, tenantID ulid.ULID, items []BatchCreateItem, quotaConfig domain.TenantQuotaConfig, actor, sourceIP, requestID string) ([]*ScheduleResponse, error) {
	// 1. Validate all items upfront (before starting transaction).
	for i, item := range items {
		switch item.Type {
		case "cron":
			if _, err := s.cronParser.Parse(item.CronExpr); err != nil {
				return nil, &ValidationError{Field: fmt.Sprintf("items[%d].cron_expr", i), Message: err.Error()}
			}
		case "interval":
			if item.IntervalMs < 1000 {
				return nil, &ValidationError{Field: fmt.Sprintf("items[%d].interval_ms", i), Message: "must be at least 1000 (1 second)"}
			}
			if item.StartAtRaw == "" {
				return nil, &ValidationError{Field: fmt.Sprintf("items[%d].start_at", i), Message: "required for interval schedules"}
			}
		case "one_time":
			if item.StartAtRaw == "" {
				return nil, &ValidationError{Field: fmt.Sprintf("items[%d].start_at", i), Message: "required for one-time schedules"}
			}
		default:
			return nil, &ValidationError{Field: fmt.Sprintf("items[%d].type", i), Message: "must be one of: cron, interval, one_time"}
		}

		if _, err := time.LoadLocation(item.Timezone); err != nil {
			return nil, &ValidationError{Field: fmt.Sprintf("items[%d].timezone", i), Message: "invalid IANA timezone"}
		}
	}

	// 2. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// 3. Check quota for the batch (current + batch size).
	if err := s.quotaService.CheckBatchQuota(ctx, tx, tenantID, quotaConfig, len(items)); err != nil {
		return nil, err
	}

	// 4. Create each schedule within the transaction.
	results := make([]*ScheduleResponse, 0, len(items))
	now := time.Now().UTC()

	for i, item := range items {
		scheduleID := domain.NewID()
		loc, _ := time.LoadLocation(item.Timezone) // Already validated above.

		// Assign partition for this batch item.
		partID, err := partition.AssignPartition(tenantID.String(), scheduleID.String(), s.appPartitionCount)
		if err != nil {
			return nil, fmt.Errorf("batch item %d assign partition: %w", i, err)
		}

		dependsOn, err := parseULIDs(item.DependsOn)
		if err != nil {
			return nil, &ValidationError{Field: fmt.Sprintf("items[%d].depends_on", i), Message: err.Error()}
		}

		// Validate DAG if depends_on is set.
		if len(item.DependsOn) > 0 {
			graph, err := s.scheduleRepo.GetDependsOnGraph(ctx, tenantID)
			if err != nil {
				return nil, fmt.Errorf("load dependency graph: %w", err)
			}
			if err := DetectCycle(graph, scheduleID.String(), item.DependsOn); err != nil {
				return nil, err
			}
		}

		var def *domain.ScheduleDefinition
		var state *domain.ScheduleState
		var nextFireTimes []time.Time

		switch item.Type {
		case "cron":
			sched, _ := s.cronParser.Parse(item.CronExpr) // Already validated.
			nextFireTimes = computeNextCronFireTimes(sched, loc, 5)
			cronExpr := item.CronExpr
			var nextFire *time.Time
			if len(nextFireTimes) > 0 {
				nextFire = &nextFireTimes[0]
			}
			def = &domain.ScheduleDefinition{
				ID: scheduleID, TenantID: tenantID, Version: 1, Type: "cron",
				PartitionID: partID,
				CronExpr: &cronExpr, Timezone: item.Timezone,
				MisfirePolicy: item.MisfirePolicy, PayloadTemplate: item.Payload,
				HandlerRef: item.HandlerRef, DependsOn: dependsOn, Labels: item.Labels,
				CreatedAt: now, UpdatedAt: now,
			}
			state = &domain.ScheduleState{
				ScheduleID: scheduleID, TenantID: tenantID,
				PartitionID: partID,
				State: domain.ScheduleStateActive, NextFireTime: nextFire,
				Version: 1, CreatedAt: now, UpdatedAt: now,
			}

		case "interval":
			startAt, _ := time.Parse(time.RFC3339, item.StartAtRaw) // Already validated non-empty.
			nextFire := startAt.Add(time.Duration(item.IntervalMs) * time.Millisecond)
			nextFireTimes = []time.Time{nextFire}
			def = &domain.ScheduleDefinition{
				ID: scheduleID, TenantID: tenantID, Version: 1, Type: "interval",
				PartitionID: partID,
				IntervalMs: &item.IntervalMs, StartAt: &startAt, Timezone: item.Timezone,
				MisfirePolicy: item.MisfirePolicy, PayloadTemplate: item.Payload,
				HandlerRef: item.HandlerRef, DependsOn: dependsOn, Labels: item.Labels,
				CreatedAt: now, UpdatedAt: now,
			}
			state = &domain.ScheduleState{
				ScheduleID: scheduleID, TenantID: tenantID,
				PartitionID: partID,
				State: domain.ScheduleStateActive, NextFireTime: &nextFire,
				Version: 1, CreatedAt: now, UpdatedAt: now,
			}

		case "one_time":
			startAt, _ := time.Parse(time.RFC3339, item.StartAtRaw)
			nextFireTimes = []time.Time{startAt}
			def = &domain.ScheduleDefinition{
				ID: scheduleID, TenantID: tenantID, Version: 1, Type: "one_time",
				PartitionID: partID,
				StartAt: &startAt, Timezone: item.Timezone,
				MisfirePolicy: item.MisfirePolicy, PayloadTemplate: item.Payload,
				HandlerRef: item.HandlerRef, DependsOn: dependsOn, Labels: item.Labels,
				CreatedAt: now, UpdatedAt: now,
			}
			state = &domain.ScheduleState{
				ScheduleID: scheduleID, TenantID: tenantID,
				PartitionID: partID,
				State: domain.ScheduleStateActive, NextFireTime: &startAt,
				Version: 1, CreatedAt: now, UpdatedAt: now,
			}
		}

		// Build audit log entry.
		newValueJSON, _ := json.Marshal(def)
		newState := string(domain.ScheduleStateActive)
		audit := &domain.AuditLog{
			ID: domain.NewID(), TenantID: tenantID,
			EntityType: "schedule", EntityID: scheduleID.String(),
			Action: "created", NewState: &newState,
			Actor: actor, SourceIP: sourceIP, RequestID: requestID,
			NewValue: newValueJSON, CreatedAt: now,
		}

		if err := s.scheduleRepo.CreateInTx(ctx, tx, def, state, audit); err != nil {
			return nil, fmt.Errorf("batch create item %d: %w", i, err)
		}

		results = append(results, &ScheduleResponse{
			Definition:    def,
			State:         state,
			NextFireTimes: nextFireTimes,
		})
	}

	// 5. Commit.
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit batch create: %w", err)
	}

	return results, nil
}

// BatchDelete soft-deletes multiple schedules in a single all-or-nothing transaction.
func (s *ScheduleService) BatchDelete(ctx context.Context, tenantID ulid.ULID, ids []string, actor, sourceIP, requestID string) error {
	// 1. Parse and validate all IDs upfront.
	scheduleIDs := make([]ulid.ULID, len(ids))
	for i, raw := range ids {
		id, err := ulid.Parse(raw)
		if err != nil {
			return &ValidationError{Field: fmt.Sprintf("items[%d].id", i), Message: "invalid ULID"}
		}
		scheduleIDs[i] = id
	}

	// 2. Begin transaction.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// 3. Delete each schedule within the transaction.
	now := time.Now().UTC()
	for i, scheduleID := range scheduleIDs {
		audit := &domain.AuditLog{
			ID: domain.NewID(), TenantID: tenantID,
			EntityType: "schedule", EntityID: scheduleID.String(),
			Action: "deleted", Actor: actor,
			SourceIP: sourceIP, RequestID: requestID,
			CreatedAt: now,
		}

		if err := s.scheduleRepo.SoftDeleteInTx(ctx, tx, tenantID, scheduleID, audit); err != nil {
			return fmt.Errorf("batch delete item %d: %w", i, err)
		}
	}

	// 4. Commit.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit batch delete: %w", err)
	}

	return nil
}

// parseULIDs converts a slice of string IDs to a slice of ulid.ULID.
func parseULIDs(strs []string) ([]ulid.ULID, error) {
	if len(strs) == 0 {
		return nil, nil
	}
	ids := make([]ulid.ULID, len(strs))
	for i, s := range strs {
		id, err := ulid.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("invalid ULID at index %d: %q", i, s)
		}
		ids[i] = id
	}
	return ids, nil
}
