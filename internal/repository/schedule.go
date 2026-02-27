// Package repository provides the data access layer for the schedule management API.
// Every query enforces tenant isolation by requiring tenant_id as a parameter.
package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// Sentinel errors for repository operations.
var (
	ErrNotFound = errors.New("repository: not found")
	ErrConflict = errors.New("repository: version conflict")
)

// ScheduleRepository defines the data access interface for schedule definitions and states.
// All methods accept tenantID as a required parameter to enforce tenant isolation.
type ScheduleRepository interface {
	// CreateInTx inserts schedule_definition + schedule_state + audit_log in one transaction.
	CreateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, state *domain.ScheduleState, audit *domain.AuditLog) error

	// GetByID retrieves a schedule definition and its state by ID, scoped to tenant.
	// Returns ErrNotFound if not found or wrong tenant (404, not 403).
	GetByID(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error)

	// List retrieves schedule definitions for a tenant with pagination.
	// Excludes deleted and archived by default (includeArchived parameter for override).
	List(ctx context.Context, tenantID ulid.ULID, offset, limit int, includeArchived bool) ([]*domain.ScheduleDefinition, int64, error)

	// UpdateInTx updates a schedule definition within a transaction.
	// Uses optimistic locking via version check.
	UpdateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, audit *domain.AuditLog) error

	// UpdateStateInTx updates a schedule state (pause, resume, delete, archive) within a transaction.
	UpdateStateInTx(ctx context.Context, tx pgx.Tx, state *domain.ScheduleState, audit *domain.AuditLog) error

	// SoftDeleteInTx soft-deletes a schedule (sets deleted_at on both definition and state) within a transaction.
	SoftDeleteInTx(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, scheduleID ulid.ULID, audit *domain.AuditLog) error

	// GetDependsOnGraph loads all depends_on edges for a tenant (for DAG cycle detection).
	// Returns map[scheduleID][]dependencyScheduleIDs.
	GetDependsOnGraph(ctx context.Context, tenantID ulid.ULID) (map[string][]string, error)
}

// pgxScheduleRepository implements ScheduleRepository using pgx.
type pgxScheduleRepository struct {
	pool *pgxpool.Pool
}

// NewScheduleRepository creates a new pgx-based schedule repository.
func NewScheduleRepository(pool *pgxpool.Pool) ScheduleRepository {
	return &pgxScheduleRepository{pool: pool}
}

// CreateInTx inserts schedule_definition, schedule_state, and audit_log in one transaction.
func (r *pgxScheduleRepository) CreateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, state *domain.ScheduleState, audit *domain.AuditLog) error {
	// Marshal JSONB fields.
	dependsOnJSON, err := marshalDependsOn(def.DependsOn)
	if err != nil {
		return fmt.Errorf("marshal depends_on: %w", err)
	}
	labelsJSON, err := marshalLabels(def.Labels)
	if err != nil {
		return fmt.Errorf("marshal labels: %w", err)
	}

	// Insert schedule_definition.
	_, err = tx.Exec(ctx, `
		INSERT INTO schedule_definitions (
			schedule_id, tenant_id, version, type, partition_id, cron_expr, interval_ms,
			timezone, start_at, end_at, misfire_policy, grace_window_ms,
			max_catchup, payload_template, handler_ref, idempotency_key_tpl,
			timeout_ms, retry_config, metadata, depends_on, labels,
			deleted_at, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7,
			$8, $9, $10, $11, $12,
			$13, $14, $15, $16,
			$17, $18, $19, $20, $21,
			$22, $23, $24
		)`,
		def.ID.String(), def.TenantID.String(), def.Version, def.Type, def.PartitionID, def.CronExpr, def.IntervalMs,
		def.Timezone, def.StartAt, def.EndAt, def.MisfirePolicy, def.GraceWindowMs,
		def.MaxCatchup, def.PayloadTemplate, def.HandlerRef, def.IdempotencyKeyTpl,
		def.TimeoutMs, def.RetryConfig, def.Metadata, dependsOnJSON, labelsJSON,
		def.DeletedAt, def.CreatedAt, def.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert schedule_definition: %w", err)
	}

	// Insert schedule_state.
	_, err = tx.Exec(ctx, `
		INSERT INTO schedule_states (
			schedule_id, tenant_id, partition_id, state, last_fire_time, next_fire_time,
			last_materialized_time, pause_reason, version,
			deleted_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		state.ScheduleID.String(), state.TenantID.String(), state.PartitionID, string(state.State),
		state.LastFireTime, state.NextFireTime,
		state.LastMaterializedTime, state.PauseReason, state.Version,
		state.DeletedAt, state.CreatedAt, state.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert schedule_state: %w", err)
	}

	// Insert audit_log entry.
	if err := insertAuditInTx(ctx, tx, audit); err != nil {
		return err
	}

	return nil
}

// GetByID retrieves a schedule definition and its state, scoped to tenant.
func (r *pgxScheduleRepository) GetByID(ctx context.Context, tenantID ulid.ULID, scheduleID ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT
			d.schedule_id, d.tenant_id, d.version, d.type, d.partition_id, d.cron_expr, d.interval_ms,
			d.timezone, d.start_at, d.end_at, d.misfire_policy, d.grace_window_ms,
			d.max_catchup, d.payload_template, d.handler_ref, d.idempotency_key_tpl,
			d.timeout_ms, d.retry_config, d.metadata, d.depends_on, d.labels,
			d.deleted_at, d.created_at, d.updated_at,
			s.partition_id, s.state, s.last_fire_time, s.next_fire_time, s.last_materialized_time,
			s.pause_reason, s.version, s.deleted_at, s.created_at, s.updated_at
		FROM schedule_definitions d
		JOIN schedule_states s ON d.schedule_id = s.schedule_id AND d.tenant_id = s.tenant_id
		WHERE d.schedule_id = $1 AND d.tenant_id = $2`,
		scheduleID.String(), tenantID.String(),
	)

	def, state, err := scanScheduleRow(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, ErrNotFound
		}
		return nil, nil, fmt.Errorf("get schedule by id: %w", err)
	}

	return def, state, nil
}

// List retrieves schedule definitions for a tenant with pagination.
func (r *pgxScheduleRepository) List(ctx context.Context, tenantID ulid.ULID, offset, limit int, includeArchived bool) ([]*domain.ScheduleDefinition, int64, error) {
	var query string
	if includeArchived {
		query = `
			SELECT
				d.schedule_id, d.tenant_id, d.version, d.type, d.partition_id, d.cron_expr, d.interval_ms,
				d.timezone, d.start_at, d.end_at, d.misfire_policy, d.grace_window_ms,
				d.max_catchup, d.payload_template, d.handler_ref, d.idempotency_key_tpl,
				d.timeout_ms, d.retry_config, d.metadata, d.depends_on, d.labels,
				d.deleted_at, d.created_at, d.updated_at,
				COUNT(*) OVER() AS total_count
			FROM schedule_definitions d
			WHERE d.tenant_id = $1 AND d.deleted_at IS NULL
			ORDER BY d.created_at DESC
			OFFSET $2 LIMIT $3`
	} else {
		query = `
			SELECT
				d.schedule_id, d.tenant_id, d.version, d.type, d.partition_id, d.cron_expr, d.interval_ms,
				d.timezone, d.start_at, d.end_at, d.misfire_policy, d.grace_window_ms,
				d.max_catchup, d.payload_template, d.handler_ref, d.idempotency_key_tpl,
				d.timeout_ms, d.retry_config, d.metadata, d.depends_on, d.labels,
				d.deleted_at, d.created_at, d.updated_at,
				COUNT(*) OVER() AS total_count
			FROM schedule_definitions d
			JOIN schedule_states s ON d.schedule_id = s.schedule_id AND d.tenant_id = s.tenant_id
			WHERE d.tenant_id = $1 AND d.deleted_at IS NULL AND s.state != 'archived'
			ORDER BY d.created_at DESC
			OFFSET $2 LIMIT $3`
	}

	rows, err := r.pool.Query(ctx, query, tenantID.String(), offset, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("list schedules: %w", err)
	}
	defer rows.Close()

	var defs []*domain.ScheduleDefinition
	var totalCount int64

	for rows.Next() {
		def, count, err := scanScheduleListRow(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan schedule list row: %w", err)
		}
		defs = append(defs, def)
		totalCount = count
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate schedule rows: %w", err)
	}

	return defs, totalCount, nil
}

// UpdateInTx updates a schedule definition within a transaction using optimistic locking.
func (r *pgxScheduleRepository) UpdateInTx(ctx context.Context, tx pgx.Tx, def *domain.ScheduleDefinition, audit *domain.AuditLog) error {
	dependsOnJSON, err := marshalDependsOn(def.DependsOn)
	if err != nil {
		return fmt.Errorf("marshal depends_on: %w", err)
	}
	labelsJSON, err := marshalLabels(def.Labels)
	if err != nil {
		return fmt.Errorf("marshal labels: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE schedule_definitions SET
			type = $1, cron_expr = $2, interval_ms = $3, timezone = $4,
			start_at = $5, end_at = $6, misfire_policy = $7, grace_window_ms = $8,
			max_catchup = $9, payload_template = $10, handler_ref = $11,
			idempotency_key_tpl = $12, timeout_ms = $13, retry_config = $14,
			metadata = $15, depends_on = $16, labels = $17,
			version = version + 1, updated_at = NOW()
		WHERE schedule_id = $18 AND tenant_id = $19 AND version = $20`,
		def.Type, def.CronExpr, def.IntervalMs, def.Timezone,
		def.StartAt, def.EndAt, def.MisfirePolicy, def.GraceWindowMs,
		def.MaxCatchup, def.PayloadTemplate, def.HandlerRef,
		def.IdempotencyKeyTpl, def.TimeoutMs, def.RetryConfig,
		def.Metadata, dependsOnJSON, labelsJSON,
		def.ID.String(), def.TenantID.String(), def.Version,
	)
	if err != nil {
		return fmt.Errorf("update schedule_definition: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}

	// Insert audit_log entry.
	if err := insertAuditInTx(ctx, tx, audit); err != nil {
		return err
	}

	return nil
}

// UpdateStateInTx updates a schedule state within a transaction.
func (r *pgxScheduleRepository) UpdateStateInTx(ctx context.Context, tx pgx.Tx, state *domain.ScheduleState, audit *domain.AuditLog) error {
	tag, err := tx.Exec(ctx, `
		UPDATE schedule_states SET
			state = $1, last_fire_time = $2, next_fire_time = $3,
			last_materialized_time = $4, pause_reason = $5,
			version = $6, deleted_at = $7, updated_at = NOW()
		WHERE schedule_id = $8 AND tenant_id = $9`,
		string(state.State), state.LastFireTime, state.NextFireTime,
		state.LastMaterializedTime, state.PauseReason,
		state.Version, state.DeletedAt,
		state.ScheduleID.String(), state.TenantID.String(),
	)
	if err != nil {
		return fmt.Errorf("update schedule_state: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}

	// Insert audit_log entry.
	if err := insertAuditInTx(ctx, tx, audit); err != nil {
		return err
	}

	return nil
}

// SoftDeleteInTx soft-deletes a schedule by setting deleted_at on both definition and state.
func (r *pgxScheduleRepository) SoftDeleteInTx(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, scheduleID ulid.ULID, audit *domain.AuditLog) error {
	tag, err := tx.Exec(ctx, `
		UPDATE schedule_definitions SET deleted_at = NOW(), updated_at = NOW()
		WHERE schedule_id = $1 AND tenant_id = $2 AND deleted_at IS NULL`,
		scheduleID.String(), tenantID.String(),
	)
	if err != nil {
		return fmt.Errorf("soft delete schedule_definition: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}

	_, err = tx.Exec(ctx, `
		UPDATE schedule_states SET
			state = 'deleted', deleted_at = NOW(), updated_at = NOW()
		WHERE schedule_id = $1 AND tenant_id = $2`,
		scheduleID.String(), tenantID.String(),
	)
	if err != nil {
		return fmt.Errorf("soft delete schedule_state: %w", err)
	}

	// Insert audit_log entry.
	if err := insertAuditInTx(ctx, tx, audit); err != nil {
		return err
	}

	return nil
}

// GetDependsOnGraph loads all depends_on edges for a tenant for DAG cycle detection.
func (r *pgxScheduleRepository) GetDependsOnGraph(ctx context.Context, tenantID ulid.ULID) (map[string][]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT schedule_id, depends_on
		FROM schedule_definitions
		WHERE tenant_id = $1 AND deleted_at IS NULL AND depends_on != '[]'::jsonb`,
		tenantID.String(),
	)
	if err != nil {
		return nil, fmt.Errorf("get depends_on graph: %w", err)
	}
	defer rows.Close()

	graph := make(map[string][]string)
	for rows.Next() {
		var scheduleID string
		var dependsOnRaw json.RawMessage
		if err := rows.Scan(&scheduleID, &dependsOnRaw); err != nil {
			return nil, fmt.Errorf("scan depends_on row: %w", err)
		}

		var deps []string
		if err := json.Unmarshal(dependsOnRaw, &deps); err != nil {
			return nil, fmt.Errorf("unmarshal depends_on for %s: %w", scheduleID, err)
		}
		graph[scheduleID] = deps
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate depends_on rows: %w", err)
	}

	return graph, nil
}

// scanScheduleRow scans a single schedule definition + state from a joined query row.
func scanScheduleRow(row pgx.Row) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
	var (
		def   domain.ScheduleDefinition
		state domain.ScheduleState

		scheduleIDStr string
		tenantIDStr   string
		dependsOnRaw  json.RawMessage
		labelsRaw     json.RawMessage

		stateStr       string
		stateTenantStr string
	)

	err := row.Scan(
		&scheduleIDStr, &tenantIDStr, &def.Version, &def.Type, &def.PartitionID, &def.CronExpr, &def.IntervalMs,
		&def.Timezone, &def.StartAt, &def.EndAt, &def.MisfirePolicy, &def.GraceWindowMs,
		&def.MaxCatchup, &def.PayloadTemplate, &def.HandlerRef, &def.IdempotencyKeyTpl,
		&def.TimeoutMs, &def.RetryConfig, &def.Metadata, &dependsOnRaw, &labelsRaw,
		&def.DeletedAt, &def.CreatedAt, &def.UpdatedAt,
		&state.PartitionID, &stateStr, &state.LastFireTime, &state.NextFireTime, &state.LastMaterializedTime,
		&state.PauseReason, &state.Version, &state.DeletedAt, &state.CreatedAt, &state.UpdatedAt,
	)
	if err != nil {
		return nil, nil, err
	}

	// Parse ULIDs from TEXT columns.
	def.ID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, nil, fmt.Errorf("parse schedule_id: %w", err)
	}
	def.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, nil, fmt.Errorf("parse tenant_id: %w", err)
	}

	// Parse JSONB fields.
	def.DependsOn, err = parseDependsOn(dependsOnRaw)
	if err != nil {
		return nil, nil, err
	}
	def.Labels, err = parseLabels(labelsRaw)
	if err != nil {
		return nil, nil, err
	}

	// Set state fields.
	state.ScheduleID = def.ID
	state.TenantID = def.TenantID
	state.State = domain.State(stateStr)
	// stateTenantStr is not needed separately since it matches def.TenantID.
	_ = stateTenantStr

	return &def, &state, nil
}

// scanScheduleListRow scans a schedule definition row from a list query (includes COUNT(*) OVER()).
func scanScheduleListRow(rows pgx.Rows) (*domain.ScheduleDefinition, int64, error) {
	var (
		def           domain.ScheduleDefinition
		scheduleIDStr string
		tenantIDStr   string
		dependsOnRaw  json.RawMessage
		labelsRaw     json.RawMessage
		totalCount    int64
	)

	err := rows.Scan(
		&scheduleIDStr, &tenantIDStr, &def.Version, &def.Type, &def.PartitionID, &def.CronExpr, &def.IntervalMs,
		&def.Timezone, &def.StartAt, &def.EndAt, &def.MisfirePolicy, &def.GraceWindowMs,
		&def.MaxCatchup, &def.PayloadTemplate, &def.HandlerRef, &def.IdempotencyKeyTpl,
		&def.TimeoutMs, &def.RetryConfig, &def.Metadata, &dependsOnRaw, &labelsRaw,
		&def.DeletedAt, &def.CreatedAt, &def.UpdatedAt,
		&totalCount,
	)
	if err != nil {
		return nil, 0, err
	}

	def.ID, err = ulid.Parse(scheduleIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse schedule_id: %w", err)
	}
	def.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse tenant_id: %w", err)
	}
	def.DependsOn, err = parseDependsOn(dependsOnRaw)
	if err != nil {
		return nil, 0, err
	}
	def.Labels, err = parseLabels(labelsRaw)
	if err != nil {
		return nil, 0, err
	}

	return &def, totalCount, nil
}

// insertAuditInTx inserts an audit log entry within a transaction.
// Shared by schedule repository methods that need transactional audit logging.
func insertAuditInTx(ctx context.Context, tx pgx.Tx, audit *domain.AuditLog) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO audit_log (
			audit_id, tenant_id, entity_type, entity_id, action,
			old_state, new_state, actor, metadata,
			source_ip, request_id, old_value, new_value,
			created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
		audit.ID.String(), audit.TenantID.String(), audit.EntityType, audit.EntityID,
		audit.Action, audit.OldState, audit.NewState, audit.Actor, audit.Metadata,
		audit.SourceIP, audit.RequestID, audit.OldValue, audit.NewValue,
		audit.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert audit_log: %w", err)
	}
	return nil
}

// marshalDependsOn converts []ulid.ULID to JSON array of strings.
func marshalDependsOn(deps []ulid.ULID) (json.RawMessage, error) {
	if deps == nil {
		return json.RawMessage("[]"), nil
	}
	strs := make([]string, len(deps))
	for i, id := range deps {
		strs[i] = id.String()
	}
	data, err := json.Marshal(strs)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

// parseDependsOn converts a JSONB array of string IDs to []ulid.ULID.
func parseDependsOn(raw json.RawMessage) ([]ulid.ULID, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var strs []string
	if err := json.Unmarshal(raw, &strs); err != nil {
		return nil, fmt.Errorf("unmarshal depends_on: %w", err)
	}
	ids := make([]ulid.ULID, len(strs))
	for i, s := range strs {
		id, err := ulid.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("parse depends_on[%d] %q: %w", i, s, err)
		}
		ids[i] = id
	}
	return ids, nil
}

// marshalLabels converts map[string]string to JSON object.
func marshalLabels(labels map[string]string) (json.RawMessage, error) {
	if labels == nil {
		return json.RawMessage("{}"), nil
	}
	data, err := json.Marshal(labels)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

// ScheduleRetryConfigLoader loads RetryConfig from schedule_definitions.
// Implements dispatch.RetryConfigLoader.
type ScheduleRetryConfigLoader struct {
	pool *pgxpool.Pool
}

// NewScheduleRetryConfigLoader creates a new ScheduleRetryConfigLoader.
func NewScheduleRetryConfigLoader(pool *pgxpool.Pool) *ScheduleRetryConfigLoader {
	return &ScheduleRetryConfigLoader{pool: pool}
}

// GetRetryConfig loads only the retry_config column for a schedule.
// Returns (retryConfig, found, error). If the schedule is not found or deleted,
// returns (nil, false, nil).
func (l *ScheduleRetryConfigLoader) GetRetryConfig(ctx context.Context, scheduleID string) (json.RawMessage, bool, error) {
	var retryConfig json.RawMessage
	err := l.pool.QueryRow(ctx,
		`SELECT retry_config FROM schedule_definitions WHERE schedule_id = $1 AND deleted_at IS NULL`,
		scheduleID,
	).Scan(&retryConfig)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get retry config: %w", err)
	}
	return retryConfig, true, nil
}

// parseLabels converts a JSONB object to map[string]string.
func parseLabels(raw json.RawMessage) (map[string]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("unmarshal labels: %w", err)
	}
	return m, nil
}
