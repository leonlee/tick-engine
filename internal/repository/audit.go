package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// AuditFilters defines optional filters for audit log queries.
type AuditFilters struct {
	ScheduleID *string    // filter by entity_id where entity_type = 'schedule'
	Action     *string    // filter by action (created, updated, deleted, paused, resumed)
	From       *time.Time // filter by created_at >= from
	To         *time.Time // filter by created_at <= to
}

// AuditRepository defines the data access interface for audit log operations.
type AuditRepository interface {
	// InsertInTx inserts an audit log entry within an existing transaction.
	InsertInTx(ctx context.Context, tx pgx.Tx, entry *domain.AuditLog) error

	// List retrieves audit log entries with filters and pagination.
	List(ctx context.Context, tenantID ulid.ULID, filters AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error)
}

// pgxAuditRepository implements AuditRepository using pgx.
type pgxAuditRepository struct {
	pool *pgxpool.Pool
}

// NewAuditRepository creates a new pgx-based audit repository.
func NewAuditRepository(pool *pgxpool.Pool) AuditRepository {
	return &pgxAuditRepository{pool: pool}
}

// InsertInTx inserts an audit log entry within an existing transaction.
func (r *pgxAuditRepository) InsertInTx(ctx context.Context, tx pgx.Tx, entry *domain.AuditLog) error {
	return insertAuditInTx(ctx, tx, entry)
}

// List retrieves audit log entries with filters and pagination.
// Always filters by tenant_id. Builds dynamic WHERE clause based on provided filters.
func (r *pgxAuditRepository) List(ctx context.Context, tenantID ulid.ULID, filters AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error) {
	// Build dynamic query with parameterized filters.
	var conditions []string
	var args []interface{}
	argIdx := 1

	// Always filter by tenant_id.
	conditions = append(conditions, fmt.Sprintf("tenant_id = $%d", argIdx))
	args = append(args, tenantID.String())
	argIdx++

	if filters.ScheduleID != nil {
		conditions = append(conditions, fmt.Sprintf("entity_type = 'schedule' AND entity_id = $%d", argIdx))
		args = append(args, *filters.ScheduleID)
		argIdx++
	}
	if filters.Action != nil {
		conditions = append(conditions, fmt.Sprintf("action = $%d", argIdx))
		args = append(args, *filters.Action)
		argIdx++
	}
	if filters.From != nil {
		conditions = append(conditions, fmt.Sprintf("created_at >= $%d", argIdx))
		args = append(args, *filters.From)
		argIdx++
	}
	if filters.To != nil {
		conditions = append(conditions, fmt.Sprintf("created_at <= $%d", argIdx))
		args = append(args, *filters.To)
		argIdx++
	}

	where := strings.Join(conditions, " AND ")

	query := fmt.Sprintf(`
		SELECT
			audit_id, tenant_id, entity_type, entity_id, action,
			old_state, new_state, actor, metadata,
			source_ip, request_id, old_value, new_value,
			created_at,
			COUNT(*) OVER() AS total_count
		FROM audit_log
		WHERE %s
		ORDER BY created_at DESC
		OFFSET $%d LIMIT $%d`,
		where, argIdx, argIdx+1,
	)
	args = append(args, offset, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list audit logs: %w", err)
	}
	defer rows.Close()

	var entries []*domain.AuditLog
	var totalCount int64

	for rows.Next() {
		entry, count, err := scanAuditRow(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan audit row: %w", err)
		}
		entries = append(entries, entry)
		totalCount = count
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate audit rows: %w", err)
	}

	return entries, totalCount, nil
}

// scanAuditRow scans a single audit log entry from query results.
func scanAuditRow(rows pgx.Rows) (*domain.AuditLog, int64, error) {
	var (
		entry       domain.AuditLog
		auditIDStr  string
		tenantIDStr string
		totalCount  int64
	)

	err := rows.Scan(
		&auditIDStr, &tenantIDStr, &entry.EntityType, &entry.EntityID,
		&entry.Action, &entry.OldState, &entry.NewState, &entry.Actor,
		&entry.Metadata, &entry.SourceIP, &entry.RequestID,
		&entry.OldValue, &entry.NewValue, &entry.CreatedAt,
		&totalCount,
	)
	if err != nil {
		return nil, 0, err
	}

	entry.ID, err = ulid.Parse(auditIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse audit_id: %w", err)
	}
	entry.TenantID, err = ulid.Parse(tenantIDStr)
	if err != nil {
		return nil, 0, fmt.Errorf("parse tenant_id: %w", err)
	}

	return &entry, totalCount, nil
}

// Ensure pgxAuditRepository implements AuditRepository at compile time.
var _ AuditRepository = (*pgxAuditRepository)(nil)

// Ensure pgx.ErrNoRows is available for sentinel error checks.
var _ = errors.Is
