package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"
)

// QuotaRepository defines the data access interface for quota enforcement queries.
type QuotaRepository interface {
	// CountSchedulesForUpdate returns the count of active (non-deleted) schedules for a tenant.
	// MUST be called within a transaction -- uses FOR UPDATE to prevent TOCTOU races.
	CountSchedulesForUpdate(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID) (int, error)
}

// pgxQuotaRepository implements QuotaRepository using pgx.
type pgxQuotaRepository struct{}

// NewQuotaRepository creates a new pgx-based quota repository.
func NewQuotaRepository() QuotaRepository {
	return &pgxQuotaRepository{}
}

// CountSchedulesForUpdate returns the count of active (non-deleted) schedules for a tenant.
// Uses FOR UPDATE to lock matching rows and prevent concurrent inserts from bypassing the quota check.
func (r *pgxQuotaRepository) CountSchedulesForUpdate(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID) (int, error) {
	var count int
	err := tx.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM schedule_definitions
		WHERE tenant_id = $1 AND deleted_at IS NULL
		FOR UPDATE`,
		tenantID.String(),
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count schedules for tenant: %w", err)
	}
	return count, nil
}

// Ensure pgxQuotaRepository implements QuotaRepository at compile time.
var _ QuotaRepository = (*pgxQuotaRepository)(nil)
