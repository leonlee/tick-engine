package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
)

// TenantRepository defines the data access interface for tenant lookup.
type TenantRepository interface {
	// GetByID retrieves a tenant by ID. Returns ErrNotFound if not found.
	GetByID(ctx context.Context, tenantID ulid.ULID) (*domain.Tenant, error)
}

// pgxTenantRepository implements TenantRepository using pgx.
type pgxTenantRepository struct {
	pool *pgxpool.Pool
}

// NewTenantRepository creates a new pgx-based tenant repository.
func NewTenantRepository(pool *pgxpool.Pool) TenantRepository {
	return &pgxTenantRepository{pool: pool}
}

// GetByID retrieves a tenant by ID.
func (r *pgxTenantRepository) GetByID(ctx context.Context, tenantID ulid.ULID) (*domain.Tenant, error) {
	var (
		tenant      domain.Tenant
		tenantIDStr string
		stateStr    string
	)

	err := r.pool.QueryRow(ctx, `
		SELECT tenant_id, name, state, config, version, created_at, updated_at
		FROM tenants
		WHERE tenant_id = $1`,
		tenantID.String(),
	).Scan(
		&tenantIDStr, &tenant.Name, &stateStr, &tenant.Config,
		&tenant.Version, &tenant.CreatedAt, &tenant.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get tenant by id: %w", err)
	}

	var parseErr error
	tenant.ID, parseErr = ulid.Parse(tenantIDStr)
	if parseErr != nil {
		return nil, fmt.Errorf("parse tenant_id: %w", parseErr)
	}
	tenant.State = domain.State(stateStr)

	return &tenant, nil
}
