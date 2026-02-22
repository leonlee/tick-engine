package service

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// QuotaService enforces tenant resource quotas.
type QuotaService struct {
	pool      *pgxpool.Pool
	quotaRepo repository.QuotaRepository
}

// NewQuotaService creates a new QuotaService.
func NewQuotaService(pool *pgxpool.Pool, quotaRepo repository.QuotaRepository) *QuotaService {
	return &QuotaService{pool: pool, quotaRepo: quotaRepo}
}

// CheckScheduleQuota verifies the tenant has not exceeded their schedule quota.
// MUST be called within a transaction to prevent TOCTOU races (the underlying
// query uses FOR UPDATE).
func (s *QuotaService) CheckScheduleQuota(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, quotaConfig domain.TenantQuotaConfig) error {
	count, err := s.quotaRepo.CountSchedulesForUpdate(ctx, tx, tenantID)
	if err != nil {
		return fmt.Errorf("quota check: %w", err)
	}
	if count >= quotaConfig.MaxSchedules {
		return &QuotaExceededError{
			Resource: "schedules",
			Limit:    quotaConfig.MaxSchedules,
			Current:  count,
		}
	}
	return nil
}

// QuotaInfo provides a snapshot of a tenant's quota usage for the
// GET /v1/quotas introspection endpoint.
type QuotaInfo struct {
	MaxSchedules      int     `json:"max_schedules"`
	CurrentSchedules  int     `json:"current_schedules"`
	MaxConcurrentJobs int     `json:"max_concurrent_jobs"`
	QPSLimit          float64 `json:"qps_limit"`
	QPSBurst          int     `json:"qps_burst"`
}

// CheckBatchQuota verifies the tenant has capacity for the given number of new schedules.
// MUST be called within a transaction to prevent TOCTOU races.
func (s *QuotaService) CheckBatchQuota(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, quotaConfig domain.TenantQuotaConfig, batchSize int) error {
	count, err := s.quotaRepo.CountSchedulesForUpdate(ctx, tx, tenantID)
	if err != nil {
		return fmt.Errorf("quota check: %w", err)
	}
	if count+batchSize > quotaConfig.MaxSchedules {
		return &QuotaExceededError{
			Resource: "schedules",
			Limit:    quotaConfig.MaxSchedules,
			Current:  count,
		}
	}
	return nil
}

// GetQuotaInfo returns the tenant's quota limits and current usage using an external transaction.
func (s *QuotaService) GetQuotaInfo(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID, quotaConfig domain.TenantQuotaConfig) (*QuotaInfo, error) {
	count, err := s.quotaRepo.CountSchedulesForUpdate(ctx, tx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("quota info: %w", err)
	}
	return &QuotaInfo{
		MaxSchedules:      quotaConfig.MaxSchedules,
		CurrentSchedules:  count,
		MaxConcurrentJobs: quotaConfig.MaxConcurrentJobs,
		QPSLimit:          quotaConfig.QPSLimit,
		QPSBurst:          quotaConfig.QPSBurst,
	}, nil
}

// GetQuotaInfoReadOnly returns the tenant's quota limits and current usage.
// Manages its own short-lived transaction for the count query.
// Used by the GET /v1/quotas handler where no external transaction exists.
func (s *QuotaService) GetQuotaInfoReadOnly(ctx context.Context, tenantID ulid.ULID, quotaConfig domain.TenantQuotaConfig) (*QuotaInfo, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction for quota info: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	info, err := s.GetQuotaInfo(ctx, tx, tenantID, quotaConfig)
	if err != nil {
		return nil, err
	}

	// Read-only; rollback is fine (no changes to commit).
	return info, nil
}
