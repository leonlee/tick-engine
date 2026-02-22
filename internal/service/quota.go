package service

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// QuotaService enforces tenant resource quotas.
type QuotaService struct {
	quotaRepo repository.QuotaRepository
}

// NewQuotaService creates a new QuotaService.
func NewQuotaService(quotaRepo repository.QuotaRepository) *QuotaService {
	return &QuotaService{quotaRepo: quotaRepo}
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

// GetQuotaInfo returns the tenant's quota limits and current usage.
// This is a read-only operation and does not require a transaction.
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
