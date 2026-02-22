package service

import (
	"context"

	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// AuditService provides query access to the audit log.
// Write operations (InsertInTx) are handled directly by repositories
// within schedule mutation transactions; this service handles reads.
type AuditService struct {
	auditRepo repository.AuditRepository
}

// NewAuditService creates a new AuditService.
func NewAuditService(auditRepo repository.AuditRepository) *AuditService {
	return &AuditService{auditRepo: auditRepo}
}

// ListAuditEntries retrieves audit log entries for a tenant with optional filters and pagination.
func (s *AuditService) ListAuditEntries(ctx context.Context, tenantID ulid.ULID, filters repository.AuditFilters, offset, limit int) ([]*domain.AuditLog, int64, error) {
	return s.auditRepo.List(ctx, tenantID, filters, offset, limit)
}
