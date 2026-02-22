package middleware

import (
	"context"
	"net/http"

	"github.com/oklog/ulid/v2"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/domain"
)

type tenantIDKey struct{}
type tenantKey struct{}

// TenantRepository is the interface required by TenantRequired middleware.
// Defined here to avoid a circular import with the repository package.
type TenantRepository interface {
	GetByID(ctx context.Context, id ulid.ULID) (*domain.Tenant, error)
}

// TenantRequired middleware extracts X-Tenant-ID from the request header,
// validates format (ULID), verifies the tenant exists and is active via
// the repository, and injects the tenant ID and full tenant into context.
//
// Returns 400 if header is missing, invalid format, or tenant not found/inactive.
func TenantRequired(repo TenantRepository) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw := r.Header.Get("X-Tenant-ID")
			if raw == "" {
				response.WriteProblem(w, response.BadRequest("X-Tenant-ID header is required"))
				return
			}

			tenantID, err := domain.ParseID(raw)
			if err != nil {
				response.WriteProblem(w, response.BadRequest("invalid tenant ID format"))
				return
			}

			tenant, err := repo.GetByID(r.Context(), tenantID)
			if err != nil {
				response.WriteProblem(w, response.BadRequest("tenant not found"))
				return
			}

			if tenant.State != domain.TenantStateActive {
				response.WriteProblem(w, response.BadRequest("tenant is not active"))
				return
			}

			ctx := context.WithValue(r.Context(), tenantIDKey{}, tenantID)
			ctx = context.WithValue(ctx, tenantKey{}, tenant)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// TenantIDFromContext extracts the tenant ID from context.
func TenantIDFromContext(ctx context.Context) ulid.ULID {
	id, _ := ctx.Value(tenantIDKey{}).(ulid.ULID)
	return id
}

// TenantFromContext extracts the full Tenant from context.
// Used by rate limiter to read quota configuration.
func TenantFromContext(ctx context.Context) *domain.Tenant {
	t, _ := ctx.Value(tenantKey{}).(*domain.Tenant)
	return t
}
