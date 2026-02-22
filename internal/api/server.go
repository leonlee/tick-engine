package api

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	customMiddleware "github.com/tickengine/tick-engine/internal/api/middleware"
)

// Dependencies holds references to handlers, middleware, and repositories
// that are wired together when constructing the router. Handlers and
// service-layer fields will be populated in Plan 05.
type Dependencies struct {
	TenantRepo  customMiddleware.TenantRepository
	RateLimiter *customMiddleware.RateLimitMiddleware
}

// NewRouter creates a chi.Router with the full middleware stack and route groups.
// Middleware ordering follows chi best practices:
//  1. RealIP -- extract real IP from proxies
//  2. RequestID -- accept client X-Request-ID or generate one
//  3. Logger -- log request/response
//  4. Recoverer -- panic recovery
//  5. Timeout -- request timeout (30s)
//  6. ContentType -- enforce application/json on request bodies
//
// The /v1 route group additionally applies:
//  7. TenantRequired -- tenant validation and context injection
//  8. RateLimiter -- per-tenant token bucket QPS limiting
func NewRouter(deps Dependencies) chi.Router {
	r := chi.NewRouter()

	// Global middleware (order matters).
	r.Use(chiMiddleware.RealIP)
	r.Use(customMiddleware.RequestID)
	r.Use(chiMiddleware.Logger)
	r.Use(chiMiddleware.Recoverer)
	r.Use(chiMiddleware.Timeout(30 * time.Second))
	r.Use(customMiddleware.ContentType)

	// Health check endpoint (outside /v1, no tenant required).
	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"}) //nolint:errcheck
	})

	// Tenant-scoped API routes.
	r.Route("/v1", func(r chi.Router) {
		r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
		r.Use(deps.RateLimiter.Handler)

		// Routes registered by Plan 05 (schedule CRUD, audit, quotas).
	})

	return r
}
