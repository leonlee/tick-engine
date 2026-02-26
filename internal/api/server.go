package api

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tickengine/tick-engine/internal/api/handler"
	customMiddleware "github.com/tickengine/tick-engine/internal/api/middleware"
	"github.com/tickengine/tick-engine/internal/repository"
	"github.com/tickengine/tick-engine/internal/service"
)

// Dependencies holds references to handlers, middleware, and repositories
// that are wired together when constructing the router.
type Dependencies struct {
	// Repositories
	TenantRepo customMiddleware.TenantRepository

	// Middleware
	RateLimiter *customMiddleware.RateLimitMiddleware

	// Handlers
	ScheduleHandler *handler.ScheduleHandler
	AuditHandler    *handler.AuditHandler
	QuotaHandler    *handler.QuotaHandler
	BatchHandler    *handler.BatchHandler

	// Readiness flag -- set to true after full initialization in main.go.
	Ready *atomic.Bool
}

// NewDependencies creates the full dependency graph from a database connection pool.
// Wires repositories -> services -> handlers following the three-layer architecture.
// The pool parameter should be the general pool (pools.General), not the lease pool.
// appPartitionCount is the number of application-level partitions for schedule assignment.
func NewDependencies(pool *pgxpool.Pool, appPartitionCount int) Dependencies {
	// Create repositories.
	tenantRepo := repository.NewTenantRepository(pool)
	scheduleRepo := repository.NewScheduleRepository(pool)
	auditRepo := repository.NewAuditRepository(pool)
	quotaRepo := repository.NewQuotaRepository()
	idempotencyRepo := repository.NewIdempotencyRepository(pool)

	// Create services.
	quotaService := service.NewQuotaService(pool, quotaRepo)
	auditService := service.NewAuditService(auditRepo)
	scheduleService := service.NewScheduleService(pool, scheduleRepo, auditRepo, quotaService, idempotencyRepo, appPartitionCount)

	// Create handlers.
	scheduleHandler := handler.NewScheduleHandler(scheduleService)
	auditHandler := handler.NewAuditHandler(auditService)
	quotaHandler := handler.NewQuotaHandler(quotaService)
	batchHandler := handler.NewBatchHandler(scheduleService)

	// Create middleware.
	rateLimiter := customMiddleware.NewRateLimiter(50.0, 10)

	return Dependencies{
		TenantRepo:      tenantRepo,
		RateLimiter:     rateLimiter,
		ScheduleHandler: scheduleHandler,
		AuditHandler:    auditHandler,
		QuotaHandler:    quotaHandler,
		BatchHandler:    batchHandler,
	}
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

	// Readiness probe endpoint (outside /v1, no tenant required).
	// Returns 200 only after all components are initialized; 503 during startup.
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if deps.Ready != nil && deps.Ready.Load() {
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]string{"status": "ready"}) //nolint:errcheck
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(map[string]string{"status": "not_ready"}) //nolint:errcheck
		}
	})

	// Tenant-scoped API routes.
	r.Route("/v1", func(r chi.Router) {
		r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
		r.Use(deps.RateLimiter.Handler)

		// Schedule endpoints.
		r.Route("/schedules", func(r chi.Router) {
			// Creation endpoints (separate per type -- per CONTEXT.md locked decision).
			r.Post("/cron", deps.ScheduleHandler.CreateCron)
			r.Post("/interval", deps.ScheduleHandler.CreateInterval)
			r.Post("/one-time", deps.ScheduleHandler.CreateOneTime)

			// Batch endpoint.
			r.Post("/batch", deps.BatchHandler.Handle)

			// List all schedules.
			r.Get("/", deps.ScheduleHandler.List)

			// Single schedule operations (unified path -- per CONTEXT.md locked decision).
			r.Route("/{id}", func(r chi.Router) {
				r.Get("/", deps.ScheduleHandler.Get)
				r.Patch("/", deps.ScheduleHandler.Update)
				r.Delete("/", deps.ScheduleHandler.Delete)

				// State transition action endpoints (per CONTEXT.md locked decision).
				r.Post("/pause", deps.ScheduleHandler.Pause)
				r.Post("/resume", deps.ScheduleHandler.Resume)
			})
		})

		// Audit endpoint (per CONTEXT.md locked decision).
		r.Get("/audit", deps.AuditHandler.List)

		// Quota introspection endpoint (per CONTEXT.md locked decision).
		r.Get("/quotas", deps.QuotaHandler.Get)
	})

	return r
}

// RegisterDeadLetterRoutes adds dead-letter API endpoints to an existing router.
// Called from main.go after the router is created because dead-letter handlers
// depend on the dispatch layer which is wired separately from the standard API
// dependency graph.
func RegisterDeadLetterRoutes(r chi.Router, dlHandler *handler.DeadLetterHandler, deps Dependencies) {
	r.Route("/v1/dead-letters", func(r chi.Router) {
		r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
		r.Use(deps.RateLimiter.Handler)

		r.Get("/", dlHandler.List)
		r.Post("/replay", dlHandler.BulkReplay)
		r.Route("/{id}", func(r chi.Router) {
			r.Get("/", dlHandler.GetByID)
			r.Post("/replay", dlHandler.Replay)
		})
	})
}

// RegisterHistoryRoutes adds history API endpoints to an existing router.
// Called from main.go after the router is created because history handlers
// depend on repositories wired separately from the standard API dependency graph.
func RegisterHistoryRoutes(r chi.Router, historyHandler *handler.HistoryHandler, deps Dependencies) {
	r.Route("/v1/history", func(r chi.Router) {
		r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
		r.Use(deps.RateLimiter.Handler)

		r.Get("/jobs", historyHandler.ListJobs)
		r.Route("/jobs/{jobId}", func(r chi.Router) {
			r.Get("/", historyHandler.GetJobDetail)
		})
	})
}
