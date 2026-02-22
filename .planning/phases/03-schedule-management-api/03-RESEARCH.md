# Phase 3: Schedule Management API - Research

**Researched:** 2026-02-22
**Domain:** REST API design, HTTP routing, request validation, tenant isolation, rate limiting, cron parsing, DAG cycle detection, audit logging
**Confidence:** HIGH

## Summary

Phase 3 builds the control plane REST API for schedule CRUD operations on top of the Phase 1 foundation (schema, domain types, configuration, storage). The technology stack is straightforward and well-established: `go-chi/chi` v5 for HTTP routing (user-locked decision), `robfig/cron` v3 for cron expression parsing with timezone support, `go-playground/validator` v10 for struct-based request validation, and `golang.org/x/time/rate` for per-tenant token bucket rate limiting. The existing domain types (`ScheduleDefinition`, `ScheduleState`, `Tenant`, `AuditLog`) already define the core data structures; Phase 3 adds the HTTP transport, repository layer (pgx queries against the existing schema), service layer (business logic, quota enforcement, cycle detection), and the API handler layer.

The key complexity areas are: (1) DAG cycle detection at creation time -- a simple DFS with white-grey-black coloring, hand-rolled since the graph is small and in-memory; (2) per-tenant quota enforcement requiring atomic count checks within transactions; (3) idempotency key support for schedule creation via a simple DB-backed cache table; and (4) audit log insertion as a transactional side-effect of every mutation. The existing schema covers most needs but requires a new migration to add `depends_on` (JSONB array of schedule IDs) and `labels` (JSONB map) columns to `schedule_definitions`, plus an `idempotency_keys` table for creation deduplication.

**Primary recommendation:** Use chi + standard middleware stack, build a clean three-layer architecture (handler -> service -> repository), and keep DAG cycle detection as a simple in-process algorithm. Do not over-engineer rate limiting -- `x/time/rate` with a per-tenant map of limiters covers the token bucket requirement.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Tenant identification via `X-Tenant-ID` request header (not URL path)
- URL path-prefix versioning: `/v1/schedules`, `/v1/audit`, etc.
- HTTP framework: `net/http` + `chi` router
- Pagination: offset/limit (`?offset=20&limit=10`) across all list endpoints
- Response format: JSON envelope pattern `{"data": {...}, "meta": {...}}`
- JSON only (`application/json`) for all request/response bodies
- ULIDs used directly as external IDs (no prefix wrapping)
- State transitions via action endpoints: `POST /v1/schedules/{id}/pause`, `/resume`
- Request IDs: accept client `X-Request-ID` header, server generates if missing
- Idempotency-Key header supported for schedule creation (client retries return original response)
- Separate creation endpoints per type: `POST /v1/schedules/cron`, `/v1/schedules/interval`, `/v1/schedules/one-time`
- Read/update/delete on unified path: `GET/PATCH/DELETE /v1/schedules/{id}`
- Timezone is a required field on every schedule (IANA timezone string, e.g., "America/Chicago")
- DAG dependencies declared inline: `{"depends_on": ["schedule_id_1", "schedule_id_2"]}`
- Labels map for arbitrary user metadata: `{"labels": {"env": "prod", "team": "billing"}}`
- Interval schedules require explicit `start_at` field (no implicit "now" default)
- Optional `end_at` field on all schedule types for expiration
- Payload is an opaque JSON blob passed through to executors: `{"payload": {...}}`
- Misfire policy is per-schedule and required at creation time
- Retry/timeout config defined on the schedule: `max_retries`, `timeout`, `backoff`
- One-time schedules auto-archive to "archived" status after firing (excluded from active queries by default)
- Batch endpoints supported: `POST /v1/schedules/batch` for bulk create/delete (all-or-nothing transactional)
- Cron creation response includes next N computed fire times for verification
- Error responses follow RFC 7807 Problem Details format
- Validation errors include field-level detail: `{"errors": [{"field": "cron_expr", "message": "..."}]}`
- Quota info in response headers on every request: `X-Quota-Limit`, `X-Quota-Remaining`, `X-Quota-Reset`
- Dedicated quota introspection endpoint: `GET /v1/quotas`
- Cross-tenant access returns 404 Not Found (no information leak)
- QPS rate limiting uses token bucket algorithm
- 429 responses always include `Retry-After` header
- DAG cycle detection errors include the specific cycle path: "Cycle detected: A -> B -> C -> A"
- Batch operations are all-or-nothing (entire batch fails if any item fails)
- Dedicated audit endpoint with filters: `GET /v1/audit?schedule_id=X&action=create&from=...&to=...`
- Full before/after diff stored on each audit entry (previous state + new state for updates)
- Actor field on every audit entry (API key ID, user ID, or "system")
- System-initiated changes logged with `actor="system"` (e.g., auto-archive)
- Source IP and request_id included on each audit entry
- Pagination: offset/limit (consistent with other endpoints) for audit
- Retention: global default with per-tenant override capability for audit
- Immutable during retention window, auto-purged after retention period expires

### Claude's Discretion
- Exact chi middleware stack ordering
- Database query optimization and indexing strategy
- Internal error handling and logging patterns
- Exact quota enforcement implementation details (token bucket internals)
- Audit log cleanup/purge job implementation
- Request validation library choice
- Test structure and organization

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| SCHED-01 | User can create cron schedules with standard 5/6-field expressions | `robfig/cron` v3 Parser with configurable field support (5 or 6 fields); `Schedule.Next()` for computing fire times |
| SCHED-02 | User can create one-time delayed tasks at a specific future time | Separate `POST /v1/schedules/one-time` endpoint; `start_at` is the fire time; auto-archive after firing |
| SCHED-03 | User can create fixed-interval schedules (every N seconds/minutes/hours) | Separate `POST /v1/schedules/interval` endpoint; `interval_ms` + required `start_at`; compute next fire time via simple addition |
| SCHED-05 | User can create, read, update, pause, resume, and delete schedules via API | Full CRUD via chi routes; pause/resume as action endpoints; PATCH for updates; soft-delete |
| SCHED-07 | User can create schedules dynamically at runtime via API | The REST API itself satisfies this -- schedules created via HTTP POST at any time |
| TENT-01 | Each tenant's schedules, jobs, and runs are logically isolated | `X-Tenant-ID` header middleware; all queries filter by `tenant_id`; cross-tenant returns 404 |
| TENT-02 | Per-tenant quotas limit schedules, concurrent jobs, and QPS | Tenant config JSONB stores quota limits; service layer enforces; `x/time/rate` for QPS; quota headers on responses |
| DEPS-02 | System validates DAG at definition time and rejects cycles | DFS cycle detection on `depends_on` graph; error includes cycle path |
| OBSV-04 | Immutable audit log records all schedule changes and manual interventions | Audit log insert within same transaction as mutation; existing `audit_log` table with trigger protection |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| [go-chi/chi](https://github.com/go-chi/chi) | v5.2.x | HTTP router and middleware | User-locked decision; lightweight, stdlib-compatible, composable middleware, URL params via `chi.URLParam()` |
| [robfig/cron](https://github.com/robfig/cron) | v3.0.1 | Cron expression parsing and next-fire-time computation | De facto Go cron parser; `Schedule` interface with `Next(time.Time)` method; `CRON_TZ` timezone support; configurable 5/6/7-field parsing |
| [go-playground/validator](https://github.com/go-playground/validator) | v10.28+ | Struct-based request validation | Most popular Go validation library; tag-based rules; custom validators; thread-safe singleton |
| [golang.org/x/time/rate](https://pkg.go.dev/golang.org/x/time/rate) | latest | Token bucket rate limiting | Stdlib-adjacent; implements token bucket (user-locked algorithm choice); `rate.NewLimiter(r, b)` with `Allow()` / `Reserve()` |
| [jackc/pgx](https://github.com/jackc/pgx) | v5.8.x | Database queries (already in go.mod) | Already used in Phase 1; pgxpool for connection pooling; transaction support |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| [go-chi/chi/v5/middleware](https://pkg.go.dev/github.com/go-chi/chi/v5/middleware) | (included) | Built-in middleware: RequestID, RealIP, Logger, Recoverer, Timeout | Every HTTP request pipeline |
| encoding/json (stdlib) | - | JSON marshaling/unmarshaling | Request/response body encoding; already used throughout domain layer |
| net/http (stdlib) | - | HTTP server | Base HTTP server; chi is a `http.Handler` |
| context (stdlib) | - | Request-scoped values (tenant ID, request ID) | Pass tenant context through middleware chain |
| time (stdlib) | - | Timezone loading via `time.LoadLocation()` | Validate IANA timezone strings on schedule creation |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| go-playground/validator | Custom validation functions | Validator provides 200+ built-in rules and custom validator registration; hand-rolling is more code for less coverage |
| x/time/rate | go-chi/httprate | httprate uses sliding window counter (not token bucket); user locked decision requires token bucket algorithm |
| robfig/cron | adhocore/gronx | gronx is lighter but robfig/cron is the ecosystem standard with 13K+ stars, battle-tested timezone handling, and cleaner `Schedule.Next()` API |
| Hand-rolled RFC 7807 | moogar0880/problems or similar | RFC 7807 is simple enough (5 fields) that a struct + JSON marshal is cleaner than a dependency; no library needed |

**Installation:**
```bash
go get github.com/go-chi/chi/v5
go get github.com/robfig/cron/v3
go get github.com/go-playground/validator/v10
go get golang.org/x/time/rate
```

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── api/                       # HTTP transport layer (NEW)
│   ├── server.go              # HTTP server setup, chi router, middleware stack
│   ├── middleware/             # Custom middleware
│   │   ├── tenant.go          # X-Tenant-ID extraction + context injection
│   │   ├── request_id.go      # X-Request-ID accept/generate
│   │   ├── rate_limit.go      # Per-tenant token bucket QPS limiter
│   │   └── content_type.go    # Enforce application/json
│   ├── handler/               # HTTP handlers (thin -- delegate to service)
│   │   ├── schedule.go        # Schedule CRUD + action endpoints
│   │   ├── audit.go           # Audit log query endpoint
│   │   ├── quota.go           # Quota introspection endpoint
│   │   └── batch.go           # Batch create/delete endpoint
│   ├── request/               # Request DTOs and validation
│   │   ├── schedule.go        # CreateCronRequest, CreateIntervalRequest, etc.
│   │   └── validation.go      # Validator singleton + custom rules
│   └── response/              # Response DTOs and helpers
│       ├── envelope.go        # JSON envelope {"data": ..., "meta": ...}
│       ├── problem.go         # RFC 7807 Problem Details
│       └── pagination.go      # Offset/limit meta
├── service/                   # Business logic layer (NEW)
│   ├── schedule.go            # Schedule CRUD orchestration, quota checks, audit
│   ├── audit.go               # Audit log query service
│   ├── quota.go               # Quota enforcement logic
│   └── dag.go                 # DAG cycle detection
├── repository/                # Data access layer (NEW)
│   ├── schedule.go            # Schedule definition + state CRUD queries
│   ├── tenant.go              # Tenant lookup + config queries
│   ├── audit.go               # Audit log insert + query
│   ├── quota.go               # Count queries for quota enforcement
│   └── idempotency.go         # Idempotency key store
├── domain/                    # (EXISTS from Phase 1)
├── config/                    # (EXISTS from Phase 1)
├── storage/                   # (EXISTS from Phase 1)
├── cluster/                   # (EXISTS from Phase 2)
└── partition/                 # (EXISTS from Phase 2)
```

### Pattern 1: Three-Layer Architecture (Handler -> Service -> Repository)
**What:** Thin HTTP handlers decode requests and encode responses. Service layer contains business logic (validation, quota checks, cycle detection, audit logging). Repository layer executes SQL queries.
**When to use:** Every API endpoint follows this pattern.
**Example:**
```go
// internal/api/handler/schedule.go
func (h *ScheduleHandler) CreateCron(w http.ResponseWriter, r *http.Request) {
    var req request.CreateCronRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        response.WriteProblem(w, response.BadRequest("invalid JSON body"))
        return
    }
    if errs := h.validator.Validate(req); errs != nil {
        response.WriteValidationErrors(w, errs)
        return
    }
    tenantID := middleware.TenantIDFromContext(r.Context())
    result, err := h.service.CreateCronSchedule(r.Context(), tenantID, req)
    if err != nil {
        response.WriteServiceError(w, err)
        return
    }
    response.WriteJSON(w, http.StatusCreated, result)
}

// internal/service/schedule.go
func (s *ScheduleService) CreateCronSchedule(ctx context.Context, tenantID ulid.ULID, req request.CreateCronRequest) (*ScheduleResponse, error) {
    // 1. Validate cron expression
    sched, err := s.cronParser.Parse(req.CronExpr)
    if err != nil {
        return nil, &ValidationError{Field: "cron_expr", Message: err.Error()}
    }
    // 2. Check quota
    if err := s.quotaService.CheckScheduleQuota(ctx, tenantID); err != nil {
        return nil, err
    }
    // 3. Validate timezone
    loc, err := time.LoadLocation(req.Timezone)
    if err != nil {
        return nil, &ValidationError{Field: "timezone", Message: "invalid IANA timezone"}
    }
    // 4. Check DAG cycles if depends_on is set
    if len(req.DependsOn) > 0 {
        if err := s.dagValidator.ValidateNoCycles(ctx, tenantID, newScheduleID, req.DependsOn); err != nil {
            return nil, err
        }
    }
    // 5. Compute next N fire times for response
    nextTimes := computeNextFireTimes(sched, loc, 5)
    // 6. Create in DB (schedule_definition + schedule_state + audit_log in one tx)
    def, err := s.repo.CreateScheduleInTx(ctx, tenantID, ...)
    if err != nil {
        return nil, err
    }
    return &ScheduleResponse{Definition: def, NextFireTimes: nextTimes}, nil
}
```

### Pattern 2: Tenant Context Middleware
**What:** A chi middleware extracts `X-Tenant-ID` from the request header, validates it (ULID format + tenant exists + tenant active), and injects it into `context.Context`. All downstream handlers and services read tenant ID from context.
**When to use:** Every API route that requires tenant isolation.
**Example:**
```go
// internal/api/middleware/tenant.go
type contextKey string
const tenantIDKey contextKey = "tenant_id"

func TenantRequired(tenantRepo repository.TenantRepository) func(http.Handler) http.Handler {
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
            // Verify tenant exists and is active
            tenant, err := tenantRepo.GetByID(r.Context(), tenantID)
            if err != nil || tenant.State != domain.TenantStateActive {
                response.WriteProblem(w, response.Forbidden("tenant not found or inactive"))
                return
            }
            ctx := context.WithValue(r.Context(), tenantIDKey, tenantID)
            next.ServeHTTP(w, r.WithContext(ctx))
        })
    }
}

func TenantIDFromContext(ctx context.Context) ulid.ULID {
    return ctx.Value(tenantIDKey).(ulid.ULID)
}
```

### Pattern 3: RFC 7807 Problem Details Response
**What:** All error responses use a consistent RFC 7807 structure. No external library needed -- a simple struct with JSON tags.
**When to use:** Every error response.
**Example:**
```go
// internal/api/response/problem.go
type ProblemDetail struct {
    Type     string              `json:"type"`
    Title    string              `json:"title"`
    Status   int                 `json:"status"`
    Detail   string              `json:"detail,omitempty"`
    Instance string              `json:"instance,omitempty"`
    Errors   []FieldError        `json:"errors,omitempty"` // Extension for validation
}

type FieldError struct {
    Field   string `json:"field"`
    Message string `json:"message"`
}

func WriteProblem(w http.ResponseWriter, p ProblemDetail) {
    w.Header().Set("Content-Type", "application/problem+json")
    w.WriteHeader(p.Status)
    json.NewEncoder(w).Encode(p)
}

func NotFound(detail string) ProblemDetail {
    return ProblemDetail{
        Type:   "about:blank",
        Title:  "Not Found",
        Status: http.StatusNotFound,
        Detail: detail,
    }
}

func QuotaExceeded(detail string, retryAfter int) ProblemDetail {
    return ProblemDetail{
        Type:   "/problems/quota-exceeded",
        Title:  "Quota Exceeded",
        Status: http.StatusTooManyRequests,
        Detail: detail,
    }
}
```

### Pattern 4: JSON Envelope Response
**What:** All successful responses use `{"data": ..., "meta": ...}` envelope. The `meta` object carries pagination info and quota headers.
**When to use:** Every successful response.
**Example:**
```go
// internal/api/response/envelope.go
type Envelope struct {
    Data interface{} `json:"data"`
    Meta *Meta       `json:"meta,omitempty"`
}

type Meta struct {
    Total  *int64 `json:"total,omitempty"`
    Offset *int   `json:"offset,omitempty"`
    Limit  *int   `json:"limit,omitempty"`
}

func WriteJSON(w http.ResponseWriter, status int, data interface{}) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(status)
    json.NewEncoder(w).Encode(Envelope{Data: data})
}

func WriteList(w http.ResponseWriter, status int, data interface{}, total int64, offset, limit int) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(status)
    json.NewEncoder(w).Encode(Envelope{
        Data: data,
        Meta: &Meta{Total: &total, Offset: &offset, Limit: &limit},
    })
}
```

### Pattern 5: Transactional Mutations with Audit Logging
**What:** Every schedule mutation (create, update, delete, pause, resume) runs inside a single database transaction that also inserts the audit log entry. This guarantees the audit trail is never out of sync with the actual data.
**When to use:** Every write operation.
**Example:**
```go
// internal/repository/schedule.go
func (r *ScheduleRepo) CreateScheduleInTx(ctx context.Context, def *domain.ScheduleDefinition, state *domain.ScheduleState, auditEntry *domain.AuditLog) error {
    tx, err := r.pool.Begin(ctx)
    if err != nil {
        return fmt.Errorf("begin tx: %w", err)
    }
    defer tx.Rollback(ctx)

    // Insert schedule_definition
    _, err = tx.Exec(ctx, `INSERT INTO schedule_definitions (...) VALUES (...)`, ...)
    if err != nil {
        return fmt.Errorf("insert definition: %w", err)
    }
    // Insert schedule_state
    _, err = tx.Exec(ctx, `INSERT INTO schedule_states (...) VALUES (...)`, ...)
    if err != nil {
        return fmt.Errorf("insert state: %w", err)
    }
    // Insert audit_log entry
    _, err = tx.Exec(ctx, `INSERT INTO audit_log (...) VALUES (...)`, ...)
    if err != nil {
        return fmt.Errorf("insert audit: %w", err)
    }

    return tx.Commit(ctx)
}
```

### Pattern 6: Per-Tenant Token Bucket Rate Limiting
**What:** A map of `*rate.Limiter` keyed by tenant ID. Each tenant gets its own token bucket with configurable rate and burst size from tenant config. The middleware checks `limiter.Allow()` before forwarding the request.
**When to use:** Applied as chi middleware to all API routes.
**Example:**
```go
// internal/api/middleware/rate_limit.go
type RateLimitMiddleware struct {
    mu       sync.RWMutex
    limiters map[ulid.ULID]*rate.Limiter
    repo     repository.TenantRepository
    defaultQPS   float64
    defaultBurst int
}

func (rl *RateLimitMiddleware) Handler(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        tenantID := TenantIDFromContext(r.Context())
        limiter := rl.getLimiter(tenantID)
        if !limiter.Allow() {
            w.Header().Set("Retry-After", "1")
            response.WriteProblem(w, response.TooManyRequests("QPS quota exceeded"))
            return
        }
        next.ServeHTTP(w, r)
    })
}

func (rl *RateLimitMiddleware) getLimiter(tenantID ulid.ULID) *rate.Limiter {
    rl.mu.RLock()
    l, ok := rl.limiters[tenantID]
    rl.mu.RUnlock()
    if ok {
        return l
    }
    rl.mu.Lock()
    defer rl.mu.Unlock()
    // Double-check after write lock
    if l, ok := rl.limiters[tenantID]; ok {
        return l
    }
    l = rate.NewLimiter(rate.Limit(rl.defaultQPS), rl.defaultBurst)
    rl.limiters[tenantID] = l
    return l
}
```

### Pattern 7: DAG Cycle Detection (DFS White-Grey-Black)
**What:** When a schedule declares `depends_on`, the service loads all existing `depends_on` edges for the tenant, adds the proposed edges, and runs DFS to detect cycles. If a cycle is found, the error message includes the cycle path.
**When to use:** Schedule creation and update when `depends_on` is set.
**Example:**
```go
// internal/service/dag.go
type CycleError struct {
    Path []string // e.g., ["A", "B", "C", "A"]
}

func (e *CycleError) Error() string {
    return fmt.Sprintf("Cycle detected: %s", strings.Join(e.Path, " -> "))
}

func DetectCycle(graph map[string][]string, newNodeID string, newEdges []string) error {
    // Add proposed edges to graph
    graph[newNodeID] = newEdges

    white := make(map[string]bool) // unvisited
    grey := make(map[string]bool)  // in current DFS path
    black := make(map[string]bool) // fully explored

    for node := range graph {
        white[node] = true
    }

    var path []string
    var dfs func(node string) bool
    dfs = func(node string) bool {
        white[node] = false
        grey[node] = true
        path = append(path, node)

        for _, neighbor := range graph[node] {
            if grey[neighbor] {
                // Found cycle -- extract path from neighbor to current
                cycleStart := 0
                for i, n := range path {
                    if n == neighbor {
                        cycleStart = i
                        break
                    }
                }
                cyclePath := append(path[cycleStart:], neighbor)
                return true // cycle found
            }
            if white[neighbor] {
                if dfs(neighbor) {
                    return true
                }
            }
        }

        path = path[:len(path)-1]
        grey[node] = false
        black[node] = true
        return false
    }

    for node := range white {
        if white[node] {
            if dfs(node) {
                return &CycleError{Path: extractCyclePath(path)}
            }
        }
    }
    return nil
}
```

### Pattern 8: Chi Router Setup with Middleware Stack
**What:** The recommended chi middleware ordering and route registration.
**When to use:** Server initialization.
**Example:**
```go
// internal/api/server.go
func NewRouter(deps Dependencies) chi.Router {
    r := chi.NewRouter()

    // Global middleware (order matters)
    r.Use(middleware.RequestID)           // 1. Generate/accept X-Request-ID
    r.Use(middleware.RealIP)             // 2. Extract real IP from proxies
    r.Use(middleware.Logger)             // 3. Log request/response
    r.Use(middleware.Recoverer)          // 4. Panic recovery
    r.Use(middleware.Timeout(30 * time.Second)) // 5. Request timeout
    r.Use(customMiddleware.ContentType)  // 6. Enforce application/json

    // Tenant-scoped routes
    r.Route("/v1", func(r chi.Router) {
        r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
        r.Use(deps.RateLimiter.Handler)

        // Schedule endpoints
        r.Route("/schedules", func(r chi.Router) {
            r.Post("/cron", deps.ScheduleHandler.CreateCron)
            r.Post("/interval", deps.ScheduleHandler.CreateInterval)
            r.Post("/one-time", deps.ScheduleHandler.CreateOneTime)
            r.Post("/batch", deps.BatchHandler.BatchCreate)
            r.Get("/", deps.ScheduleHandler.List)
            r.Route("/{id}", func(r chi.Router) {
                r.Get("/", deps.ScheduleHandler.Get)
                r.Patch("/", deps.ScheduleHandler.Update)
                r.Delete("/", deps.ScheduleHandler.Delete)
                r.Post("/pause", deps.ScheduleHandler.Pause)
                r.Post("/resume", deps.ScheduleHandler.Resume)
            })
        })

        // Audit endpoint
        r.Get("/audit", deps.AuditHandler.List)

        // Quota endpoint
        r.Get("/quotas", deps.QuotaHandler.Get)
    })

    return r
}
```

### Anti-Patterns to Avoid
- **Business logic in handlers:** Handlers should only decode requests and encode responses. Quota checks, cycle detection, audit logging all belong in the service layer.
- **Missing tenant filter on queries:** Every SQL query MUST include `WHERE tenant_id = $1`. A missing tenant filter is a data leak vulnerability. The repository layer should accept `tenantID` as a required parameter on every method.
- **Separate transactions for data + audit:** If the schedule insert succeeds but the audit insert fails (or vice versa), you have inconsistency. Always use a single transaction.
- **Returning 403 for cross-tenant access:** User locked decision says return 404 (not 403) to prevent tenant enumeration. Never reveal that a resource exists but belongs to another tenant.
- **Blocking rate limiter:** Use `limiter.Allow()` (non-blocking) not `limiter.Wait()`. A blocked request consumes a goroutine. Return 429 immediately.
- **Parsing cron expressions without timezone:** Always parse and compute next fire times in the schedule's configured timezone using `time.LoadLocation()`. Never use `time.UTC` as default.

## Schema Changes Required

Phase 3 needs a new migration to extend the existing Phase 1 schema:

```sql
-- New columns on schedule_definitions
ALTER TABLE schedule_definitions ADD COLUMN depends_on JSONB DEFAULT '[]';
ALTER TABLE schedule_definitions ADD COLUMN labels JSONB DEFAULT '{}';

-- Idempotency key store for creation deduplication
CREATE TABLE idempotency_keys (
    key          TEXT         NOT NULL PRIMARY KEY,
    tenant_id    TEXT         NOT NULL REFERENCES tenants(tenant_id),
    response     JSONB        NOT NULL,
    status_code  INT          NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at   TIMESTAMPTZ  NOT NULL
);
CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys (expires_at);

-- Additional audit log columns for richer entries
ALTER TABLE audit_log ADD COLUMN source_ip TEXT;
ALTER TABLE audit_log ADD COLUMN request_id TEXT;
ALTER TABLE audit_log ADD COLUMN old_value JSONB;
ALTER TABLE audit_log ADD COLUMN new_value JSONB;

-- Index for audit log action filtering
CREATE INDEX idx_audit_log_tenant_action ON audit_log (tenant_id, action, created_at);
```

**Note on `depends_on`:** The CONTEXT.md specifies DAG dependencies declared inline as `{"depends_on": ["schedule_id_1", "schedule_id_2"]}`. Storing as a JSONB array on `schedule_definitions` keeps the relationship simple for Phase 3 (definition-time validation only). Phase 8 (DAG Dependency Resolution) handles runtime resolution with separate `dependencies` / `dependency_states` tables.

**Note on audit log:** The existing `audit_log` table from Phase 1 has `old_state` and `new_state` TEXT columns. The CONTEXT.md specifies "full before/after diff" which requires storing the full entity state as JSONB (`old_value`, `new_value`). Also needs `source_ip` and `request_id` per the locked decisions. The existing `old_state`/`new_state` columns can remain for quick state-change queries; `old_value`/`new_value` provide the full diff.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Cron expression parsing | Custom cron parser | `robfig/cron` v3 `Parser.Parse()` | 5/6/7-field support, timezone via CRON_TZ, handles edge cases (leap years, DST), `Schedule.Next()` for fire times |
| HTTP routing | Custom mux/router | `go-chi/chi` v5 | URL params, middleware chaining, sub-routers, context integration; user locked decision |
| Request validation | Manual field checking | `go-playground/validator` v10 | 200+ built-in rules, custom validators, field-level error reporting, thread-safe |
| Token bucket rate limiting | Custom rate limiter | `golang.org/x/time/rate` | Proven implementation, handles bursts correctly, `Allow()` / `Reserve()` / `Wait()` API |
| ULID generation | Custom ID logic | `oklog/ulid` v2 (already in project) | Already used in Phase 1; `ulid.Make()` thread-safe |
| Connection pooling | Custom pool | `pgxpool` (already in project) | Already used in Phase 1; health checks, idle management |
| IANA timezone validation | Custom timezone list | `time.LoadLocation()` from stdlib | Uses system's IANA tz database; returns error for invalid timezone names |

**Key insight:** The only non-trivial algorithm in Phase 3 is DAG cycle detection, which is straightforward DFS (20-30 lines of code). Everything else is wiring standard libraries together with clear data flow patterns.

## Common Pitfalls

### Pitfall 1: Missing Tenant Filter in SQL Queries
**What goes wrong:** A query like `SELECT * FROM schedule_definitions WHERE schedule_id = $1` returns another tenant's schedule if the ULID happens to match. Cross-tenant data leak.
**Why it happens:** Developer forgets to add `AND tenant_id = $2` because the handler already validated the tenant exists.
**How to avoid:** Repository interface methods MUST accept `tenantID` as a required first parameter. Every SQL query includes `AND tenant_id = $1`. Code review checklist item.
**Warning signs:** Tests that pass with a single tenant but fail with multiple tenants; a tenant seeing unexpected schedule IDs.

### Pitfall 2: Cron Next-Fire-Time Computed in Wrong Timezone
**What goes wrong:** A schedule configured with `timezone: "America/New_York"` computes next fire times in UTC, leading to incorrect timing for the user.
**Why it happens:** Using `time.Now()` (local/UTC) instead of loading the schedule's configured timezone.
**How to avoid:** Always call `time.LoadLocation(schedule.Timezone)` and use the resulting `*time.Location` when calling `sched.Next(time.Now().In(loc))`. The `robfig/cron` parser also supports `CRON_TZ=` prefix but the code should explicitly handle location.
**Warning signs:** Fire times that are offset by the timezone difference from UTC; DST transitions causing unexpected behavior.

### Pitfall 3: Race Condition in Quota Enforcement
**What goes wrong:** Two concurrent requests both check the schedule count (e.g., 99/100), both pass the quota check, both create a schedule, resulting in 101 schedules.
**Why it happens:** TOCTOU (time-of-check-time-of-use) gap between counting schedules and inserting a new one.
**How to avoid:** Use a `SELECT COUNT(*) ... FOR UPDATE` inside the same transaction as the INSERT. Or use an advisory lock per tenant. The count check and insert must be atomic.
**Warning signs:** Schedule counts exceeding configured quota limits.

### Pitfall 4: Idempotency Key Without Proper Locking
**What goes wrong:** Two concurrent requests with the same `Idempotency-Key` header both miss the cache lookup and both execute the operation, creating duplicate schedules.
**Why it happens:** Read-then-write race on the idempotency_keys table.
**How to avoid:** Use `INSERT INTO idempotency_keys ... ON CONFLICT (key) DO NOTHING` and check the affected row count. If 0 rows inserted, the key already exists -- return the stored response. If 1 row inserted, you "own" the key and can proceed with the operation.
**Warning signs:** Duplicate schedules with different IDs for the same idempotency key.

### Pitfall 5: Batch Operations Partially Succeeding
**What goes wrong:** In a batch create of 5 schedules, #3 fails validation, but #1 and #2 have already been inserted. The response says "failed" but data is partially written.
**Why it happens:** Not wrapping the entire batch in a single transaction.
**How to avoid:** Validate all items before starting the transaction. Then execute all inserts in one transaction. Any error rolls back the entire batch. User locked decision: "all-or-nothing transactional."
**Warning signs:** Batch endpoint returns error but some items exist in the database.

### Pitfall 6: DAG Cycle Detection Missing Transitive Dependencies
**What goes wrong:** Schedule A depends on B, B depends on C. User creates schedule D depending on C and A. No immediate cycle, but the full graph must be checked -- if someone later adds C -> D, a cycle exists.
**Why it happens:** Only checking direct dependencies (depth 1) instead of the full transitive graph.
**How to avoid:** Load ALL `depends_on` edges for the tenant, build the complete adjacency list, add the proposed edges, and run full DFS cycle detection. The graph is typically small (hundreds of schedules at most per tenant) so this is efficient.
**Warning signs:** Cycle errors not detected at creation time; materialization loops detected at runtime in Phase 4.

### Pitfall 7: Audit Log Metadata Not Capturing Full State
**What goes wrong:** Audit log records `action: "updated"` but doesn't capture what changed, making the audit trail useless for debugging.
**Why it happens:** Only storing the action and new state, not the before/after diff.
**How to avoid:** Before mutation, read the current entity state and serialize it as `old_value` (JSONB). After mutation, serialize the new state as `new_value`. Store both in the audit entry. This satisfies the user decision for "full before/after diff."
**Warning signs:** Audit entries that show something changed but not what changed.

## Code Examples

### Cron Expression Parsing with Next N Fire Times
```go
// Source: robfig/cron v3 API (https://pkg.go.dev/github.com/robfig/cron/v3)
import "github.com/robfig/cron/v3"

// Parser supporting standard 5-field and optional 6-field (with seconds)
var cronParser = cron.NewParser(
    cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

func validateAndComputeNextTimes(expr string, tz string, count int) ([]time.Time, error) {
    loc, err := time.LoadLocation(tz)
    if err != nil {
        return nil, fmt.Errorf("invalid timezone %q: %w", tz, err)
    }
    sched, err := cronParser.Parse(expr)
    if err != nil {
        return nil, fmt.Errorf("invalid cron expression: %w", err)
    }

    times := make([]time.Time, 0, count)
    t := time.Now().In(loc)
    for i := 0; i < count; i++ {
        t = sched.Next(t)
        if t.IsZero() {
            break
        }
        times = append(times, t)
    }
    return times, nil
}
```

### Idempotency Key Implementation
```go
// internal/repository/idempotency.go
func (r *IdempotencyRepo) TryAcquire(ctx context.Context, key string, tenantID ulid.ULID, ttl time.Duration) (bool, *StoredResponse, error) {
    // Attempt to insert the key. ON CONFLICT means key already exists.
    var resp StoredResponse
    err := r.pool.QueryRow(ctx, `
        INSERT INTO idempotency_keys (key, tenant_id, response, status_code, expires_at)
        VALUES ($1, $2, '{}'::jsonb, 0, $3)
        ON CONFLICT (key) DO UPDATE SET key = idempotency_keys.key
        RETURNING response, status_code, (xmax = 0) AS inserted
    `, key, tenantID.String(), time.Now().Add(ttl)).Scan(&resp.Body, &resp.StatusCode, &resp.IsNew)
    if err != nil {
        return false, nil, err
    }
    if !resp.IsNew {
        // Key existed -- return stored response
        return false, &resp, nil
    }
    // Key is new -- caller should proceed with operation, then call Store()
    return true, nil, nil
}

func (r *IdempotencyRepo) Store(ctx context.Context, key string, response json.RawMessage, statusCode int) error {
    _, err := r.pool.Exec(ctx, `
        UPDATE idempotency_keys SET response = $1, status_code = $2 WHERE key = $3
    `, response, statusCode, key)
    return err
}
```

### Quota Enforcement with Atomic Check
```go
// internal/service/quota.go
type QuotaLimits struct {
    MaxSchedules    int
    MaxConcurrent   int
    QPSLimit        float64
    QPSBurst        int
}

func (s *QuotaService) CheckScheduleQuota(ctx context.Context, tx pgx.Tx, tenantID ulid.ULID) error {
    limits, err := s.getQuotaLimits(ctx, tenantID)
    if err != nil {
        return err
    }
    // Atomic count within transaction (FOR UPDATE prevents concurrent inserts)
    var count int
    err = tx.QueryRow(ctx, `
        SELECT COUNT(*)
        FROM schedule_definitions
        WHERE tenant_id = $1 AND deleted_at IS NULL
        FOR UPDATE OF schedule_definitions
    `, tenantID.String()).Scan(&count)
    if err != nil {
        return err
    }
    if count >= limits.MaxSchedules {
        return &QuotaExceededError{
            Resource: "schedules",
            Limit:    limits.MaxSchedules,
            Current:  count,
        }
    }
    return nil
}
```

### Request Validation with go-playground/validator
```go
// internal/api/request/schedule.go
type CreateCronRequest struct {
    CronExpr      string            `json:"cron_expr" validate:"required"`
    Timezone      string            `json:"timezone" validate:"required,iana_tz"`
    HandlerRef    string            `json:"handler_ref" validate:"required,min=1,max=255"`
    MisfirePolicy string            `json:"misfire_policy" validate:"required,oneof=skip fire_now catch_up next_only clamp"`
    Payload       json.RawMessage   `json:"payload"`
    Labels        map[string]string `json:"labels"`
    DependsOn     []string          `json:"depends_on" validate:"dive,ulid"`
    EndAt         *time.Time        `json:"end_at" validate:"omitempty,gtfield=StartAt"`
    MaxRetries    *int              `json:"max_retries" validate:"omitempty,min=0,max=100"`
    Timeout       *int64            `json:"timeout" validate:"omitempty,min=1000"`
    Backoff       *BackoffConfig    `json:"backoff"`
}

// internal/api/request/validation.go
func NewValidator() *validator.Validate {
    v := validator.New(validator.WithRequiredStructEnabled())
    v.RegisterValidation("iana_tz", validateIANATimezone)
    v.RegisterValidation("ulid", validateULID)
    return v
}

func validateIANATimezone(fl validator.FieldLevel) bool {
    _, err := time.LoadLocation(fl.Field().String())
    return err == nil
}

func validateULID(fl validator.FieldLevel) bool {
    _, err := ulid.Parse(fl.Field().String())
    return err == nil
}
```

## Domain Model Additions

Phase 3 needs to extend the existing `ScheduleDefinition` domain struct:

```go
// Additions to internal/domain/schedule.go
type ScheduleDefinition struct {
    // ... existing fields from Phase 1 ...
    DependsOn []ulid.ULID          // NEW: DAG dependency schedule IDs
    Labels    map[string]string     // NEW: arbitrary user metadata
}
```

And add a new "archived" state for one-time schedules:

```go
// Addition to internal/domain/schedule_state.go
const ScheduleStateArchived State = "archived"

// Updated transitions
var ScheduleStateTransitions = map[State][]State{
    ScheduleStateActive:   {ScheduleStatePaused, ScheduleStateDisabled, ScheduleStateDeleted, ScheduleStateArchived},
    ScheduleStatePaused:   {ScheduleStateActive, ScheduleStateDisabled, ScheduleStateDeleted},
    ScheduleStateDisabled: {ScheduleStateDeleted},
    ScheduleStateDeleted:  {ScheduleStateActive},
    ScheduleStateArchived: {}, // Terminal -- one-time schedules after firing
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `chi/v4` (context based) | `chi/v5` (Go modules, generic middleware) | v5.0.0 (2021) | Import path changed to `chi/v5`; same API |
| `robfig/cron` v2 | `robfig/cron` v3 | v3.0.0 (2019) | Go modules; `CRON_TZ` timezone; Job interceptors; no global state |
| RFC 7807 | RFC 9457 (supersedes 7807) | Dec 2023 | Same format, updated terminology; backward compatible; use `application/problem+json` |
| `go-playground/validator` v9 | v10 with `WithRequiredStructEnabled()` | v10.0 (2019) | Breaking changes in custom type support; `WithRequiredStructEnabled` opt-in for v11 behavior |
| Custom rate limiter | `x/time/rate` | Stable since 2018 | Token bucket with `Allow()`, `Reserve()`, `Wait()` |

**Deprecated/outdated:**
- RFC 7807: Superseded by RFC 9457 (2023), but the JSON format is identical. Using `application/problem+json` content type is still correct.
- chi v4: Replaced by v5; v4 is no longer maintained.
- robfig/cron v1/v2: Replaced by v3 with Go modules support.

## Open Questions

1. **Quota storage format in tenant config JSONB**
   - What we know: The existing `tenants.config` column is `JSONB` and is meant for "tenant-level config (quotas, policies)" per the migration comment. The `Tenant` domain struct has `Config json.RawMessage`.
   - What's unclear: The exact JSON schema for quota limits within the config JSONB. Need to define the structure (e.g., `{"quotas": {"max_schedules": 1000, "max_concurrent_jobs": 100, "qps_limit": 50, "qps_burst": 10}}`).
   - Recommendation: Define a `TenantQuotaConfig` struct that deserializes from `tenants.config`. Use sensible defaults (e.g., 1000 schedules, 100 concurrent, 50 QPS) when config is null or missing fields.

2. **Idempotency key TTL and cleanup**
   - What we know: Keys need an expiration to avoid unbounded table growth. The table has an `expires_at` column.
   - What's unclear: The right TTL value and cleanup mechanism.
   - Recommendation: Default TTL of 24 hours. Cleanup via periodic `DELETE FROM idempotency_keys WHERE expires_at < NOW()` -- a background goroutine on a 1-hour interval is sufficient. This is similar to the audit log retention cleanup mentioned in Claude's Discretion.

3. **Auto-archive behavior for one-time schedules**
   - What we know: CONTEXT.md says "One-time schedules auto-archive to 'archived' status after firing (excluded from active queries by default)."
   - What's unclear: Does Phase 3 need to implement the auto-archive trigger, or is that Phase 4's responsibility (since Phase 4 handles firing/materialization)?
   - Recommendation: Phase 3 defines the "archived" state in the domain model and adds the transition. The actual auto-archive logic (transitioning after firing) is Phase 4's responsibility. Phase 3 should ensure list endpoints exclude archived by default (like they exclude deleted).

4. **Batch endpoint scope**
   - What we know: CONTEXT.md says `POST /v1/schedules/batch` for "bulk create/delete (all-or-nothing transactional)."
   - What's unclear: Whether batch update/pause/resume are also in scope, or only create and delete.
   - Recommendation: Start with batch create and batch delete as specified. The batch request body should specify the operation type: `{"operation": "create", "items": [...]}` or `{"operation": "delete", "ids": [...]}`.

5. **`depends_on` storage: JSONB array vs junction table**
   - What we know: CONTEXT.md specifies inline `"depends_on": ["id1", "id2"]`. This maps naturally to a JSONB array column. However, a junction table (`schedule_dependencies`) would provide referential integrity and easier querying.
   - What's unclear: Whether the planner should use JSONB or a junction table.
   - Recommendation: Use JSONB array on `schedule_definitions` for Phase 3 simplicity. Phase 8 (DAG Dependency Resolution) introduces full `dependencies` / `dependency_states` tables for runtime resolution. The JSONB approach is sufficient for creation-time cycle validation.

## Sources

### Primary (HIGH confidence)
- [go-chi/chi GitHub](https://github.com/go-chi/chi) - v5 router API, middleware list, REST patterns
- [go-chi/chi GoDoc](https://pkg.go.dev/github.com/go-chi/chi/v5) - Full API reference
- [go-chi/chi/v5/middleware GoDoc](https://pkg.go.dev/github.com/go-chi/chi/v5/middleware) - Built-in middleware
- [robfig/cron v3 GoDoc](https://pkg.go.dev/github.com/robfig/cron/v3) - Schedule interface, Parser, Next() method, CRON_TZ
- [golang.org/x/time/rate GoDoc](https://pkg.go.dev/golang.org/x/time/rate) - Token bucket API
- [go-playground/validator v10 GoDoc](https://pkg.go.dev/github.com/go-playground/validator/v10) - Validation tags, custom validators
- [RFC 9457 (Problem Details for HTTP APIs)](https://www.rfc-editor.org/rfc/rfc9457) - Supersedes RFC 7807; same JSON format
- Existing project source code: `internal/domain/`, `internal/storage/migrations/`, `internal/config/`

### Secondary (MEDIUM confidence)
- [go-chi/httprate GitHub](https://github.com/go-chi/httprate) - v0.15.0 sliding window (not used, but verified it is NOT token bucket)
- [adhocore/gronx GitHub](https://github.com/adhocore/gronx) - Alternative cron parser (not selected; robfig/cron is more established)
- DAG cycle detection: standard DFS white-grey-black algorithm (textbook; no library needed)

### Tertiary (LOW confidence)
- Idempotency key implementation patterns: Based on general API design best practices (Stripe pattern); specific `ON CONFLICT` + `xmax` approach needs validation against pgx behavior

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH -- all libraries verified via official docs and GoDoc; chi/cron/validator/rate are the ecosystem standards
- Architecture: HIGH -- three-layer pattern is idiomatic Go; middleware patterns well-documented in chi
- Schema changes: HIGH -- straightforward ALTER TABLE additions; JSONB for depends_on/labels aligns with existing schema conventions
- Pitfalls: HIGH -- tenant isolation, quota races, and batch atomicity are well-known REST API concerns
- DAG cycle detection: HIGH -- standard algorithm; small graph size makes performance a non-issue
- Idempotency key implementation: MEDIUM -- pattern is sound but specific pgx `xmax` trick needs testing

**Research date:** 2026-02-22
**Valid until:** 2026-03-22 (stable domain; libraries change slowly)
