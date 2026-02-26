# Phase 11: History API - Research

**Researched:** 2026-02-26
**Domain:** REST API for job and run execution history querying
**Confidence:** HIGH

## Summary

Phase 11 adds read-only API endpoints for querying job execution history and run attempt details. The codebase already has all the necessary infrastructure: the `jobs` and `runs` tables exist with the full schema (including all states from Phases 5-9), the three-layer architecture pattern (handler -> service -> repository) is well-established with multiple working examples, and the dynamic query builder pattern with `COUNT(*) OVER()` pagination is proven in both `AuditRepository` and `DeadLetterRepository`.

The key architectural consideration is that both `jobs` and `runs` are hash-partitioned by `schedule_id` across 16 partitions. This means cross-schedule queries (e.g., "all jobs for tenant X") will fan out to all partitions -- which is acceptable for a history/debugging API with bounded `LIMIT` clauses, but must be designed with awareness that these queries are inherently more expensive than single-schedule lookups. The existing index `idx_jobs_tenant_state_time ON jobs (tenant_id, state, scheduled_time)` already supports the tenant+status+time range filter pattern required by HIST-01.

This phase introduces no new dependencies, no schema changes (only new indexes), no background processes, and no changes to the hot path. It is a pure read-only API addition following established patterns.

**Primary recommendation:** Follow the `DeadLetterRepository.ListForTenant` pattern exactly -- dynamic WHERE clause builder, `COUNT(*) OVER()` for total count, `OFFSET/LIMIT` pagination (matching existing API convention), tenant isolation via mandatory `tenant_id` filter, and the thin handler pattern with `writeServiceError` for error mapping.

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| HIST-01 | API to query job history with filtering by tenant, schedule, status, and time range | Existing `idx_jobs_tenant_state_time` index supports this filter combination. Dynamic WHERE clause builder pattern from AuditRepository/DeadLetterRepository applies directly. Handler/service/repository layering proven. |
| HIST-02 | API to query run history and view job detail with full run history | Existing `RunRepository.ListByJobID` already fetches runs for a job. Need a new endpoint that returns job detail + its runs in a single response. The runs table has `idx_runs_job_schedule_attempt` index for efficient lookups. |
</phase_requirements>

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| go-chi/chi/v5 | v5.2.5 | HTTP routing | Already in use for all API endpoints; phase follows existing route registration pattern |
| jackc/pgx/v5 | v5.8.0 | PostgreSQL queries | Already in use for all repository queries; hand-written SQL with parameterized args |
| oklog/ulid/v2 | v2.1.1 | ID parsing | ULID used for all entity IDs; parse from URL params and query filters |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| encoding/json | stdlib | JSON response encoding | Response envelope, problem detail responses |
| time | stdlib | RFC 3339 parsing for time range filters | `since`/`until` query parameter parsing |
| fmt/strings | stdlib | Dynamic SQL query building | WHERE clause construction with parameterized args |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Cursor-based pagination | Offset/limit pagination | Roadmap says "cursor-based" but codebase uses offset/limit everywhere. Cursor-based is better for large datasets but adds complexity. **Recommendation: Use cursor-based pagination as the success criteria explicitly require it.** The ULID+timestamp cursor approach is natural since ULIDs are time-ordered. |
| Dynamic SQL builder | squirrel or goqu | Project uses hand-written SQL with `fmt.Sprintf` parameter indexing consistently. Following existing pattern avoids new dependency. |
| Separate count query | `COUNT(*) OVER()` | Project consistently uses window function for total count. Continue this pattern. |

**Installation:**
```bash
# No new dependencies needed
```

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── api/
│   └── handler/
│       └── history.go          # HistoryHandler (thin HTTP layer)
├── service/
│   └── history.go              # HistoryService (orchestration, tenant scoping)
├── repository/
│   └── history.go              # HistoryRepository (SQL queries, filtering)
└── storage/
    └── migrations/
        └── 20260226100001_add_history_indexes.sql  # New indexes for history queries
```

### Pattern 1: Dynamic Filter Query Builder
**What:** Build SQL WHERE clauses dynamically based on optional query parameters, using parameterized arg indexing.
**When to use:** List endpoints with multiple optional filters.
**Example:**
```go
// Source: internal/repository/dead_letter.go (ListForTenant pattern)
var conditions []string
var args []interface{}
argIdx := 1

// Always filter by tenant_id
conditions = append(conditions, fmt.Sprintf("tenant_id = $%d", argIdx))
args = append(args, tenantID)
argIdx++

if filters.ScheduleID != nil {
    conditions = append(conditions, fmt.Sprintf("schedule_id = $%d", argIdx))
    args = append(args, *filters.ScheduleID)
    argIdx++
}
if filters.Status != nil {
    conditions = append(conditions, fmt.Sprintf("state = $%d", argIdx))
    args = append(args, *filters.Status)
    argIdx++
}
// ... time range filters ...

where := strings.Join(conditions, " AND ")
query := fmt.Sprintf(`SELECT ... FROM jobs WHERE %s ORDER BY ... LIMIT ... OFFSET ...`, where)
```

### Pattern 2: Cursor-Based Pagination
**What:** Use a composite cursor (timestamp + ID) to enable stable, efficient pagination for time-ordered data. The cursor encodes the "position" in the result set rather than an offset.
**When to use:** History API endpoints where offset-based pagination becomes inefficient for deep pages.
**Example:**
```go
// Cursor encodes (created_at, job_id) as base64-encoded JSON
type Cursor struct {
    CreatedAt time.Time `json:"t"`
    ID        string    `json:"id"`
}

// SQL uses WHERE (created_at, job_id) < ($cursor_time, $cursor_id)
// for descending order, ensuring stable pagination even with concurrent inserts
if cursor != nil {
    conditions = append(conditions, fmt.Sprintf(
        "(created_at, job_id) < ($%d, $%d)", argIdx, argIdx+1))
    args = append(args, cursor.CreatedAt, cursor.ID)
    argIdx += 2
}
```

### Pattern 3: Thin Handler with Service Delegation
**What:** HTTP handler decodes request parameters, calls service method, encodes response. No business logic in handlers.
**When to use:** All API endpoints in this project.
**Example:**
```go
// Source: internal/api/handler/audit.go (List pattern)
func (h *HistoryHandler) ListJobs(w http.ResponseWriter, r *http.Request) {
    tenantID := middleware.TenantIDFromContext(r.Context())
    // Parse filters from query params
    // Call service.ListJobHistory(ctx, tenantID, filters)
    // Write response with response.WriteList or cursor envelope
}
```

### Pattern 4: Composite Job Detail Response
**What:** Return a job with its full run history in a single API call to avoid N+1 client requests.
**When to use:** HIST-02 -- "view job detail with full run history."
**Example:**
```go
type JobDetailResponse struct {
    Job  *domain.Job   `json:"job"`
    Runs []*domain.Run `json:"runs"`
}
```

### Anti-Patterns to Avoid
- **Unbounded queries:** Always require `tenant_id` filter and enforce max `limit`. History tables grow indefinitely.
- **Cross-partition JOIN for listing:** Do NOT join jobs+runs in the list endpoint. Only join when fetching a single job's detail (HIST-02). List endpoints query `jobs` only.
- **Scanning all partitions without index:** The existing `idx_jobs_tenant_state_time` index handles tenant+state+time queries across all 16 hash partitions. Ensure queries align with this index.
- **Exposing internal state to API consumers:** Map domain states to well-documented API response states. The 11 job states (queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered, skipped, pending_deps, dep_failed) should all be queryable.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Cursor encoding/decoding | Custom binary format | Base64-encoded JSON cursor | Simple, debuggable, forward-compatible; can add fields to cursor later |
| SQL query builder | Custom query DSL | Existing `fmt.Sprintf` + `argIdx` pattern | Already proven in 3 repositories in this codebase; consistency matters more than abstraction |
| Pagination response | New response envelope | Adapt existing `response.WriteList` or extend `response.Envelope` with cursor metadata | Reuse existing patterns; only add `next_cursor` field |

**Key insight:** This phase builds no new infrastructure. Every pattern needed is already implemented in the codebase. The primary risk is diverging from established patterns, not technical complexity.

## Common Pitfalls

### Pitfall 1: Hash-Partitioned Table Performance
**What goes wrong:** Queries on hash-partitioned tables without the partition key in the WHERE clause scan all 16 partitions.
**Why it happens:** `jobs` and `runs` are partitioned by `schedule_id`. A query filtering only by `tenant_id` + `state` + time range will fan out to all partitions.
**How to avoid:** This is expected and acceptable for a history/debugging API. The `idx_jobs_tenant_state_time` composite index exists on each partition. Enforce strict `LIMIT` (max 100) and time range bounds to keep scan cost bounded.
**Warning signs:** Query latency spikes when job table grows large. Consider adding time-range requirements (e.g., max 30-day window) if this becomes an issue.

### Pitfall 2: Cursor Pagination with Concurrent Writes
**What goes wrong:** Offset-based pagination produces inconsistent results when rows are inserted between page requests (duplicate or missing rows).
**Why it happens:** New jobs are continuously inserted; `OFFSET 20 LIMIT 20` will shift as the dataset changes.
**How to avoid:** Use cursor-based pagination keyed on `(created_at, job_id)` for descending order. Since ULIDs are time-ordered and unique, this provides a stable cursor.
**Warning signs:** Users report seeing the same job on two consecutive pages, or missing jobs.

### Pitfall 3: Missing Tenant Isolation
**What goes wrong:** A query accidentally omits `tenant_id` from the WHERE clause, leaking data across tenants.
**Why it happens:** History queries are complex with many optional filters; the mandatory `tenant_id` could be accidentally omitted from the conditions list.
**How to avoid:** The `tenant_id` filter is ALWAYS the first condition added (never optional). Code review should verify this. The handler extracts `tenantID` from context (set by `TenantRequired` middleware) and passes it as a required parameter to the service/repository layer.
**Warning signs:** Any repository method that accepts optional `tenantID` is a design flaw.

### Pitfall 4: COUNT(*) OVER() on Large Tables
**What goes wrong:** The `COUNT(*) OVER()` window function scans the full matching result set even when only returning a page. For large history tables, this becomes expensive.
**Why it happens:** The window function must count all matching rows to return total count.
**How to avoid:** For cursor-based pagination, total count is typically omitted (return `has_more` boolean instead). If total count is needed, use a separate `COUNT(*)` query with a timeout or estimate. **Recommendation: cursor-based responses use `has_more` instead of `total`, which is the standard pattern for cursor pagination.**
**Warning signs:** Increasing response times as history grows. The mitigation is to use `has_more = len(results) > limit` (fetch limit+1, return limit).

### Pitfall 5: Inconsistent Time Filter Semantics
**What goes wrong:** Some endpoints filter on `created_at`, others on `scheduled_time`, others on `updated_at`. Users are confused about what "time range" means.
**Why it happens:** Jobs have multiple timestamp columns with different semantics.
**How to avoid:** Document clearly: job history filters on `scheduled_time` (when was the job supposed to run?), not `created_at` (when was the row inserted). This aligns with the operator's mental model: "show me jobs scheduled between X and Y."
**Warning signs:** User confusion, inconsistent results when `created_at` and `scheduled_time` differ significantly (e.g., catch-up jobs).

## Code Examples

### Job History List Query (HIST-01)
```go
// Source: follows internal/repository/dead_letter.go ListForTenant pattern
func (r *pgxHistoryRepository) ListJobs(ctx context.Context, tenantID string, filters JobHistoryFilters) ([]*domain.Job, string, error) {
    var conditions []string
    var args []interface{}
    argIdx := 1

    // Mandatory tenant filter
    conditions = append(conditions, fmt.Sprintf("tenant_id = $%d", argIdx))
    args = append(args, tenantID)
    argIdx++

    // Optional schedule filter
    if filters.ScheduleID != nil {
        conditions = append(conditions, fmt.Sprintf("schedule_id = $%d", argIdx))
        args = append(args, *filters.ScheduleID)
        argIdx++
    }

    // Optional status filter
    if filters.Status != nil {
        conditions = append(conditions, fmt.Sprintf("state = $%d", argIdx))
        args = append(args, *filters.Status)
        argIdx++
    }

    // Optional time range on scheduled_time
    if filters.Since != nil {
        conditions = append(conditions, fmt.Sprintf("scheduled_time >= $%d", argIdx))
        args = append(args, *filters.Since)
        argIdx++
    }
    if filters.Until != nil {
        conditions = append(conditions, fmt.Sprintf("scheduled_time <= $%d", argIdx))
        args = append(args, *filters.Until)
        argIdx++
    }

    // Cursor-based pagination
    if filters.Cursor != nil {
        conditions = append(conditions, fmt.Sprintf(
            "(scheduled_time, job_id) < ($%d, $%d)", argIdx, argIdx+1))
        args = append(args, filters.Cursor.ScheduledTime, filters.Cursor.JobID)
        argIdx += 2
    }

    where := strings.Join(conditions, " AND ")
    limit := filters.Limit
    if limit <= 0 { limit = 20 }
    if limit > 100 { limit = 100 }

    // Fetch limit+1 to determine has_more
    query := fmt.Sprintf(`
        SELECT job_id, tenant_id, schedule_id, occurrence_id,
               scheduled_time, priority, partition_key, handler_ref, state,
               payload, timeout_ms, idempotency_key, partition_id,
               version, created_at, updated_at
        FROM jobs
        WHERE %s
        ORDER BY scheduled_time DESC, job_id DESC
        LIMIT $%d`, where, argIdx)
    args = append(args, limit+1)

    // ... execute query, build next cursor from last item if len > limit ...
}
```

### Job Detail with Runs (HIST-02)
```go
// Source: follows internal/repository/run.go ListByJobID pattern
func (s *HistoryService) GetJobDetail(ctx context.Context, tenantID, jobID, scheduleID string) (*JobDetailResponse, error) {
    // 1. Fetch job (with tenant isolation)
    job, err := s.historyRepo.GetJobByID(ctx, tenantID, jobID, scheduleID)
    if err != nil {
        if errors.Is(err, repository.ErrNotFound) {
            return nil, &NotFoundError{Entity: "job", ID: jobID}
        }
        return nil, fmt.Errorf("get job: %w", err)
    }

    // 2. Fetch all runs for this job (ordered by attempt ASC)
    runs, err := s.runRepo.ListByJobID(ctx, jobID, scheduleID)
    if err != nil {
        return nil, fmt.Errorf("list runs: %w", err)
    }

    return &JobDetailResponse{Job: job, Runs: runs}, nil
}
```

### Cursor Encoding/Decoding
```go
type PageCursor struct {
    ScheduledTime time.Time `json:"t"`
    JobID         string    `json:"id"`
}

func EncodeCursor(c *PageCursor) string {
    data, _ := json.Marshal(c)
    return base64.RawURLEncoding.EncodeToString(data)
}

func DecodeCursor(s string) (*PageCursor, error) {
    data, err := base64.RawURLEncoding.DecodeString(s)
    if err != nil {
        return nil, fmt.Errorf("invalid cursor: %w", err)
    }
    var c PageCursor
    if err := json.Unmarshal(data, &c); err != nil {
        return nil, fmt.Errorf("invalid cursor payload: %w", err)
    }
    return &c, nil
}
```

### Route Registration
```go
// Source: follows internal/api/server.go RegisterDeadLetterRoutes pattern
func RegisterHistoryRoutes(r chi.Router, h *HistoryHandler, deps api.Dependencies) {
    r.Route("/v1/history", func(r chi.Router) {
        r.Use(customMiddleware.TenantRequired(deps.TenantRepo))
        r.Use(deps.RateLimiter.Handler)

        r.Get("/jobs", h.ListJobs)                     // HIST-01
        r.Get("/jobs/{jobId}", h.GetJobDetail)          // HIST-02 (needs scheduleId query param)
    })
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Offset/limit pagination | Cursor-based pagination | Industry standard for large datasets | Stable results under concurrent writes, O(1) seek vs O(n) offset skip |
| `COUNT(*) OVER()` for total | `has_more` boolean (fetch limit+1) | Standard for cursor pagination | Avoids full-scan count on large tables |
| Separate job + run queries | Composite detail endpoint | N/A (project-specific) | Single round-trip for debugging view |

**Deprecated/outdated:**
- Offset-based pagination: Still used by existing endpoints in this project (schedules, audit, dead-letters). The History API should introduce cursor-based pagination as the success criteria explicitly require it. Existing endpoints can be migrated later if needed.

## Open Questions

1. **URL structure for job detail (HIST-02)**
   - What we know: Jobs have composite primary key `(job_id, schedule_id)`. The URL needs both.
   - What's unclear: Should schedule_id be a path segment or query parameter?
   - Recommendation: Use `/v1/history/jobs/{jobId}?schedule_id={scheduleId}` since job_id is the primary lookup key and schedule_id is needed for partition routing. Alternative: `/v1/schedules/{scheduleId}/jobs/{jobId}` nests under existing routes but mixes history and management concerns. **Recommend the first approach** to keep history endpoints self-contained.

2. **Run list endpoint: separate or embedded only?**
   - What we know: HIST-02 says "view job detail with full run history" -- runs are part of the job detail response.
   - What's unclear: Should there also be a standalone `/v1/history/runs` endpoint for querying runs across jobs?
   - Recommendation: Start with runs embedded in job detail only (HIST-02). A standalone run listing is not required by the success criteria and can be added later if needed. The existing `RunRepository.ListByJobID` already supports the embedded pattern.

3. **Should status filter accept multiple values?**
   - What we know: HIST-01 says "filtering by ... status." Singular.
   - What's unclear: Should operators be able to filter by multiple states (e.g., `?status=failed&status=timed_out`)?
   - Recommendation: Accept a single status value initially (matching the audit endpoint pattern). Multi-value can be added later with `state = ANY($N::text[])` if needed. Keep it simple for v1.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - No new dependencies; all libraries already in use
- Architecture: HIGH - Every pattern (dynamic filters, pagination, thin handlers, route registration) is already implemented in the codebase; this phase follows established patterns exactly
- Pitfalls: HIGH - Hash-partitioned table performance is the only non-trivial concern, and it is well-understood with existing indexes

**Research date:** 2026-02-26
**Valid until:** 2026-03-26 (stable -- no external dependencies or moving targets)

## Sources

### Primary (HIGH confidence)
- Project codebase: `internal/repository/dead_letter.go` - Dynamic filter query builder pattern with `COUNT(*) OVER()`
- Project codebase: `internal/repository/audit.go` - Same dynamic filter pattern, pagination
- Project codebase: `internal/repository/job.go` - Job table schema, scanning, existing indexes
- Project codebase: `internal/repository/run.go` - Run table schema, `ListByJobID` for HIST-02
- Project codebase: `internal/api/handler/dead_letter.go` - Handler filter parsing pattern
- Project codebase: `internal/api/handler/audit.go` - Handler filter parsing + pagination pattern
- Project codebase: `internal/api/server.go` - Route registration pattern (RegisterDeadLetterRoutes)
- Project codebase: `internal/api/response/envelope.go` - Response envelope + WriteList
- Project codebase: `internal/api/response/pagination.go` - ParsePagination (offset/limit)
- Project codebase: `internal/domain/job.go` - All 11 job states
- Project codebase: `internal/domain/run.go` - Run model with 4 states
- Project migrations: Jobs hash-partitioned by schedule_id (16 partitions)
- Project migrations: `idx_jobs_tenant_state_time` composite index

### Secondary (MEDIUM confidence)
- Cursor-based pagination is a well-established REST API pattern documented extensively in industry (Stripe, Slack, GitHub APIs)
- Base64-encoded JSON cursor is the standard approach for opaque cursor tokens
