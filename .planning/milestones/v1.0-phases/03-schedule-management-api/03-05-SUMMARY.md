---
phase: 03-schedule-management-api
plan: 05
subsystem: api
tags: [chi, handlers, schedule-crud, audit, quota, batch, error-mapping, route-wiring]

# Dependency graph
requires:
  - phase: 03-schedule-management-api
    plan: 03
    provides: "Chi router, middleware stack, request DTOs, response helpers, pagination, validation"
  - phase: 03-schedule-management-api
    plan: 04
    provides: "ScheduleService CRUD orchestration, QuotaService, AuditService, service error types"
provides:
  - "HTTP handlers for all schedule CRUD endpoints (ScheduleHandler)"
  - "HTTP handler for audit log query endpoint (AuditHandler)"
  - "HTTP handler for quota introspection endpoint (QuotaHandler)"
  - "HTTP handler for batch create/delete operations (BatchHandler)"
  - "Complete chi route registration with 13 API endpoints"
  - "NewDependencies constructor wiring full dependency graph from pgxpool.Pool"
  - "Service-layer batch create/delete with all-or-nothing transactional semantics"
affects: [04-materialization-engine, 09-observability-and-hardening]

# Tech tracking
tech-stack:
  added: []
  patterns: [thin handler pattern (decode-validate-call service-encode), writeServiceError centralized error mapping, getQuotaConfig tenant context extraction]

key-files:
  created:
    - internal/api/handler/schedule.go
    - internal/api/handler/audit.go
    - internal/api/handler/quota.go
    - internal/api/handler/batch.go
  modified:
    - internal/api/server.go
    - internal/service/schedule.go
    - internal/service/quota.go
    - internal/service/schedule_test.go

key-decisions:
  - "Added GetQuotaInfoReadOnly to QuotaService for handler use without external transaction"
  - "BatchCreate and BatchDelete methods added to ScheduleService for transactional all-or-nothing batch operations"
  - "Centralized writeServiceError function in handler package maps all service error types to HTTP status codes"

patterns-established:
  - "Thin handler pattern: decode JSON -> validate request -> extract context (tenant, requestID) -> call service -> map errors -> write response"
  - "writeServiceError uses errors.As/errors.Is chain for typed error mapping to RFC 9457 ProblemDetail"
  - "getQuotaConfig extracts TenantQuotaConfig from middleware context, falling back to defaults"
  - "Pause/Resume handlers return updated state by calling GetSchedule after state transition"

requirements-completed: [SCHED-01, SCHED-02, SCHED-03, SCHED-05, SCHED-07, OBSV-04]

# Metrics
duration: 6min
completed: 2026-02-22
---

# Phase 3 Plan 5: HTTP Handlers and Route Wiring Summary

**Thin HTTP handlers for schedule CRUD, audit, quota, and batch endpoints wired into chi router with centralized error mapping and full dependency graph constructor**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-22T15:48:09Z
- **Completed:** 2026-02-22T15:54:13Z
- **Tasks:** 2
- **Files modified:** 8

## Accomplishments
- Built all 4 handler files (schedule, audit, quota, batch) following thin handler pattern with consistent error mapping
- Wired 13 API routes into chi router matching all CONTEXT.md locked decisions
- Added BatchCreate/BatchDelete service methods for all-or-nothing transactional batch operations
- Created NewDependencies constructor that wires full dependency graph (repositories -> services -> handlers) from a single pgxpool.Pool

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement schedule, audit, quota, and batch handlers** - `29becd8` (feat)
2. **Task 2: Wire routes into chi router and complete server setup** - `a86be06` (feat)

## Files Created/Modified
- `internal/api/handler/schedule.go` - ScheduleHandler with 9 methods: CreateCron, CreateInterval, CreateOneTime, Get, List, Update, Delete, Pause, Resume
- `internal/api/handler/audit.go` - AuditHandler.List with schedule_id, action, from, to query filters
- `internal/api/handler/quota.go` - QuotaHandler.Get for quota introspection
- `internal/api/handler/batch.go` - BatchHandler.Handle for all-or-nothing batch create/delete
- `internal/api/server.go` - Complete route registration, Dependencies struct, NewDependencies constructor
- `internal/service/schedule.go` - Added BatchCreateItem type, BatchCreate, BatchDelete methods
- `internal/service/quota.go` - Added pool field, CheckBatchQuota, GetQuotaInfoReadOnly methods
- `internal/service/schedule_test.go` - Updated NewQuotaService calls for new constructor signature

## Decisions Made
- Added GetQuotaInfoReadOnly to QuotaService: the GET /v1/quotas handler needs a count query but has no external transaction, so the service creates and rolls back a short-lived transaction internally
- BatchCreate and BatchDelete added to ScheduleService rather than batch handler managing its own transactions, keeping the transaction management pattern consistent with single-item operations
- Centralized writeServiceError in handler package rather than per-handler: all handlers share the same error mapping logic (ValidationError -> 400, NotFoundError -> 404, ConflictError/CycleError -> 409, QuotaExceededError -> 429)

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 2 - Missing Critical] Added GetQuotaInfoReadOnly method to QuotaService**
- **Found during:** Task 1 (QuotaHandler implementation)
- **Issue:** QuotaService.GetQuotaInfo required an external pgx.Tx, but the GET /v1/quotas handler has no transaction context
- **Fix:** Added pool field to QuotaService and GetQuotaInfoReadOnly method that manages its own short-lived transaction
- **Files modified:** internal/service/quota.go
- **Verification:** go build, go vet, all tests pass
- **Committed in:** 29becd8 (Task 1 commit)

**2. [Rule 2 - Missing Critical] Added BatchCreate and BatchDelete to ScheduleService**
- **Found during:** Task 1 (BatchHandler implementation)
- **Issue:** Plan specified batch all-or-nothing semantics but ScheduleService had no batch methods
- **Fix:** Added BatchCreateItem type, BatchCreate (validates all items, creates in single tx), BatchDelete (validates all IDs, deletes in single tx), and CheckBatchQuota
- **Files modified:** internal/service/schedule.go, internal/service/quota.go
- **Verification:** go build, go vet, all tests pass
- **Committed in:** 29becd8 (Task 1 commit)

**3. [Rule 3 - Blocking] Updated test file for QuotaService constructor change**
- **Found during:** Task 1
- **Issue:** NewQuotaService signature changed from (repo) to (pool, repo), breaking 4 test call sites
- **Fix:** Updated all NewQuotaService calls in schedule_test.go to pass nil pool
- **Files modified:** internal/service/schedule_test.go
- **Verification:** go test passes
- **Committed in:** 29becd8 (Task 1 commit)

---

**Total deviations:** 3 auto-fixed (2 missing critical, 1 blocking)
**Impact on plan:** All auto-fixes necessary for correctness and functionality. No scope creep.

## Issues Encountered

None

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Phase 3 (Schedule Management API) is complete: schema, domain types, repositories, services, handlers, and routes
- Full REST API surface ready for integration testing against a real database
- Ready for Phase 4 (Materialization Engine) which will use the schedule definitions to generate jobs

## Self-Check: PASSED

All files exist. All commits verified (29becd8, a86be06).

---
*Phase: 03-schedule-management-api*
*Completed: 2026-02-22*
