---
phase: 03-schedule-management-api
plan: 02
subsystem: database, api
tags: [pgx, repository, tenant-isolation, idempotency, quota, audit, jsonb, optimistic-locking]

# Dependency graph
requires:
  - phase: 01-schema-and-domain-foundation
    provides: "Base schema tables and domain types (ScheduleDefinition, ScheduleState, AuditLog, Tenant)"
  - phase: 03-schedule-management-api
    plan: 01
    provides: "Phase 3 schema extensions (depends_on, labels, idempotency_keys table, audit enrichment)"
provides:
  - "ScheduleRepository with 7 tenant-isolated CRUD methods using pgx transactions"
  - "TenantRepository with GetByID for middleware validation"
  - "AuditRepository with InsertInTx and dynamic-filter List with pagination"
  - "QuotaRepository with atomic CountSchedulesForUpdate using FOR UPDATE"
  - "IdempotencyRepository with race-free TryAcquire via ON CONFLICT + xmax trick"
  - "Sentinel errors ErrNotFound and ErrConflict for consistent error handling"
affects: [03-schedule-management-api]

# Tech tracking
tech-stack:
  added: []
  patterns: [tenant-isolated repository queries, optimistic locking via version check, FOR UPDATE quota enforcement, ON CONFLICT + xmax idempotency, JSONB marshal/unmarshal helpers for ULID arrays and string maps, dynamic WHERE clause building for filtered queries]

key-files:
  created:
    - internal/repository/schedule.go
    - internal/repository/tenant.go
    - internal/repository/audit.go
    - internal/repository/quota.go
    - internal/repository/idempotency.go
  modified: []

key-decisions:
  - "Shared insertAuditInTx helper used by schedule repo methods and audit repo to avoid duplication"
  - "QuotaRepository is stateless (no pool needed) -- operates only within caller-provided transactions"
  - "Audit List builds WHERE clause dynamically from AuditFilters to support flexible querying"

patterns-established:
  - "Every SQL WHERE clause includes tenant_id for isolation -- no exceptions"
  - "ULID fields stored as TEXT in DB, parsed via ulid.Parse on read"
  - "JSONB fields marshaled/unmarshaled via dedicated helpers (marshalDependsOn, parseLabels, etc.)"
  - "Optimistic locking: UPDATE WHERE version = $N, check RowsAffected == 0 for conflict"
  - "Transactional mutations: all InTx methods accept pgx.Tx from caller for service-layer orchestration"

requirements-completed: [SCHED-05, TENT-01, OBSV-04]

# Metrics
duration: 3min
completed: 2026-02-22
---

# Phase 3 Plan 2: Repository Layer Summary

**Tenant-isolated pgx repository layer with schedule CRUD, audit logging, atomic quota enforcement, and race-free idempotency key management**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-22T15:33:01Z
- **Completed:** 2026-02-22T15:36:14Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- Built 5 repository files implementing the complete data access layer for the schedule management API
- Every SQL query enforces tenant isolation via tenant_id in WHERE clause, preventing cross-tenant data leaks
- Idempotency key acquisition uses ON CONFLICT + xmax=0 trick for race-free concurrent request handling
- Quota enforcement uses SELECT FOR UPDATE to prevent TOCTOU races in schedule count checks
- Audit log supports dynamic filtering by schedule_id, action, and time range with pagination

## Task Commits

Each task was committed atomically:

1. **Task 1: Create schedule and tenant repositories** - `dd1558f` (feat)
2. **Task 2: Create audit, quota, and idempotency repositories** - `079caa4` (feat)

## Files Created/Modified
- `internal/repository/schedule.go` - ScheduleRepository interface (7 methods) and pgx implementation with tenant-isolated CRUD, optimistic locking, and DAG edge queries
- `internal/repository/tenant.go` - TenantRepository interface with GetByID for tenant validation in middleware
- `internal/repository/audit.go` - AuditRepository with InsertInTx and dynamic-filter List query with pagination
- `internal/repository/quota.go` - QuotaRepository with atomic CountSchedulesForUpdate using FOR UPDATE lock
- `internal/repository/idempotency.go` - IdempotencyRepository with TryAcquire (ON CONFLICT + xmax), Store, and Cleanup

## Decisions Made
- Shared insertAuditInTx helper used across schedule repository methods and audit repository to avoid code duplication
- QuotaRepository is stateless (no pgxpool.Pool field) since it operates exclusively within caller-provided transactions
- Audit List query builds WHERE clause dynamically from optional AuditFilters struct fields rather than using a fixed query with COALESCE tricks

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Repository layer complete and ready for service layer orchestration (03-03)
- All interfaces defined for dependency injection in service and handler layers
- Sentinel errors (ErrNotFound, ErrConflict) ready for service-to-handler error mapping
- Transactional methods (InTx pattern) ready for service layer to wrap multiple operations in single transactions

## Self-Check: PASSED

All files exist. All commits verified (dd1558f, 079caa4).

---
*Phase: 03-schedule-management-api*
*Completed: 2026-02-22*
