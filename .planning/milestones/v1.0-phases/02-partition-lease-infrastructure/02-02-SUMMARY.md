---
phase: 02-partition-lease-infrastructure
plan: 02
subsystem: database, infra
tags: [postgres, pgx, lease, fencing-token, cas, partition]

# Dependency graph
requires:
  - phase: 02-partition-lease-infrastructure
    plan: 01
    provides: "Leases table, partition_id column on core tables, FNV-1a hasher, dual connection pools"
provides:
  - "LeaseStore with Acquire (atomic CAS), RenewAll (batch), Release, ReleaseAll"
  - "FencedExec helper for fencing token enforcement on all state-mutating writes"
  - "Sentinel errors: ErrLeaseHeldByOther, ErrStaleFencingToken, ErrLeaseExpired"
affects: [02-partition-lease-infrastructure, 03-api-and-ingestion, 04-occurrence-materialization, 05-job-executor]

# Tech tracking
tech-stack:
  added: [pgx/v5 pgconn (CommandTag.RowsAffected)]
  patterns: [PostgreSQL CAS via INSERT ON CONFLICT DO UPDATE, convention-based fencing with RowsAffected check, batch renewal single query, formatInterval helper for Go duration to PG interval]

key-files:
  created:
    - internal/partition/lease_store.go
    - internal/partition/lease_store_test.go
    - internal/partition/fenced_exec.go
    - internal/partition/fenced_exec_test.go
    - internal/partition/errors.go
  modified: []

key-decisions:
  - "Convention-based FencedExec: caller writes WHERE clause with fencing_token, helper checks RowsAffected (per RESEARCH.md recommendation)"
  - "All time operations use PostgreSQL NOW(), never Go time.Now() (anti-pattern avoidance)"
  - "Release sets expires_at to NOW() - 1s for immediate re-acquisition by competing nodes"
  - "Integration tests skip via testing.Short() and connection failure detection for CI without DB"

patterns-established:
  - "PostgreSQL CAS pattern: INSERT ON CONFLICT DO UPDATE WHERE expires_at < NOW() OR holder = EXCLUDED.holder RETURNING fencing_token"
  - "FencedExec convention: caller includes AND fencing_token = $N in WHERE, helper returns ErrStaleFencingToken on 0 rows"
  - "formatInterval helper: converts Go time.Duration to PostgreSQL interval string"
  - "parsePartitionID helper: extracts int from 'partition-N' resource_id format"

requirements-completed: [FAIL-02, FAIL-04]

# Metrics
duration: 6min
completed: 2026-02-21
---

# Phase 2 Plan 2: Lease Store and Fenced Execution Summary

**PostgreSQL-backed lease store with atomic CAS acquisition, batch renewal, voluntary release, and convention-based FencedExec helper for split-brain protection**

## Performance

- **Duration:** 6 min
- **Started:** 2026-02-21T14:51:50Z
- **Completed:** 2026-02-21T14:58:03Z
- **Tasks:** 2 (TDD RED + GREEN; REFACTOR skipped -- implementation clean)
- **Files modified:** 5

## Accomplishments
- Implemented LeaseStore.Acquire with atomic CAS via PostgreSQL INSERT ON CONFLICT DO UPDATE, returning monotonic fencing tokens
- Implemented LeaseStore.RenewAll for batch renewal of all held leases in a single query, silently dropping expired leases
- Implemented LeaseStore.Release and ReleaseAll for voluntary and graceful shutdown lease release
- Implemented FencedExec convention-based helper that checks RowsAffected and returns ErrStaleFencingToken on zero rows
- All SQL uses PostgreSQL NOW() for time comparisons, never Go time.Now() (anti-pattern from RESEARCH.md avoided)
- Comprehensive integration test suite covering all 9 behaviors with proper skip behavior for environments without PostgreSQL

## Task Commits

Each task was committed atomically:

1. **RED: Failing tests for lease store and fenced exec** - `bf6fbfc` (test)
2. **GREEN: Implement lease store and fenced exec** - `728575b` (feat)

_REFACTOR skipped -- implementation was clean after GREEN phase, no changes needed._

## Files Created/Modified
- `internal/partition/errors.go` - Sentinel errors: ErrLeaseHeldByOther, ErrStaleFencingToken, ErrLeaseExpired
- `internal/partition/lease_store.go` - LeaseStore with Acquire (CAS), RenewAll (batch), Release, ReleaseAll
- `internal/partition/lease_store_test.go` - 9 integration tests covering all lease behaviors
- `internal/partition/fenced_exec.go` - FencedExec helper for fencing token enforcement
- `internal/partition/fenced_exec_test.go` - 3 integration tests for fencing (success, stale token, no rows)

## Decisions Made
- Convention-based FencedExec: caller writes WHERE clause with fencing_token, helper checks RowsAffected. Per RESEARCH.md this is simpler than query-wrapping and sufficient for correctness.
- All time operations use PostgreSQL NOW(), never Go time.Now(). DB server clock is authoritative per RESEARCH.md anti-pattern guidance.
- Release sets expires_at to NOW() - 1 second to make the partition immediately available for re-acquisition without waiting for TTL.
- Integration tests use testing.Short() skip and connection failure detection, allowing CI to run without PostgreSQL.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required. Integration tests require PostgreSQL but gracefully skip when unavailable.

## Next Phase Readiness
- LeaseStore ready for the lease manager (02-04) to orchestrate lease lifecycle (startup, renewal loop, shutdown)
- FencedExec ready for all future phases (04-occurrence-materialization, 05-job-executor) to enforce fencing on state-mutating writes
- Sentinel errors ready for error handling throughout the codebase
- Integration test pattern established for future DB-dependent tests

## Self-Check: PASSED

All 5 files verified present. Both task commits (bf6fbfc, 728575b) verified in git log.

---
*Phase: 02-partition-lease-infrastructure*
*Completed: 2026-02-21*
