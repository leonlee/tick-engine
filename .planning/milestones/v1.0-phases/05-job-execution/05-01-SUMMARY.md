---
phase: 05-job-execution
plan: 01
subsystem: dispatch
tags: [retry, backoff, jitter, handler, context, migration, postgresql]

# Dependency graph
requires:
  - phase: 01-schema-domain
    provides: "Job, Run, DeadLetter domain models, jobs/dead_letters tables, FSMs"
  - phase: 04-occurrence-materialization
    provides: "Materializer creates jobs in queued state with ScheduleDefinition.HandlerRef"
provides:
  - "dispatch package with Handler interface, HandleFunc adapter, Result type"
  - "JobContext with ExtendTimeout for long-running handlers"
  - "RetryPolicy parsing from JSONB with sensible defaults"
  - "ComputeRetryDelay with exponential backoff + full jitter"
  - "ShouldRetry with three failure modes and retry window enforcement"
  - "SQL migration adding last_heartbeat_at, handler_ref to jobs; replay_of, expires_at to dead_letters"
  - "Partial indexes for recovery scan, queued job recovery, tenant concurrency"
affects: [05-job-execution, 07-websocket-executors]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Handler interface modeled after http.Handler", "Full jitter exponential backoff via math/rand/v2", "RetryPolicy JSONB parsing with default fill"]

key-files:
  created:
    - "internal/storage/migrations/20260224100001_add_job_execution_columns.sql"
    - "internal/dispatch/handler.go"
    - "internal/dispatch/context.go"
    - "internal/dispatch/retry.go"
    - "internal/dispatch/retry_test.go"
  modified: []

key-decisions:
  - "Handler interface uses context.Context + *domain.Job -> Result (not error) for structured failure reporting"
  - "JobContext.ExtendTimeout is non-blocking send to channel -- drops if Dispatcher not ready"
  - "ParseRetryPolicy fills defaults for zero/missing fields rather than rejecting partial config"
  - "ComputeRetryDelay uses iterative doubling loop (not bit shift) for overflow protection"
  - "ShouldRetry checks failure mode first, then retryable flag, then max attempts, then retry window"

patterns-established:
  - "Handler interface: Execute(ctx, job) Result -- consistent pattern for all job executors"
  - "RetryPolicy defaults: 3 max, 1s base, 60s max, full jitter, no window, retry mode"
  - "Three failure modes: retry (default), fail_fast, dead_letter"

requirements-completed: [EXEC-03, EXEC-04, FAIL-05]

# Metrics
duration: 3min
completed: 2026-02-24
---

# Phase 5 Plan 1: Dispatch Foundation Summary

**Dispatch package with Handler/Result/RetryPolicy types, full-jitter retry engine, and DB schema for heartbeat tracking and dead-letter replay**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-24T02:58:24Z
- **Completed:** 2026-02-24T03:01:08Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- SQL migration adding 3 columns and 5 indexes across jobs and dead_letters tables for execution tracking
- dispatch package with Handler interface, HandleFunc adapter, and Result type following http.Handler pattern
- JobContext with non-blocking ExtendTimeout for long-running handler work
- Comprehensive retry engine: ParseRetryPolicy from JSONB, exponential backoff with full jitter, ShouldRetry with three failure modes
- 20 table-driven tests covering all retry edge cases (TDD: RED then GREEN)

## Task Commits

Each task was committed atomically:

1. **Task 1: Create SQL migration** - `bc19c5c` (feat)
2. **Task 2: RED - Failing retry tests** - `e7a87e0` (test)
3. **Task 2: GREEN - Implement dispatch package** - `4597f11` (feat)

## Files Created/Modified
- `internal/storage/migrations/20260224100001_add_job_execution_columns.sql` - Adds last_heartbeat_at, handler_ref to jobs; replay_of, expires_at to dead_letters; 5 partial indexes
- `internal/dispatch/handler.go` - Handler interface, HandleFunc adapter, Result type
- `internal/dispatch/context.go` - JobContext with ExtendTimeout capability
- `internal/dispatch/retry.go` - RetryPolicy, ParseRetryPolicy, ComputeRetryDelay, ShouldRetry
- `internal/dispatch/retry_test.go` - 20 table-driven tests for retry engine

## Decisions Made
- Handler interface uses `Result` struct (not bare `error`) for structured failure reporting with error code, retryable flag, and metadata
- JobContext.ExtendTimeout uses non-blocking channel send -- silently drops if Dispatcher is busy (prevents handler blocking)
- ParseRetryPolicy fills defaults for zero/missing fields rather than rejecting partial config -- supports progressive override
- ComputeRetryDelay uses iterative doubling loop instead of bit shift for clearer overflow protection
- ShouldRetry evaluation order: failure mode -> retryable flag -> max attempts -> retry window (most decisive checks first)

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- dispatch package types (Handler, Result, RetryPolicy, JobContext) ready for Dispatcher implementation in plan 05-02
- SQL migration ready for goose execution (propagates to all 16 job partitions automatically)
- All subsequent plans can import `internal/dispatch` for handler registration and retry policy parsing

## Self-Check: PASSED

- All 5 created files verified on disk
- All 3 commits (bc19c5c, e7a87e0, 4597f11) verified in git log

---
*Phase: 05-job-execution*
*Completed: 2026-02-24*
