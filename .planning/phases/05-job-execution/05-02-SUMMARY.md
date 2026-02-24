---
phase: 05-job-execution
plan: 02
subsystem: repository
tags: [pgx, postgresql, job-claim, skip-locked, cte, dead-letter, replay, retry, heartbeat]

# Dependency graph
requires:
  - phase: 01-schema-domain
    provides: "Job, Run, DeadLetter domain models; jobs/runs/dead_letters tables with indexes and FSMs"
  - phase: 04-occurrence-materialization
    provides: "JobRepository.InsertInTx for job creation; partition_id on Job domain struct"
  - phase: 05-job-execution
    plan: 01
    provides: "SQL migration adding last_heartbeat_at, handler_ref to jobs; replay_of, expires_at to dead_letters; partial indexes"
provides:
  - "JobRepository extended with 9 execution methods (claim, complete, fail, retry, timeout, dead-letter, heartbeat, concurrency, stale-scan)"
  - "RunRepository with 4 methods for execution attempt tracking (insert, complete, fail, list-by-job)"
  - "DeadLetterRepository with 5 methods for terminal failure management (insert, get, list, replay, cleanup)"
  - "CTE + FOR UPDATE SKIP LOCKED atomic job claiming pattern"
  - "Dynamic WHERE clause builder for dead-letter filtering with pagination"
affects: [05-job-execution, 07-websocket-executors]

# Tech tracking
tech-stack:
  added: []
  patterns: ["CTE + FOR UPDATE SKIP LOCKED for atomic job claiming", "scanJobRow/scanRunRow/scanDeadLetterRow helpers for consistent ULID parsing", "DeadLetterFilters with dynamic WHERE clause builder following AuditRepository pattern", "ReplayInTx creates new job with fresh idempotency key per CONTEXT.md"]

key-files:
  created:
    - "internal/repository/run.go"
    - "internal/repository/dead_letter.go"
  modified:
    - "internal/repository/job.go"

key-decisions:
  - "ClaimQueuedJobs sets last_heartbeat_at = NOW() during claim to establish initial heartbeat baseline"
  - "DeadLetterJob accepts jobs in failed OR timed_out state (both are pre-dead-letter terminal states)"
  - "RetryJob updates scheduled_time to retryAt so the job is picked up at the correct retry time"
  - "DeadLetterFilters: default limit 50, max 200, with COUNT(*) OVER() for total count"
  - "ReplayInTx verifies dead-letter existence before inserting new job to prevent orphaned replays"

patterns-established:
  - "scanJobRow: reusable row scanner for Job domain type with ULID parsing"
  - "scanRunRow: reusable row scanner for Run domain type with ULID parsing"
  - "DeadLetterFilters + dynamic WHERE: follows AuditFilters pattern for consistent query building"

requirements-completed: [EXEC-01, EXEC-07, FAIL-01]

# Metrics
duration: 3min
completed: 2026-02-24
---

# Phase 5 Plan 2: Execution Repositories Summary

**Repository layer for job execution lifecycle: CTE-based atomic claim with SKIP LOCKED, run attempt tracking, and dead-letter management with replay and retention cleanup**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-24T03:04:09Z
- **Completed:** 2026-02-24T03:07:31Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments
- Extended JobRepository with 9 execution methods covering the full job lifecycle (claim, complete, fail, retry, timeout, dead-letter, heartbeat, concurrency count, stale-scan)
- Created RunRepository with 4 methods for tracking individual execution attempts
- Created DeadLetterRepository with 5 methods for terminal failure inspection, replay with fresh idempotency keys, and retention cleanup
- CTE + FOR UPDATE SKIP LOCKED pattern for contention-free atomic job claiming

## Task Commits

Each task was committed atomically:

1. **Task 1: Extend JobRepository + create RunRepository** - `5a7e060` (feat)
2. **Task 2: Create DeadLetterRepository** - `50721ec` (feat)

## Files Created/Modified
- `internal/repository/job.go` - Extended with 9 execution methods (ClaimQueuedJobs, UpdateHeartbeat, CompleteJob, FailJob, RetryJob, TimeoutJob, DeadLetterJob, CountRunningForTenant, FindStaleRunningJobs) plus scanJobRow helper
- `internal/repository/run.go` - New RunRepository with InsertRun, CompleteRun, FailRun, ListByJobID plus scanRunRow helper
- `internal/repository/dead_letter.go` - New DeadLetterRepository with InsertInTx, GetByID, ListForTenant, ReplayInTx, DeleteExpired plus DeadLetterFilters struct and scan helpers

## Decisions Made
- ClaimQueuedJobs sets `last_heartbeat_at = NOW()` during the claim CTE so the initial heartbeat baseline is established atomically with the state transition to running
- DeadLetterJob accepts jobs in `failed` or `timed_out` state since both are valid pre-dead-letter terminal states per the JobTransitions FSM
- RetryJob updates `scheduled_time` to the computed `retryAt` so the job appears at the correct position in the claim ordering
- DeadLetterFilters enforces limit bounds (default 50, max 200) to prevent unbounded queries
- ReplayInTx verifies the dead-letter entry exists and belongs to the tenant before creating the new job, preventing orphaned replay jobs

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- All three repository interfaces (JobRepository, RunRepository, DeadLetterRepository) are ready for the Dispatcher (Plan 03) to consume
- ClaimQueuedJobs provides the recovery scan entry point for partition reassignment
- RunRepository.ListByJobID enables building full execution history for dead-letter metadata
- DeadLetterRepository.ReplayInTx enables the dead-letter replay API endpoint

## Self-Check: PASSED

- All 3 files verified on disk
- All 2 commits (5a7e060, 50721ec) verified in git log

---
*Phase: 05-job-execution*
*Completed: 2026-02-24*
