---
phase: 05-job-execution
plan: 05
subsystem: dispatch
tags: [go, recovery, handler-routing, domain-model, repository, sql]

# Dependency graph
requires:
  - phase: 05-03
    provides: "Dispatcher, RecoveryScanner, DispatchRequest with HandlerRef"
  - phase: 05-02
    provides: "ClaimQueuedJobs, FindStaleRunningJobs, InsertInTx repository methods"
  - phase: 05-01
    provides: "domain.Job struct, Handler interface"
provides:
  - "domain.Job.HandlerRef field populated from DB in all read paths"
  - "InsertInTx writes handler_ref to jobs table at creation"
  - "Recovery scanner re-dispatches with correct HandlerRef from DB"
affects: [06-time-wheel, 07-websocket, 09-observability]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Denormalized handler_ref on jobs table for Dispatcher routing without schedule lookup"

key-files:
  created: []
  modified:
    - internal/domain/job.go
    - internal/repository/job.go
    - internal/dispatch/recovery.go
    - internal/dispatch/dispatcher_test.go

key-decisions:
  - "HandlerRef placed between PartitionKey and State in Job struct to match DB column ordering convention"

patterns-established:
  - "handler_ref wired through all SQL SELECT/INSERT/RETURNING clauses and scanJobRow for consistent domain hydration"

requirements-completed: [FAIL-03, EXEC-01, EXEC-02, EXEC-03, EXEC-04, EXEC-07, FAIL-01, FAIL-05]

# Metrics
duration: 2min
completed: 2026-02-24
---

# Phase 05 Plan 05: HandlerRef Wiring Summary

**Fixed broken HandlerRef data flow from DB through domain.Job to recovery scanner re-dispatch path**

## Performance

- **Duration:** 2 min
- **Started:** 2026-02-24T04:20:24Z
- **Completed:** 2026-02-24T04:22:14Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments
- Added HandlerRef field to domain.Job struct with DB column ordering convention
- Wired handler_ref through InsertInTx, ClaimQueuedJobs, FindStaleRunningJobs, and scanJobRow
- Fixed recovery scanner to use job.HandlerRef instead of job.PartitionKey proxy
- Updated recovery test to prove handlers are resolved by HandlerRef, not PartitionKey

## Task Commits

Each task was committed atomically:

1. **Task 1: Add HandlerRef to domain.Job and wire through repository** - `6f1ca1a` (feat)
2. **Task 2: Fix recovery re-dispatch and update tests** - `0d7855e` (fix)

## Files Created/Modified
- `internal/domain/job.go` - Added HandlerRef string field to Job struct
- `internal/repository/job.go` - Added handler_ref to INSERT, RETURNING, SELECT, and scanJobRow
- `internal/dispatch/recovery.go` - Changed re-dispatch from job.PartitionKey to job.HandlerRef
- `internal/dispatch/dispatcher_test.go` - Updated recovery test to register handlers by HandlerRef

## Decisions Made
- HandlerRef placed between PartitionKey and State in Job struct to match DB column ordering convention used throughout the codebase

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Phase 05 (Job Execution) is fully complete with all gaps closed
- HandlerRef data flow is end-to-end: DB -> scanJobRow -> domain.Job.HandlerRef -> RecoveryScanner -> DispatchRequest
- Ready for Phase 06 (Time Wheel) optimization layer

## Self-Check: PASSED

All files exist. All commits verified (6f1ca1a, 0d7855e).

---
*Phase: 05-job-execution*
*Completed: 2026-02-24*
