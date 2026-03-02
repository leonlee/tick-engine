---
phase: 14-recovery-fencing-correctness
plan: 01
subsystem: dispatch
tags: [recovery, retry, fencing, at-least-once]

# Dependency graph
requires:
  - phase: 05-job-execution
    provides: "RecoveryScanner, Dispatcher, DispatchRequest.RetryConfig field"
provides:
  - "RetryConfigLoader interface for schedule-level retry config lookup"
  - "Recovery dispatch path populates DispatchRequest.RetryConfig from schedule"
  - "Fallback to system default RetryConfig when schedule is missing or loader errors"
affects: [14-02, 16-01]

# Tech tracking
tech-stack:
  added: []
  patterns: ["RetryConfigLoader interface for minimal schedule data fetch in recovery"]

key-files:
  created:
    - "internal/dispatch/recovery_test.go"
  modified:
    - "internal/dispatch/recovery.go"
    - "internal/dispatch/dispatcher_test.go"

key-decisions:
  - "RetryConfigLoader returns (json.RawMessage, bool, error) triple for found/not-found/error distinction"
  - "Nil retryLoader guard allows backward-compatible usage (defensive nil check)"
  - "Fallback to nil RetryConfig (system default) on both missing schedule and loader error preserves at-least-once"

patterns-established:
  - "RetryConfigLoader interface: minimal data fetch pattern -- load only what's needed from schedule, not full object"
  - "Recovery fallback pattern: WARN log + default behavior, never drop jobs"

requirements-completed: [RECOV-01]

# Metrics
duration: 3min
completed: 2026-02-27
---

# Phase 14 Plan 01: Recovery RetryConfig Propagation Summary

**Recovery scanner loads schedule's RetryConfig via RetryConfigLoader interface before dispatching recovered jobs, with WARN-level fallback to system default when schedule is missing or loader errors**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-27T09:13:02Z
- **Completed:** 2026-02-27T09:16:09Z
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments
- Recovery scanner now dispatches recovered jobs with the schedule's configured RetryConfig instead of always using system defaults
- Added RetryConfigLoader interface for minimal-fetch schedule retry config lookup
- Three new tests verify: custom config propagation, missing schedule fallback, and loader error fallback
- At-least-once delivery guarantee preserved -- jobs are never dropped regardless of schedule state

## Task Commits

Each task was committed atomically:

1. **Task 1: Add RetryConfigLoader interface and wire into RecoveryScanner** - `b5edaa2` (fix)
2. **Task 2: Add tests for recovery RetryConfig propagation and update existing tests** - `ee51728` (test)

## Files Created/Modified
- `internal/dispatch/recovery.go` - Added RetryConfigLoader interface, retryLoader field on RecoveryScanner, schedule-aware retry config lookup in reDispatchQueuedJobs
- `internal/dispatch/recovery_test.go` - New test file with 3 recovery RetryConfig tests (propagation, missing schedule, loader error)
- `internal/dispatch/dispatcher_test.go` - Updated 2 existing RecoveryScanner tests to pass new retryLoader constructor parameter

## Decisions Made
- RetryConfigLoader uses (json.RawMessage, bool, error) return signature to distinguish not-found from error, matching the plan's specification
- Added defensive nil check on retryLoader to allow backward-compatible usage if the field is not set
- Both error and not-found paths produce WARN logs with different messages for debugging, then fall back to nil RetryConfig (system default via ParseRetryPolicy)

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- RetryConfigLoader interface is ready for repository layer implementation (caller provides concrete implementation)
- Recovery path now correctly propagates retry semantics, unblocking Phase 14 Plan 02 (materializer fencing)
- All 25 dispatch package tests pass including 5 recovery scanner tests

---
*Phase: 14-recovery-fencing-correctness*
*Completed: 2026-02-27*
