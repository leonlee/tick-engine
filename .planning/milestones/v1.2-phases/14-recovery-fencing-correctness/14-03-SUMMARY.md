---
phase: 14-recovery-fencing-correctness
plan: 03
subsystem: scheduler
tags: [fencing, recovery, logging, split-brain, diagnostics]

# Dependency graph
requires:
  - phase: 14-01
    provides: RetryConfigLoader interface and NewRecoveryScanner 6-arg signature
  - phase: 14-02
    provides: SQL-level fencing in OccurrenceWriter with ErrStaleFencingToken handling
provides:
  - ScheduleRetryConfigLoader concrete implementation of dispatch.RetryConfigLoader
  - StaleFencingTokenError typed error carrying current DB fencing token
  - handleStaleFencingToken helper consolidating all 5 WARN log sites
  - Working binary (go build ./... passes)
affects: [phase-15, recovery, materializer, diagnostics]

# Tech tracking
tech-stack:
  added: []
  patterns: [typed-error-with-unwrap, helper-method-deduplication]

key-files:
  created: []
  modified:
    - internal/repository/schedule.go
    - internal/repository/occurrence.go
    - internal/scheduler/materializer.go
    - internal/scheduler/materializer_test.go
    - cmd/tick-engine/main.go

key-decisions:
  - "ScheduleRetryConfigLoader as standalone struct rather than adding to ScheduleRepository interface -- keeps interface lean"
  - "StaleFencingTokenError uses Unwrap() to preserve errors.Is(err, ErrStaleFencingToken) compatibility"
  - "handleStaleFencingToken helper consolidates 5 WARN sites to eliminate code duplication"
  - "current_token logged as string 'unknown' when typed error not available (fallback to sentinel)"

patterns-established:
  - "Typed error wrapping: Use Unwrap() to preserve sentinel error compatibility while carrying diagnostic data"
  - "Handler helper: Consolidate repeated error handling patterns into a single method with context parameter"

requirements-completed: [RECOV-01, RECOV-02, RECOV-03]

# Metrics
duration: 3min
completed: 2026-02-27
---

# Phase 14 Plan 03: Gap Closure Summary

**ScheduleRetryConfigLoader wired into recovery scanner fixing build, StaleFencingTokenError carrying current DB token for split-brain diagnostics across all 5 WARN sites**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-27T09:35:53Z
- **Completed:** 2026-02-27T09:39:29Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- Fixed build-blocking main.go wire-up by adding ScheduleRetryConfigLoader and passing it to NewRecoveryScanner
- Added StaleFencingTokenError typed error that carries current DB fencing token and unwraps to ErrStaleFencingToken
- All 5 stale fencing WARN logs now include both stale_token (node's value) and current_token (DB value) for debugging
- Consolidated duplicated error handling into handleStaleFencingToken helper method

## Task Commits

Each task was committed atomically:

1. **Task 1: Add GetRetryConfig to schedule repository and fix main.go wire-up** - `0456364` (feat)
2. **Task 2: Return current DB fencing token and add current_token to WARN logs** - `c4fe10a` (feat)

**Plan metadata:** pending (docs: complete plan)

## Files Created/Modified
- `internal/repository/schedule.go` - Added ScheduleRetryConfigLoader struct implementing dispatch.RetryConfigLoader
- `internal/repository/occurrence.go` - Added StaleFencingTokenError type; updated InsertInTx and AdvanceCheckpointInTx to return typed error with current token
- `internal/scheduler/materializer.go` - Added handleStaleFencingToken helper; updated archiveScheduleInTx; replaced 5 inline handlers with helper calls
- `internal/scheduler/materializer_test.go` - Updated stale token test to use StaleFencingTokenError; added errors.Is/errors.As verification test
- `cmd/tick-engine/main.go` - Created retryConfigLoader and passed to NewRecoveryScanner as 3rd argument

## Decisions Made
- Used standalone ScheduleRetryConfigLoader struct rather than adding GetRetryConfig to ScheduleRepository interface, keeping the interface lean and avoiding forced implementation across all consumers
- StaleFencingTokenError implements Unwrap() returning partition.ErrStaleFencingToken so all existing errors.Is checks continue working unchanged
- Consolidated all 5 stale-token handler blocks into a single handleStaleFencingToken helper method with a context string parameter to distinguish call sites
- When StaleFencingTokenError is not available (e.g., lease row deleted), current_token is logged as "unknown" rather than omitting the field

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
- cmd/tick-engine directory matched .gitignore pattern `tick-engine` (intended for binary). Used `git add -f` to force-add main.go source file. Pre-existing gitignore issue, not a plan deviation.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Phase 14 fully complete: all 3 plans executed, build passes, all tests pass
- Recovery scanner has working RetryConfigLoader wired from repository layer
- All stale fencing diagnostics include both token values for split-brain debugging
- Ready for Phase 15 (ExecutorHub field access race, goroutine shutdown)

---
*Phase: 14-recovery-fencing-correctness*
*Completed: 2026-02-27*
