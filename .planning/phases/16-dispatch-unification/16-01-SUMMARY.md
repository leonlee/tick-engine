---
phase: 16-dispatch-unification
plan: 01
subsystem: dispatch
tags: [go-interface, backpressure, websocket, queue-depth, adapter-pattern]

# Dependency graph
requires:
  - phase: 15-concurrency-shutdown
    provides: "Race-free ExecutorHub with channel-based single-goroutine pattern"
provides:
  - "JobDispatcher interface: Dispatch(ctx, DispatchRequest) error"
  - "QueueDepthTracker injection into in-process Dispatcher via SetDepthTracker"
  - "WSDispatcher adapter converting DispatchRequest to HintMessage"
  - "HintDispatcher narrow interface for testable hub abstraction"
affects: [16-02-caller-migration, dispatch-queue, recovery-scanner]

# Tech tracking
tech-stack:
  added: []
  patterns: ["JobDispatcher interface for transport-agnostic dispatch", "Narrow interface (HintDispatcher) for dependency inversion", "Setter injection (SetDepthTracker) for backward-compatible field addition"]

key-files:
  created:
    - "internal/dispatch/ws_dispatcher.go"
    - "internal/dispatch/ws_dispatcher_test.go"
  modified:
    - "internal/dispatch/dispatcher.go"
    - "internal/dispatch/dispatcher_test.go"

key-decisions:
  - "JobDispatcher interface returns error (not void) enabling callers to react to dispatch failures"
  - "SetDepthTracker setter pattern (not constructor change) preserves backward compatibility with all existing callers"
  - "HintDispatcher narrow interface imports wsconn.HintMessage directly (no type duplication, no circular imports)"
  - "Nil depthTracker falls back to direct Prometheus gauge for backward compatibility"

patterns-established:
  - "JobDispatcher: unified interface for in-process and WebSocket dispatch paths"
  - "Setter injection: SetDepthTracker follows existing SetCompletionHook pattern"

requirements-completed: [DISP-01, DISP-02]

# Metrics
duration: 4min
completed: 2026-03-02
---

# Phase 16 Plan 01: Interface & Tracker Summary

**JobDispatcher interface with QueueDepthTracker consolidation and WSDispatcher adapter for transport-agnostic dispatch**

## Performance

- **Duration:** 4 min
- **Started:** 2026-03-02T04:54:59Z
- **Completed:** 2026-03-02T04:59:40Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments
- Defined JobDispatcher interface (`Dispatch(ctx, DispatchRequest) error`) as the unified dispatch abstraction
- Injected QueueDepthTracker into in-process Dispatcher, consolidating direct Prometheus gauge calls in handleSuccess and handleDeadLetter
- Created WSDispatcher adapter that converts DispatchRequest to HintMessage and routes through ExecutorHub
- Both Dispatcher and WSDispatcher satisfy JobDispatcher with compile-time interface checks
- Changed Dispatcher.Dispatch from void to error return, enabling callers to detect dispatch failures

## Task Commits

Each task was committed atomically:

1. **Task 1: Define JobDispatcher interface, inject QueueDepthTracker** - `3a9bdd1` (test) + `952855e` (feat)
2. **Task 2: Create WSDispatcher adapter** - `e5f58f5` (test) + `84e4c52` (feat)

_Note: TDD tasks have separate test and implementation commits (RED -> GREEN)_

## Files Created/Modified
- `internal/dispatch/dispatcher.go` - Added JobDispatcher interface, depthTracker field, SetDepthTracker setter, Dispatch returns error, consolidated queue depth tracking
- `internal/dispatch/dispatcher_test.go` - Added QueueDepthTracker success/dead-letter tests, no-handler error return test, compile-time interface check
- `internal/dispatch/ws_dispatcher.go` - New WSDispatcher adapter with HintDispatcher narrow interface
- `internal/dispatch/ws_dispatcher_test.go` - Field mapping, success, error propagation tests

## Decisions Made
- JobDispatcher interface returns error (not void) so callers can react to dispatch failures (no-handler case)
- SetDepthTracker setter injection preserves backward compatibility -- NewDispatcher signature unchanged
- HintDispatcher narrow interface imports wsconn.HintMessage directly (no type duplication avoids maintenance burden; no circular imports exist between dispatch and wsconn)
- Nil depthTracker falls back to direct observability.QueueDepth gauge for backward compatibility until all callers inject tracker

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered
None

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- JobDispatcher interface and both implementations ready for Plan 02 caller migration
- RecoveryScanner, Materializer, and DispatchQueue consumer can be migrated to accept JobDispatcher instead of *Dispatcher
- QueueDepthTracker wiring in main.go needed (Plan 02 scope)

## Self-Check: PASSED

All 4 files exist. All 4 commits verified. Both compile-time interface checks present.

---
*Phase: 16-dispatch-unification*
*Completed: 2026-03-02*
