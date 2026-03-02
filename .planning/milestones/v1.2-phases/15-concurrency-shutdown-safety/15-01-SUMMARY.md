---
phase: 15-concurrency-shutdown-safety
plan: 01
subsystem: websocket
tags: [concurrency, channels, race-detection, goleak, stress-tests]

# Dependency graph
requires:
  - phase: 08-websocket-dispatch-and-control-plane
    provides: "ExecutorHub with register/unregister/graceExp channels, WS tests"
provides:
  - "Race-free ExecutorHub with channel-based request/response for all external methods"
  - "goleak integration detecting goroutine leaks in WS test suite"
  - "Concurrent stress tests gated behind //go:build stress"
affects: [15-concurrency-shutdown-safety]

# Tech tracking
tech-stack:
  added: [go.uber.org/goleak]
  patterns: [channel-based-single-goroutine-ownership, hubRequest-request-response, unbuffered-sync-channels]

key-files:
  created:
    - internal/wsconn/hub_stress_test.go
  modified:
    - internal/wsconn/hub.go
    - internal/wsconn/executor_conn.go
    - internal/wsconn/hub_test.go

key-decisions:
  - "Use h.done channel (not h.ctx) for shutdown signaling in external methods to avoid race on ctx field"
  - "processMessage Register case calls handleRegister directly (not via register channel) since it runs inside hub goroutine already"
  - "TestNonBlockingSendOnFullChannel converted to unit-test style to avoid writePump timing dependency"

patterns-established:
  - "hubRequest pattern: external methods send typed request with unbuffered response channel to hub goroutine"
  - "Internal methods suffixed with Internal (dispatchHintInternal) called only from hub goroutine"

requirements-completed: [CONC-01]

# Metrics
duration: 9min
completed: 2026-02-28
---

# Phase 15 Plan 01: Hub Channel-Based Concurrency Summary

**Race-free ExecutorHub using channel-based request/response pattern with unbuffered sync channels, goleak leak detection, and concurrent stress tests**

## Performance

- **Duration:** 9 min
- **Started:** 2026-02-28T03:47:20Z
- **Completed:** 2026-02-28T03:57:07Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments
- Converted all ExecutorHub external methods (DispatchHint, DispatchCommand, DrainExecutor, ConnectedExecutors) to route through hub goroutine via channel-based request/response pattern
- Routed processMessage from readPump through hub goroutine, eliminating all shared-state races from WS message handling
- All 20 existing WS tests pass under go test -race with zero data race reports
- Added goleak goroutine leak detection to test suite and 3 concurrent stress tests

## Task Commits

Each task was committed atomically:

1. **Task 1: Convert ExecutorHub to channel-based request/response pattern** - `640a4a7` (refactor)
2. **Task 2: Add concurrent stress tests with goleak integration** - `51cf703` (test)

## Files Created/Modified
- `internal/wsconn/hub.go` - Added hubRequest type, requests channel, handleRequest dispatcher, internal method variants, h.done-based shutdown signaling
- `internal/wsconn/executor_conn.go` - readPump routes messages through hub requests channel instead of direct processMessage call
- `internal/wsconn/hub_test.go` - Added goleak TestMain, converted TestNonBlockingSendOnFullChannel to unit-test style
- `internal/wsconn/hub_stress_test.go` - New file with 3 stress tests gated behind //go:build stress
- `go.mod` / `go.sum` - Added go.uber.org/goleak dependency

## Decisions Made
- Used h.done channel (not h.ctx) for shutdown signaling in external methods: h.ctx is set in Run() which races with external callers; h.done is created in constructor and safely readable from any goroutine
- processMessage Register case calls handleRegister directly instead of sending to register channel: since processMessage now runs inside the hub goroutine (via reqProcessMessage), sending to the register channel would deadlock
- Converted TestNonBlockingSendOnFullChannel from integration to unit-test style: with sequential channel-based dispatch, writePump drains sendCh between dispatches making the original timing-dependent test unreliable

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed ctx race in external methods and readPump**
- **Found during:** Task 1 (channel-based conversion)
- **Issue:** External methods and readPump accessed h.ctx.Done() but h.ctx is written by Run() goroutine, causing data races
- **Fix:** Used h.done channel (created in constructor) instead of h.ctx for shutdown signaling in all external callers
- **Files modified:** internal/wsconn/hub.go, internal/wsconn/executor_conn.go
- **Verification:** go test -race reports zero data races
- **Committed in:** 640a4a7 (Task 1 commit)

**2. [Rule 1 - Bug] Fixed potential deadlock in processMessage Register handling**
- **Found during:** Task 1 (channel-based conversion)
- **Issue:** processMessage now runs inside hub goroutine via reqProcessMessage; original code sent to h.register channel which the hub goroutine reads -- this would deadlock
- **Fix:** Changed Register case in processMessage to call handleRegister(conn) directly instead of h.register <- conn
- **Files modified:** internal/wsconn/hub.go
- **Verification:** TestExecutorRegistration and all registration tests pass
- **Committed in:** 640a4a7 (Task 1 commit)

**3. [Rule 1 - Bug] Fixed TestNonBlockingSendOnFullChannel timing dependency**
- **Found during:** Task 1 (channel-based conversion)
- **Issue:** Test relied on concurrent dispatch timing to fill sendCh; with sequential channel-based dispatch, writePump drains the channel between dispatches
- **Fix:** Converted to unit test that pre-fills sendCh and calls dispatchHintInternal directly
- **Files modified:** internal/wsconn/hub_test.go
- **Verification:** Test reliably asserts ErrExecutorOverloaded
- **Committed in:** 640a4a7 (Task 1 commit)

---

**Total deviations:** 3 auto-fixed (3 bugs)
**Impact on plan:** All fixes necessary for correctness. The ctx race and deadlock issues were inherent to the channel-based conversion. No scope creep.

## Issues Encountered
None beyond the deviations documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- ExecutorHub is now fully race-free with channel-based concurrency
- Ready for Plan 02 (shutdown safety / goroutine join) in this phase
- Blocker "ExecutorHub field access race" from STATE.md is resolved

## Self-Check: PASSED

All files exist, all commits verified.

---
*Phase: 15-concurrency-shutdown-safety*
*Completed: 2026-02-28*
