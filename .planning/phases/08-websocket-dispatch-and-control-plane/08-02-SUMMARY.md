---
phase: 08-websocket-dispatch-and-control-plane
plan: 02
subsystem: websocket
tags: [gorilla-websocket, websocket, executor-client, reconnect-backoff, concurrency-limiter, command-dedup]

# Dependency graph
requires:
  - phase: 08-websocket-dispatch-and-control-plane
    plan: 01
    provides: WSMessage envelope, message types (Register, Hint, Result, Command, Ack variants), EncodeMessage/DecodeMessage helpers
provides:
  - HintHandler interface for pluggable executor-side job execution
  - CommandHandler interface for optional control command handling
  - ExecutorClient with automatic reconnection, exponential backoff + jitter
  - Persistent executor ID registration on every connect/reconnect
  - Semaphore-based concurrency limiting with accepted/rejected hint acks
  - Command dedup map for idempotent delivery
  - TTL expiry check for stale commands
affects: [08-03 control-plane, 09 dag-runtime, 10 backpressure]

# Tech tracking
tech-stack:
  added: []
  patterns: [exponential-backoff-jitter, semaphore-concurrency, command-dedup-map, client-write-pump]

key-files:
  created:
    - internal/wsexecutor/handler.go
    - internal/wsexecutor/handler_test.go
    - internal/wsexecutor/client.go
    - internal/wsexecutor/client_test.go
  modified: []

key-decisions:
  - "Non-blocking semaphore acquire for hint capacity check -- rejected hints get immediate HintAck with status rejected"
  - "Command dedup uses in-memory map with periodic cleanup (10min max age, 1min cleanup interval)"
  - "TTL check uses TTLSeconds > 0 guard so commands with TTLSeconds=0 are never expired (infinite TTL)"
  - "writePump goroutine per session with dedicated sendCh for serialized outbound message writes"

patterns-established:
  - "Client reconnect loop: connectWithBackoff -> runSession -> reconnect on session error"
  - "Exponential backoff with jitter: start at InitialBackoff, double each attempt, cap at MaxBackoff, add random [0, backoff/2)"
  - "Semaphore-based concurrency: non-blocking select on buffered channel for capacity check"
  - "Command dedup: map[command_id]time.Time with periodic cleanup goroutine"

requirements-completed: [WSKT-01, WSKT-03, WSKT-04]

# Metrics
duration: 3min
completed: 2026-02-25
---

# Phase 8 Plan 2: Executor Client Summary

**Reconnecting WebSocket executor client with exponential backoff, semaphore-based concurrency limiting, hint dispatch to HintHandler, and command dedup for idempotent delivery**

## Performance

- **Duration:** 3 min
- **Started:** 2026-02-25T10:49:03Z
- **Completed:** 2026-02-25T10:52:26Z
- **Tasks:** 1
- **Files modified:** 4

## Accomplishments
- HintHandler and CommandHandler interfaces for pluggable executor-side job execution and control command handling
- ExecutorClient with automatic reconnection using exponential backoff (1s start, 2x, 30s cap) plus random jitter [0, backoff/2)
- Persistent executor ID re-registration on every connect/reconnect for seamless session resume
- Semaphore-based concurrency limiting rejects hints when at MaxConcurrent capacity
- Command dedup map prevents duplicate execution; TTL expiry rejects stale commands
- 9 comprehensive tests covering registration, hint dispatch, capacity rejection, reconnect, backoff timing, dedup, TTL expiry, and context cancellation

## Task Commits

Each task was committed atomically:

1. **Task 1: HintHandler interface and ExecutorClient with reconnect, registration, and hint dispatch** - `d9a0ddb` (feat)

## Files Created/Modified
- `internal/wsexecutor/handler.go` - HintHandler and CommandHandler interfaces, HintResult struct
- `internal/wsexecutor/handler_test.go` - HintResult struct field verification tests
- `internal/wsexecutor/client.go` - ExecutorClient with reconnection, hint dispatch, command handling, writePump
- `internal/wsexecutor/client_test.go` - 8 tests with mock scheduler server using httptest + gorilla/websocket

## Decisions Made
- Non-blocking semaphore acquire (select with default) for instant hint rejection when at capacity, rather than blocking the read loop
- Command dedup uses in-memory map with periodic cleanup every 1 minute, entries expire after 10 minutes
- TTL check guards on TTLSeconds > 0 so zero-TTL commands are never expired (treated as infinite TTL)
- writePump goroutine per session with dedicated sendCh channel, matching the server-side pattern from Plan 01
- DurationMs auto-measured from HandleHint call if handler returns 0, providing a fallback timing mechanism

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Executor client complete and tested, ready for integration with Plan 03 (control plane REST API)
- HintHandler interface ready for application-level job execution implementations
- CommandHandler interface ready for drain/pause/resume command handling
- ExecutorClient.Run() is the single entry point for executor processes

---
*Phase: 08-websocket-dispatch-and-control-plane*
*Completed: 2026-02-25*
