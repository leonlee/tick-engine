---
phase: 08-websocket-dispatch-and-control-plane
plan: 01
subsystem: websocket
tags: [gorilla-websocket, websocket, hub-pattern, read-write-pump, least-loaded-routing, grace-period]

# Dependency graph
requires:
  - phase: 06-observability-foundation
    provides: WebSocketConnections gauge metric, AllowedLabels allowlist
  - phase: 07-two-tier-time-wheel
    provides: DispatchQueue channel for hint dispatch integration
provides:
  - WSMessage envelope and all message types (Register, Hint, Result, Command, Ack variants)
  - TokenValidator interface and StaticTokenValidator with constant-time comparison
  - ExecutorHub with channel-based run loop, registration, routing, grace periods
  - ExecutorConn with read/write pump goroutines and ping/pong heartbeat
  - WebSocketConfig and ControlConfig sections in config
  - DispatchHint and DispatchCommand for sending messages to executors
  - ResultHandler interface for decoupling hub from persistence layer
affects: [08-02 executor-client, 08-03 control-plane, 09 dag-runtime, 10 backpressure]

# Tech tracking
tech-stack:
  added: [gorilla/websocket v1.5.3]
  patterns: [hub-pattern, read-write-pump, non-blocking-channel-send, grace-period-timer]

key-files:
  created:
    - internal/wsconn/messages.go
    - internal/wsconn/messages_test.go
    - internal/wsconn/auth.go
    - internal/wsconn/auth_test.go
    - internal/wsconn/hub.go
    - internal/wsconn/hub_test.go
    - internal/wsconn/executor_conn.go
    - internal/wsconn/executor_conn_test.go
  modified:
    - internal/config/config.go
    - go.mod
    - go.sum

key-decisions:
  - "TTLSeconds int64 for ControlCommand JSON instead of time.Duration custom marshaling"
  - "StaticTokenValidator returns empty executor ID -- executor declares identity in Register message"
  - "Hub uses graceExp channel for timer expiry events to avoid race conditions in select loop"
  - "routeHint does not check tags (hint has no tag requirements in current protocol) -- tags are on executor for future use"
  - "ResultHandler interface decouples hub from DB layer, delegating persistence to callers"

patterns-established:
  - "Hub pattern: single goroutine + channels for thread-safe state, no mutex on executor map"
  - "Read/write pump: two goroutines per connection, write pump serializes all outbound messages"
  - "Non-blocking send with select/default to prevent write pump starvation on slow executors"
  - "Grace period via time.AfterFunc pushing executor ID to hub channel for safe processing"

requirements-completed: [WSKT-01, WSKT-02, WSKT-04]

# Metrics
duration: 5min
completed: 2026-02-25
---

# Phase 8 Plan 1: WebSocket Infrastructure Summary

**Server-side WebSocket hub with gorilla/websocket v1.5.3, least-loaded routing, 30s grace period reconnect, and pre-shared token auth**

## Performance

- **Duration:** 5 min
- **Started:** 2026-02-25T10:40:32Z
- **Completed:** 2026-02-25T10:46:23Z
- **Tasks:** 2
- **Files modified:** 11

## Accomplishments
- Complete WebSocket message protocol with 7 message types and JSON envelope serialization
- ExecutorHub managing connections via channel-based run loop with least-loaded hint routing
- Grace period holds in-flight hints for 30s on disconnect and restores them on reconnect
- Auth token validation with constant-time comparison rejects unauthorized WebSocket upgrades
- WebSocketConfig and ControlConfig sections added to config with sensible defaults and validation

## Task Commits

Each task was committed atomically:

1. **Task 1: WebSocket message types, auth validator, and config section** - `6cbd0d9` (feat)
2. **Task 2: ExecutorHub and ExecutorConn with read/write pumps, registration, routing, and grace period** - `c11c593` (feat)

## Files Created/Modified
- `internal/wsconn/messages.go` - WSMessage envelope, 7 message types, EncodeMessage/DecodeMessage helpers
- `internal/wsconn/messages_test.go` - Round-trip serialization tests for all message types
- `internal/wsconn/auth.go` - TokenValidator interface, StaticTokenValidator with constant-time compare
- `internal/wsconn/auth_test.go` - Token validation tests (valid, invalid, empty)
- `internal/wsconn/hub.go` - ExecutorHub with registration, routing, grace periods, dispatch, drain
- `internal/wsconn/hub_test.go` - Integration tests: registration, routing, grace, auth, drain, overflow
- `internal/wsconn/executor_conn.go` - ExecutorConn with read/write pumps, ping/pong, tag matching
- `internal/wsconn/executor_conn_test.go` - Table-driven tag matching tests
- `internal/config/config.go` - WebSocketConfig and ControlConfig sections with defaults and validation
- `go.mod` - Added gorilla/websocket v1.5.3
- `go.sum` - Updated checksums

## Decisions Made
- Used `TTLSeconds int64` in ControlCommand instead of custom Duration JSON marshaling for simplicity
- StaticTokenValidator returns empty executor ID since executors declare identity in Register message
- Hub uses a dedicated `graceExp` channel for timer expiry events, ensuring grace period and reconnect cannot race
- ResultHandler interface decouples the hub from the dispatch/persistence layer
- routeHint currently skips tag-based filtering on hint (hint has no tag field); tags are executor-declared for future routing extensions

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Server-side WebSocket infrastructure complete and tested
- Ready for Plan 02 (executor client with reconnect backoff) and Plan 03 (control plane REST API)
- ExecutorHub.DispatchHint and DispatchCommand are the integration points for downstream plans

---
*Phase: 08-websocket-dispatch-and-control-plane*
*Completed: 2026-02-25*
