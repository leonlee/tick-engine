# Phase 15: Concurrency & Shutdown Safety - Context

**Gathered:** 2026-02-28
**Status:** Ready for planning

<domain>
## Phase Boundary

Make all goroutine access patterns race-free and ensure background goroutines (DAG sweep, reaper) join cleanly on shutdown. Covers ExecutorHub field access, WebSocket connection management, and DAG/scheduler goroutine lifecycle. Does not add new features — purely correctness and safety work.

</domain>

<decisions>
## Implementation Decisions

### Synchronization Strategy
- Channel-based concurrency: single hub goroutine owns all ExecutorHub shared state
- Request/response pattern: callers send a request and block on a response channel
- Unbuffered channels for strict synchronization — no hidden backpressure
- All shared state (including metrics counters) routes through the hub — no mixing sync primitives

### Shutdown Behavior
- Background goroutines (DAG sweep, reaper) finish their current iteration before exiting (context cancellation, then wait)
- Configurable hard timeout as safety net (e.g. 30s default) — force-kills if goroutines don't join in time
- WebSocket connections: drain in-flight messages, then close gracefully with close frame
- Shutdown() returns a ShutdownTimeoutError if timeout fires, so callers can log/alert

### Race Fix Scope
- Broader proactive audit of all goroutine-shared state, not just what -race flags
- Scope includes WS/executor layer AND DAG engine/scheduler goroutines (anything that shares state with executor)
- Migrate all shared-state access to the channel-based hub pattern for consistency
- Atomic counters also route through hub — no sync/atomic exceptions

### Testing Approach
- Add uber-go/goleak for goroutine leak detection in tests
- Add concurrent stress tests that hammer the hub with parallel requests under -race
- Stress tests gated behind `//go:build stress` build tag — run on demand, not in normal test suite
- Shutdown join test uses goroutine count assertion (before/after baseline) AND timeout-based assertion (Shutdown returns within deadline)

### Claude's Discretion
- Exact hub goroutine request type design (enum, interface, etc.)
- Shutdown timeout default value
- Which specific stress test scenarios to create
- goleak integration pattern (per-test vs TestMain)

</decisions>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 15-concurrency-shutdown-safety*
*Context gathered: 2026-02-28*
