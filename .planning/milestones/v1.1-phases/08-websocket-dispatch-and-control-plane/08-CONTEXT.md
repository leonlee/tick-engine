# Phase 8: WebSocket Dispatch and Control Plane - Context

**Gathered:** 2026-02-25
**Status:** Ready for planning

<domain>
## Phase Boundary

Executors receive job dispatch hints over persistent WebSocket connections to the scheduler. Operators control the system (pause/resume/drain) via push commands over the same WebSocket infrastructure. Executors are stateless and never touch DB. The actual job execution runtime is a separate concern — this phase covers the dispatch and control messaging layer.

</domain>

<decisions>
## Implementation Decisions

### Dispatch strategy
- Least-loaded routing: scheduler tracks in-flight hint count per executor, dispatches to the one with fewest
- Minimal hint payload: job ID + schedule ID + execution timestamp — executor calls back for full job details if needed
- Ack required: executor must ack each received hint within a timeout; if no ack, scheduler reassigns to another executor
- Concurrent execution: each executor has a configurable concurrency limit; scheduler respects this for least-loaded calculation

### Executor identity & auth
- Token-based auth in WebSocket upgrade request headers (pre-shared token or JWT)
- Persistent executor ID: each executor has a configured name/ID that survives restarts; reconnections are recognized as the same executor
- Capability tags: executors declare tags on connect for targeted dispatch routing (e.g., 'gpu', 'region-us')
- Post-connect Register message: after WS connect, executor sends Register with its ID, tags, and concurrency limit; scheduler acks with session info

### Control plane commands
- CLI wrapping HTTP API: operators use a CLI tool that calls REST endpoints on the scheduler; scheduler translates to WebSocket pushes
- Drain supports both targeted (`--executor=<id>`) and fleet-wide (`--all`) — stops new work, lets in-flight complete
- Pause/resume at both schedule level (`--schedule=<id>`) and system level (`--all`) — surgical or fleet-wide control
- Sync ack + async status: HTTP response immediately confirms command accepted (with command_id); operator can poll for completion status
- All control commands carry command_id, version, and TTL for idempotent delivery

### Failure & reconnect semantics
- Heartbeat-based liveness: ping/pong every 15s, 3 consecutive misses (45s) = connection dead
- Grace period for in-flight hints: on disconnect, hold in-flight hints for 30s; if executor reconnects within grace, it resumes; if grace expires, reassign to another executor
- Session resume on reconnect: executor re-registers with persistent ID, scheduler restores in-flight hints, executor reports results for work completed while disconnected
- Exponential backoff with jitter for reconnect: start at 1s, double each attempt, cap at 30s, add random jitter to prevent thundering herd

### Claude's Discretion
- WebSocket library/framework choice
- Message serialization format (JSON, protobuf, etc.)
- Internal data structures for executor registry and in-flight tracking
- Exact heartbeat implementation details
- HTTP API route design for control endpoints

</decisions>

<specifics>
## Specific Ideas

- Executors never access the database — they are pure WebSocket clients that receive hints and report results
- The hint is intentionally minimal (job ID + schedule ID + timestamp) — this keeps the WebSocket messages small and the executor stateless
- Reconnect behavior must be automatic and seamless — the system should self-heal without operator intervention
- Control commands use command_id + version + TTL to ensure idempotent delivery even across retries

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope

</deferred>

---

*Phase: 08-websocket-dispatch-and-control-plane*
*Context gathered: 2026-02-25*
