# Phase 5: Job Execution - Context

**Gathered:** 2026-02-24
**Status:** Ready for planning

<domain>
## Phase Boundary

Jobs are claimed and executed by distributed workers with at-least-once delivery, configurable retries, timeout enforcement, and dead-letter handling. This phase builds the execution engine with an in-process handler interface; the WebSocket transport for remote executors is Phase 7.

Requirements: EXEC-01, EXEC-02, EXEC-03, EXEC-04, EXEC-07, FAIL-01, FAIL-03, FAIL-05

</domain>

<decisions>
## Implementation Decisions

### Executor Interaction Model
- **Scheduler pushes to executor** — executors never access DB directly
- **Type-filtered routing** — each executor registers which job types it can handle; scheduler routes jobs to matching executors
- **Dispatcher component** — a Dispatcher sits between scheduler and executors, decoupling scheduling logic from execution management
- **Dispatcher is embedded** in the scheduler process (not a separate service), can be extracted later
- **No executor available = immediate failure** — if no executor handles a job type, fail the job immediately (retry policy applies)
- **Direct handoff from materializer** — materializer creates jobs and hands them directly to the local Dispatcher (no separate DB poll loop)
- **Partition reassignment handles orphans** — when a node dies, the new partition owner's materializer re-processes; no separate orphan reaper needed

### Phase 5 Dispatcher Scope
- Phase 5 Dispatcher: job routing by type, in-process handler execution, retry engine, heartbeat/timeout tracking, dead-letter
- Phase 7 adds: WebSocket connection manager for remote executors, push-hints, priority, backpressure

### In-Process Handler Interface
- **Interface + func adapter** — define a `Handler` interface with `Execute(ctx, job) error`, plus `HandleFunc(...)` adapter (like http.Handler + http.HandlerFunc)
- **Automatic heartbeats** by default (Dispatcher sends on timer while handler goroutine runs)
- **Manual extend** — handler can call `ctx.ExtendTimeout()` to request more time for long-running work
- **Context cancellation** — handler receives `context.Context` cancelled on timeout/cancel; handler should respect `ctx.Done()`
- **Structured error returns** — handler returns a `Result` type with error, error code, retryable bool, and optional metadata; Dispatcher uses these for retry/dead-letter decisions

### Retry Configuration & Behavior
- **Both type defaults and schedule overrides** — task types have default retry config, individual schedules can override
- **Default policy**: 3 max attempts, exponential backoff (base 1s, max 60s), full jitter
- **Retry window enforced** — retries stop if window expires even if max attempts remain; job goes to dead-letter
- **Three failure modes** (FAIL-05): retry-with-backoff (default), fail-fast (no retries, immediate dead-letter), dead-letter-only (skip retries, straight to DLQ)

### Timeout Detection
- **Heartbeat-based via Dispatcher** — Dispatcher sends automatic heartbeats while handler runs; marks job timed out when heartbeat stops
- **Best-effort cancel** on timeout — Dispatcher sends cancel signal to executor (via context cancellation for in-process), then marks job timed out regardless of acknowledgment
- **System default timeout + schedule override** — system-wide default (e.g., 5 min), each schedule can set its own

### Dead-Letter & Replay
- **Full history captured** — original job payload, all run attempts with individual errors, timestamps, executor info, retry policy applied
- **Both individual and bulk replay** — API endpoint for replaying single dead-letter by ID, plus bulk replay by filter (tenant, schedule, error type, time range)
- **New idempotency key on replay** — replayed jobs get fresh idempotency keys, treated as distinct execution attempts
- **Configurable retention** — system default retention (e.g., 30 days), per-tenant override possible; auto-cleanup after expiry

### Node Failure Recovery
- **Re-scan and fail stale jobs** — new partition owner scans for 'running' jobs with expired heartbeats on newly-acquired partitions, marks as failed (retry policy handles rest)
- **Recover queued jobs too** — new owner re-dispatches any queued jobs from dead node's partitions
- **Phase 2 reassignment + recovery scan is sufficient** for FAIL-03

### Job Concurrency Control
- **Dispatcher enforces at dispatch time** — checks per-tenant concurrent limit before dispatching
- **Global concurrency via DB** — count running jobs per tenant from DB for cross-node accuracy
- **Backpressure policy on limit** — when tenant hits concurrency limit, apply tenant's backpressure/misfire policy (may skip or delay jobs)
- **Both per-tenant and per-executor limits** — per-tenant prevents monopolization, per-executor prevents overload; executor reports its capacity on registration

### Claude's Discretion
- Exact heartbeat interval and timeout detection thresholds
- DB query strategy for global concurrency counting (count query vs maintained counter)
- Internal Dispatcher data structures and goroutine design
- Recovery scan timing and batch sizes
- Exact retry backoff calculation implementation

</decisions>

<specifics>
## Specific Ideas

- Dispatcher pattern inspired by the concepts.md architecture: scheduler workers handle materialization, separate dispatch concern handles execution management
- Handler interface should feel like Go's http.Handler pattern — familiar to Go developers
- "Executor (embedded in business services)" from concepts.md — the in-process handler interface IS the embedding API
- concepts.md `LeaseJobs` and `StartRun` APIs map to the Dispatcher's internal claim-and-dispatch flow

</specifics>

<deferred>
## Deferred Ideas

- WebSocket transport for remote multi-language executors (Java, TypeScript) — Phase 7
- Push-hint delivery from time wheel — Phase 7
- Tenant priority levels affecting dispatch ordering — Phase 7
- Tenant saturation auto-switching to aggressive misfire policies — Phase 7
- Built-in common executors (bash script, HTTP call, gRPC call) as standalone processes — post Phase 7

</deferred>

---

*Phase: 05-job-execution*
*Context gathered: 2026-02-24*
