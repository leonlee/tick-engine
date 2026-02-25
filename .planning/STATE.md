# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-24)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 8 - WebSocket Dispatch and Control Plane

## Current Position

Phase: 8 of 12 (WebSocket Dispatch and Control Plane)
Plan: 3 of 3
Status: In Progress
Last activity: 2026-02-25 -- Completed 08-02-PLAN.md (Executor Client)

Progress: v1.0 [##########] 100% | v1.1 [#####.....] ~40%

## Performance Metrics

**v1.0 Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**v1.1 Velocity:**
- Total plans completed: 8
- Average duration: 4.1min
- Total execution time: 0.50 hours

**By Phase (v1.1):**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 6 - Observability Foundation | 3/3 | 12min | 4min |
| 7 - Two-Tier Time Wheel | 3/3 | 15min | 5min |
| 8 - WebSocket Dispatch and Control Plane | 2/3 | 8min | 4min |
| 9 - DAG Runtime Resolution | 0/? | -- | -- |
| 10 - Backpressure | 0/? | -- | -- |
| 11 - History API | 0/? | -- | -- |
| 12 - Data Retention | 0/? | -- | -- |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
v1.0 decisions archived -- see milestones/v1.0-ROADMAP.md for full history.

v1.1 architectural constraints:
- Executors are stateless and never touch DB; scheduler owns all DB interaction
- PostgreSQL remains source of truth; memory structures rebuild from DB on restart/rebalance
- gorilla/websocket v1.5.3 selected over coder/websocket (STACK.md rationale)
- prometheus/client_golang v1.21.1 for metrics; label allowlist enforced at registration
- Desc.String() regex adapted for v1.21.1 format (curly braces, comma-separated labels)
- OpsServer exposes Handler() for httptest-based testing without port binding
- Context-based logging via WithCorrelation + LogFromContext pattern for correlation propagation
- Hot-path at DEBUG level, cold-path at INFO level per CONTEXT.md guidance
- QueueDepth gauge incremented in materializer, decremented in dispatcher (approximate, converges on restart)
- [Phase 06]: partition_id added at per-job level in recovery scanner since scanner handles multiple partitions simultaneously
- [Phase 07]: PromotionEntry defined in repository package (not scheduler) to avoid circular imports, following DueSchedule pattern
- [Phase 07]: Promoter returns PromotionEntry slices via Promote() -- decoupled from TimeWheel for WheelManager integration
- [Phase 07]: JobStateSkipped added as terminal state with queued->skipped FSM transition for dispatch-time skip tracking
- [Phase 07]: WheelConfig defaults: PromotionWindow=2m, DispatchQueueDepth=5000, RebalanceGracePeriod=45s, PromotionPollInterval=10s
- [Phase 07]: TimeWheel uses Job.CreatedAt for FIFO slot ordering and promoted map for job ID dedup
- [Phase 07]: RecoveryScanner interface defined in scheduler package to avoid circular import with dispatch
- [Phase 08]: gorilla/websocket v1.5.3 for server-side hub; hub pattern (single goroutine + channels) instead of mutex
- [Phase 08]: ResultHandler interface decouples hub from persistence layer; executor declares identity in Register, not token
- [Phase 08]: Grace period timer events flow through hub channel to prevent race with reconnect registration
- [Phase 07]: Materializer uses PromoterNotifier when non-nil, falls back to direct dispatcher for backward compat
- [Phase 08]: Non-blocking semaphore acquire for instant hint rejection at capacity; command dedup map with 10min expiry
- [Phase 08]: Client reconnect uses exponential backoff (1s start, 2x, 30s cap) with random jitter [0, backoff/2)
- [Phase 08]: TTLSeconds=0 treated as infinite TTL (never expired) for control commands

### Pending Todos

None.

### Blockers/Concerns

- Recovery path uses default retry policy instead of schedule-configured (tech debt from v1.0)
- ARCHITECTURE.md recommends coder/websocket but STACK.md (more recent) recommends gorilla -- gorilla is correct

### Quick Tasks Completed

| # | Description | Date | Commit | Directory |
|---|-------------|------|--------|-----------|
| 1 | generate git ignore file and MIT license and readme | 2026-02-24 | ceb4988 | [1-generate-git-ignore-file-and-mit-license](./quick/1-generate-git-ignore-file-and-mit-license/) |

## Session Continuity

Last session: 2026-02-25
Stopped at: Completed 08-02-PLAN.md (Executor Client)
Next step: Execute 08-03-PLAN.md (Control Plane REST API)
