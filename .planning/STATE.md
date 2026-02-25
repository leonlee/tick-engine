# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-24)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 8 - WebSocket Dispatch and Control Plane

## Current Position

Phase: 8 of 12 (WebSocket Dispatch and Control Plane)
Plan: 1 of ?
Status: Not Started
Last activity: 2026-02-25 -- Completed Phase 7 (Two-Tier Time Wheel)

Progress: v1.0 [##########] 100% | v1.1 [####......] ~30%

## Performance Metrics

**v1.0 Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**v1.1 Velocity:**
- Total plans completed: 6
- Average duration: 4.2min
- Total execution time: 0.42 hours

**By Phase (v1.1):**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 6 - Observability Foundation | 3/3 | 12min | 4min |
| 7 - Two-Tier Time Wheel | 3/3 | 15min | 5min |
| 8 - WebSocket Dispatch and Control Plane | 0/? | -- | -- |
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
- [Phase 07]: Materializer uses PromoterNotifier when non-nil, falls back to direct dispatcher for backward compat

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
Stopped at: Completed 07-03-PLAN.md (WheelManager and Integration)
Next step: Plan Phase 8 (WebSocket Dispatch and Control Plane)
