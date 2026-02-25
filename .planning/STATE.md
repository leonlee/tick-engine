# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-24)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 6 - Observability Foundation

## Current Position

Phase: 6 of 12 (Observability Foundation) -- first phase of v1.1
Plan: 1 of 2
Status: Executing
Last activity: 2026-02-25 -- Completed 06-01 (Metrics Registry and Ops Server)

Progress: v1.0 [##########] 100% | v1.1 [#.........] ~5%

## Performance Metrics

**v1.0 Velocity:**
- Total plans completed: 24
- Average duration: 4min
- Total execution time: 1.78 hours

**v1.1 Velocity:**
- Total plans completed: 1
- Average duration: 4min
- Total execution time: 0.07 hours

**By Phase (v1.1):**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 6 - Observability Foundation | 1/2 | 4min | 4min |
| 7 - Two-Tier Time Wheel | 0/? | -- | -- |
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
Stopped at: Completed 06-01-PLAN.md (Metrics Registry and Ops Server)
Next step: Execute 06-02 (Structured Logging with Context Correlation)
