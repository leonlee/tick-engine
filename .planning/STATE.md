# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-02-21)

**Core value:** Tasks fire reliably at the right time with at-least-once delivery, even under node failures and partition rebalancing
**Current focus:** Phase 1: Schema and Domain Foundation

## Current Position

Phase: 1 of 9 (Schema and Domain Foundation)
Plan: 3 of 3 in current phase
Status: Phase Complete
Last activity: 2026-02-21 -- Completed 01-03-PLAN.md (configuration + storage infrastructure)

Progress: [███░░░░░░░] 33%

## Performance Metrics

**Velocity:**
- Total plans completed: 3
- Average duration: 3min
- Total execution time: 0.15 hours

**By Phase:**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 1 - Schema and Domain Foundation | 3/3 | 10min | 3min |

**Recent Trend:**
- Last 5 plans: 01-01 (3min), 01-02 (3min), 01-03 (4min)
- Trend: Stable

*Updated after each plan completion*

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
Recent decisions affecting current work:

- [Roadmap]: 9-phase build order derived from architecture dependency chains (schema -> leases -> API -> materialization -> executor -> time wheel -> websocket -> deps -> observability)
- [Roadmap]: Correctness path (DB-only) proven before optimization layers (time wheel, WebSocket)
- [Roadmap]: DAG definition (API + cycle detection) in Phase 3; runtime resolution deferred to Phase 8
- [01-01]: timestamptz for all timestamp columns; ULIDs as TEXT; 16 hash partitions for jobs/runs
- [01-01]: No tenant_id on leases; retry_config as JSONB in schedule_definitions
- [01-01]: Partition count resolved to 16 (powers-of-2 default, tunable at deploy time)
- [01-03]: Smart env callback for koanf maps TICK_DB_MAX_CONNS to db.max_conns (known pitfall avoided)
- [01-03]: Lease pool falls back to general DB URL if LeasePoolURL is empty
- [01-03]: Migration runner uses separate sql.Open("pgx") connection, not runtime pgxpool (goose requirement)
- [Phase 01-02]: Soft-delete restore: ScheduleState allows deleted -> active transition per CONTEXT.md
- [Phase 01-02]: No FSM for ScheduleDefinition, DeadLetter, AuditLog (immutable/terminal entities)

### Pending Todos

None yet.

### Blockers/Concerns

- [Phase 1]: sqlc vs hand-written pgx queries decision needed during storage layer implementation
- [Phase 1]: ~~Partition count initial value~~ RESOLVED: 16 partitions default (01-01)
- [Phase 2]: Fencing token enforcement pattern in pgx has limited Go-specific examples; may need proof-of-concept

## Session Continuity

Last session: 2026-02-21
Stopped at: Completed 01-03-PLAN.md (configuration + storage infrastructure) -- Phase 1 complete
Resume file: .planning/phases/01-schema-and-domain-foundation/01-03-SUMMARY.md
