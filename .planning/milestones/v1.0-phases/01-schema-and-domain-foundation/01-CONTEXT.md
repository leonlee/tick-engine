# Phase 1: Schema and Domain Foundation - Context

**Gathered:** 2026-02-21
**Status:** Ready for planning

<domain>
## Phase Boundary

Database schema and Go domain layer as the single source of truth for all subsequent phases. Includes all core tables, Go domain structs with state machines, goose migrations, dual connection pools, and application configuration. No runtime behavior — just the foundation everything builds on.

</domain>

<decisions>
## Implementation Decisions

### State machine design
- Strict FSM with explicit transition tables per entity type — invalid transitions return errors
- Rich branching states for jobs/runs (queued, running, paused, cancelled, timed_out, succeeded, failed, dead_lettered as distinct states)
- Granular occurrence states: pending, fired, skipped_misfire, caught_up, clamped — each misfire outcome is a distinct state
- Lease as first-class entity with its own FSM (acquired, active, released, expired, fenced)
- Tenant lifecycle states: active, suspended, deactivated — suspended tenants' schedules don't fire
- Transitions enforced in Go domain layer only (not at DB level) — DB stores whatever Go writes
- State transition history captured via audit_log table only, not on entities themselves
- Per-entity version field for optimistic concurrency control (UPDATE ... WHERE version = X)
- Soft delete for schedules — deleted state is reversible, schedules can be restored
- Dead letter is terminal — replay creates a new job with a reference back to the dead letter entry
- Transition tables defined as simple map constants: map[State][]State per entity type
- Shared ErrInvalidTransition error type with fields for entity type, from-state, to-state

### Schema conventions
- JSONB for user-defined payloads, config blobs, and metadata; normalized tables for core relational data
- Soft-deleted records excluded by default in repository layer (WHERE deleted_at IS NULL); callers opt-in to see deleted
- Incremental index strategy: Phase 1 includes structural indexes (PKs, FKs, unique constraints); later phases add performance indexes for their query patterns
- PostgreSQL native table partitioning on high-volume tables (jobs, runs)
- Audit log is truly immutable — append-only, no updates, no deletes; compliance via retention policies

### Partition model
- Fixed partition count set at deploy time (change requires migration)
- Hash of schedule ID determines partition assignment — uniform distribution across partitions
- Partition assignment computed at query time from hash(schedule_id) % partition_count — no partition_id column stored on rows

### Config structure
- TOML config file for defaults, environment variables override any value
- Env var prefix: TICK_ (e.g., TICK_DB_URL, TICK_LEASE_TTL, TICK_LOG_LEVEL)
- Fail fast at startup — validate all required config on boot, crash immediately with clear error on invalid config

### Claude's Discretion
- Timestamp handling strategy (timestamptz vs timestamp + tz column) based on DST/timezone requirements
- Table/column naming conventions based on schema size
- Migration file structure (single vs logical groups)
- Default partition count based on typical distributed scheduler deployments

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

*Phase: 01-schema-and-domain-foundation*
*Context gathered: 2026-02-21*
