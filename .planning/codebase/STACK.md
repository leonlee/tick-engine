# Technology Stack

**Analysis Date:** 2026-02-21

## Project Status

This is a **pre-implementation distributed scheduling system** currently in the design phase. No runtime code has been written yet. The architecture specification is documented in `/Users/lee/Workspace/oss/tick-engine/concepts.md`.

## Languages

**Primary:**
- To be determined - Not yet selected

**Secondary:**
- To be determined - No secondary language selected yet

## Runtime

**Environment:**
- To be determined - Architecture supports polyglot service model

**Package Manager:**
- To be determined - Depends on language selection

## Frameworks

**Core:**
- No frameworks selected yet

**Testing:**
- To be determined - Will align with language choice

**Build/Dev:**
- To be determined - No build system configured

## Architecture Direction

Based on `concepts.md`, the implementation will use:

**Service Model:**
- **Manager Service**: CRUD API, definition management, validation, DAG checks, quota enforcement
- **Scheduler Service**: Occurrence materialization, misfire policy, dedupe, job enqueue
- **Executor Service**: Embedded in business services, pulls jobs, executes handlers, reports results
- **Dependency Resolver**: Standalone service or co-located with scheduler workers

**Communication Pattern:**
- Durable store (database) as source of truth
- Push hints via persistent connections (WebSocket or gRPC) for job dispatch
- Pull-claim pattern: executors pull and lease jobs from durable store

**Data Persistence:**
- Durable relational database required
- Schema defined in `concepts.md` (tenants, schedule_definitions, schedule_states, occurrences, jobs, runs, dependencies, dependency_states, leases, retry_policies, dead_letters)

**Indexing Strategy:**
- Optional dual-layer indexing: DB time buckets + in-memory time wheel
- Primarily O(log N) or O(1) access to due occurrences per partition

## Key Dependencies

**Critical:**
- Database driver (type TBD)
- Connection pooling library (type TBD)
- Time/cron expression library (for schedule computation)
- Lease management/distributed locking primitive

**Infrastructure:**
- Message queue or event stream (optional, for hints/signaling)
- Observability/metrics library
- Logging framework

## Configuration

**Environment:**
- Database connection parameters
- Tenant and quota configuration
- Lease TTL and renewal intervals
- Batch sizes and promotion windows
- Time wheel tick size (if memory-indexed variant)

**Build:**
- Build system: Not yet selected
- Configuration files: None yet

## Platform Requirements

**Development:**
- Language runtime (TBD)
- Database (local or containerized)
- Build tooling (TBD)

**Production:**
- Multi-node horizontally scalable deployment
- Durable relational database (PostgreSQL, MySQL, or equivalent)
- Persistent storage for schedule definitions, jobs, and audit logs
- Target: ~1000 QPS per node with graceful horizontal scale-out

## Storage Schema Overview

Core entities from `concepts.md` schema:

- `tenants`: Isolation boundaries for schedules and quotas
- `schedule_definitions`: Immutable/versioned schedule specs (one_time, cron, interval)
- `schedule_states`: Mutable state (active, paused, disabled, deleted)
- `occurrences`: Concrete time instances (due, materialized, skipped)
- `jobs`: Concrete tasks with payload and state (queued, leased, running, succeeded, failed, deadletter, canceled)
- `runs`: Execution attempts with retry tracking
- `dependencies`: DAG edges between schedules/jobs
- `dependency_states`: Resolution status for dependent jobs
- `leases`: Ownership tokens for partitions and in-flight jobs
- `retry_policies`: Backoff and retry configuration
- `dead_letters`: Terminal storage for exhausted retries

## Observability

**Planned Metrics:**
- Due lag
- Job latency
- Retry rates
- Misfire counts
- Lease churn
- Queue depth

**Tracing:**
- Schedule → Occurrence → Job → Run chain tracing
- Audit log for schedule changes and manual interventions

---

*Stack analysis: 2026-02-21*
*Note: This is a design-phase project with no implementation code yet.*
