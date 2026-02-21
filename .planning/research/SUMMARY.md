# Project Research Summary

**Project:** tick-engine
**Domain:** Distributed scheduling system (Go / PostgreSQL / WebSocket)
**Researched:** 2026-02-21
**Confidence:** HIGH

## Executive Summary

Tick Engine occupies a deliberate gap in the scheduling landscape: more capable than a lightweight DB-polled scheduler (db-scheduler, Quartz) but intentionally not a full workflow orchestration engine (Temporal, Airflow). The research confirms that the right approach is a three-tier architecture — control plane (Manager API), data plane (Scheduler Worker), and execution layer (Executor) — connected through PostgreSQL as the single authoritative source of truth. The key innovation is a hybrid push-hint / pull-claim dispatch pattern over WebSocket that reduces dispatch latency to near-zero for the common case while preserving DB-authoritative correctness. No other major scheduler uses this exact pattern; it is a genuine architectural differentiator.

The Go stack is well-settled. Every library choice is HIGH confidence with strong community consensus: pgx v5 for PostgreSQL, chi v5 for HTTP routing, coder/websocket for WebSocket transport, robfig/cron v3 for cron parsing, and the standard library (log/slog, encoding/json) for logging and serialization. The time wheel is intentionally custom — no Go library meets the per-partition isolation and DB-backed rebuild requirements. Multi-tenancy and DAG dependencies must be built from the start; retrofitting tenant isolation or dependency semantics after the fact is notoriously painful.

The primary risks are not architectural uncertainty but implementation precision. Clock correctness (use DB-side `NOW()` everywhere), fencing token enforcement (on every DB write, not just lease acquisition), and partial index design for the high-churn `jobs` table must be correct from the first commit. The pitfalls research identifies 27 failure modes across 7 categories; approximately half are Phase 1 concerns that cannot be safely deferred. The build order is well-defined by dependency chains: schema first, lease infrastructure second, then control plane and materialization loop in parallel, then executor, then time wheel and WebSocket as performance layers, then dependency resolution, then observability.

## Key Findings

### Recommended Stack

The Go 1.24+ stack is unambiguous. All critical libraries are stable, actively maintained, and have no credible alternatives for this use case. The notable exception is the time wheel, where no external library satisfies the per-partition isolation and DB-rebuild requirements — a custom 50-line implementation is both sufficient and preferable. For testing, testcontainers-go with real PostgreSQL containers is mandatory: PostgreSQL-specific features (`FOR UPDATE SKIP LOCKED`, advisory locks, `LISTEN/NOTIFY`, `COPY`) cannot be validated against SQLite or mocked layers.

See `.planning/research/STACK.md` for full version matrix and anti-recommendations.

**Core technologies:**
- **Go 1.24+**: Language — goroutine-per-partition concurrency, `context.Context` propagation, `log/slog` stdlib
- **jackc/pgx v5.8.0**: PostgreSQL driver — native wire protocol, pgxpool, COPY, advisory locks, `FOR UPDATE SKIP LOCKED`
- **pressly/goose v3.26.0**: Migrations — transaction-per-migration, embeddable library, SQL + Go migrations
- **go-chi/chi v5.2.5**: HTTP router — 100% `net/http` compatible, middleware chaining, zero external deps
- **coder/websocket v1.8.14+**: WebSocket — context-aware, concurrent-safe, ping/pong, compression
- **robfig/cron v3.0.1**: Cron parsing only (not the scheduler component) — `Schedule.Next()` interface
- **Custom time wheel**: Per-partition isolation, DB-backed rebuild — no suitable external library exists
- **prometheus/client_golang v1.23.2**: Metrics — Prometheus standard, pgxpool stats, partial index health
- **go.opentelemetry.io/otel v1.40.0**: Tracing — end-to-end span propagation through WebSocket messages
- **oklog/ulid v2.1.1**: ID generation — lexicographically sortable, time-ordered, shorter than UUID
- **testcontainers-go v0.40.0+**: Integration testing — real PostgreSQL, isolated per test suite

**Deferred decisions:**
- sqlc vs hand-written pgx queries (decide during storage layer implementation)
- goccy/go-json vs stdlib (profile first; only switch if measured bottleneck)
- Separate resolver service vs co-located (start co-located, extract if CPU-bound)

### Expected Features

Tick Engine differentiates itself from existing systems through four combined capabilities no single competitor offers: multi-tenancy from v1, DAG dependencies, five-strategy misfire policies, and push-hint/pull-claim dispatch. The scope boundary (no durable execution, no data passing between jobs, no container-per-task, no web UI) must be enforced as hard limits to prevent gravitational drift toward Temporal or Airflow.

See `.planning/research/FEATURES.md` for the full feature comparison matrix and feature dependency graph.

**Must have (table stakes):**
- Cron / interval / one-time scheduling with timezone support (DST-aware)
- Schedule lifecycle: CRUD, pause, resume
- At-least-once delivery with lease-based failure detection
- Configurable retry with exponential backoff
- Task timeout enforcement via lease expiry
- Basic DAG dependencies with cycle detection (core to Tick Engine's value proposition)
- Tenant data isolation with per-tenant quotas
- Core metrics: due lag, queue depth, error rates
- Structured logging with job/tenant/partition context
- Job/run history queryable via API
- Node loss recovery via lease expiry and partition reassignment

**Should have (competitive differentiators):**
- Five misfire policies with configurable grace windows (skip, fire_now, catch_up, next_only, clamp)
- Push-hint / pull-claim dispatch over WebSocket — unique hybrid pattern
- Framework-level idempotency keys for exactly-once handler semantics
- Dead-letter queue with metadata capture and replay
- Fencing tokens for split-brain prevention (stronger than optimistic locking)
- Partition-based horizontal scaling with clean rebalance protocol
- All/any/threshold dependency resolution modes
- End-to-end distributed tracing (schedule → occurrence → job → run)
- Audit log for schedule changes and manual interventions
- Graceful drain for zero-downtime deployments

**Defer (v2+):**
- Per-tenant priority / fair-share scheduling
- Tenant-level backpressure and saturation override with hysteresis
- Cross-schedule dependencies (Airflow's ExternalTaskSensor problem — complex but valuable)
- Dependency timeouts
- Calendar-based scheduling (business days, holidays)
- Sub-second scheduling (requires fundamentally different architecture)
- Tenant self-service administration UI

### Architecture Approach

The architecture follows a clean three-tier separation: a stateless control plane (Manager) that handles all CRUD and validation, a stateful data plane (Scheduler Worker) that owns the hot path via partition leases and the two-tier time wheel, and a decoupled execution layer (Executor) that pulls and executes jobs. All tiers communicate exclusively through PostgreSQL, with WebSocket providing a best-effort hint channel from scheduler to executors. The DB as single source of truth means any tier can be restarted independently; the system is always rebuildable from DB state. The two-tier time wheel (minute-bucketed DB occurrences + memory wheel with 1-second resolution) is the primary performance mechanism, amortizing DB access over many ticks via a periodic promotion loop.

See `.planning/research/ARCHITECTURE.md` for the full schema design, component boundary diagram, and 9-phase build order.

**Major components:**
1. **Manager (Control Plane)** — Schedule CRUD, DAG validation, quota enforcement, audit logging. Stateless, horizontally scalable behind a load balancer. Communicates with scheduler workers only through DB writes.
2. **Scheduler Worker (Data Plane)** — Partition lease management, occurrence materialization loop, two-tier time wheel, job dispatch coordination, push-hint broadcasting. Stateful per partition; scaled by increasing partition count.
3. **Executor (Execution Layer)** — WebSocket client to scheduler, pull-claim loop (`FOR UPDATE SKIP LOCKED`), handler invocation, result reporting, retry engine. Scales independently of scheduler.
4. **Dependency Resolver** — Can be co-located with Scheduler Worker initially; processes job completion events, updates dependency states, releases unblocked downstream jobs.
5. **PostgreSQL (Persistence)** — Single source of truth for all state. Schema design drives correctness: fencing tokens on leases, dedupe keys on occurrences, idempotency keys on jobs, partial indexes on hot query paths.

### Critical Pitfalls

The pitfalls research identified 27 failure modes. The following 7 are Critical severity and must be addressed in Phase 1 — they cannot be safely deferred or retrofitted:

1. **Fencing token not checked on every DB write** — Wrap all state-mutating queries in a repository layer that enforces `WHERE fencing_token = $current_token`. If 0 rows affected, immediately stop processing the partition. A check only at lease acquisition allows stale holders to corrupt state after network pauses or GC pauses.
2. **Lease renewal goroutine outlives partition ownership** — Use `context.Context` cancellation for every lease-bound goroutine. Implement a partition ownership state machine (`ACQUIRING → OWNED → DRAINING → RELEASED`); the renewal goroutine only runs in `OWNED` state.
3. **Clock disagreement on "now" across nodes** — Use DB-side `NOW()` as the authoritative clock for all scheduling decisions. Never compare timestamps from different hosts directly. Log the application-to-DB clock delta on every tick; alert if it exceeds the configured grace window.
4. **Lease TTL miscalculated under clock skew** — Use DB-side time in all lease expiry checks (`WHERE expires_at < NOW()`). Never compute expiry by comparing application-side timestamps from different nodes.
5. **Cycle detection not transactional** — Perform cycle detection within a serializable transaction that locks all involved dependency rows. Re-validate the entire subgraph (not just the new edge) on every modification to prevent concurrent-update cycles.
6. **Cross-tenant dependency leaking isolation** — Enforce `tenant_id` matching on all dependency operations at both the application and DB constraint level. Dependency resolver queries must always include `AND tenant_id = $current_tenant`.
7. **Promotion window race with tick advancement** — Protect tick advancement and wheel promotion with a mutex or single-goroutine event loop. Implement a "promotion fence": items with `scheduled_time <= now` at promotion time are dispatched immediately, not inserted into the wheel.

Additional HIGH severity pitfalls for Phase 1 schema design:
- Use partial indexes (`WHERE state = 'queued'`, `WHERE state = 'due'`) on all high-volume tables to prevent index bloat from state churn
- Reserve a separate connection pool for lease renewals and health checks so materialization bursts cannot cause lease timeouts
- Apply `max_catchup` cap unconditionally on `catch_up` misfire policy; stagger catch-up materialization across ticks
- Centralize misfire grace-window comparison into a single pure function used everywhere

## Implications for Roadmap

Based on combined research, the architecture's own build-order dependency graph is the correct phase structure. The ARCHITECTURE.md section 11 defines a 9-phase order that is validated by both the feature dependency graph (FEATURES.md) and the pitfall phase mapping (PITFALLS.md). The phases below synthesize all three sources.

### Phase 1: Schema and Domain Foundation
**Rationale:** Everything depends on the database schema and domain types. Schema decisions (partial indexes, partitioning strategy, dedupe key constraints, fencing token columns) are the hardest to change later. The domain type system (state machines, enums, validation) must be established before any service code.
**Delivers:** Running goose migrations for all 9 core tables, Go domain structs for all entities, koanf-based configuration loading, pgxpool initialization with per-role pool partitioning.
**Addresses:** F-SP-1 through F-SP-5 domain models, F-MT-1 (tenant_id on every table), F-DH-1 (dependency schema)
**Avoids:** Pitfalls 2.1 (hot row contention), 2.2 (index bloat), 2.3 (pool exhaustion), 2.4 (sequential scan trap), 3.4 (partition count inflexibility), 5.1 (clock authority)

### Phase 2: Lease Infrastructure
**Rationale:** Every data plane operation is gated by partition lease ownership. Fencing tokens, renewal goroutine lifecycle, and the split-brain prevention pattern must be correct and tested before any scheduling logic is built on top.
**Delivers:** Lease table CRUD with atomic CAS acquisition, renewal goroutine with context cancellation and ownership state machine, fencing token enforcement in all writes, split-brain integration tests including simulated lease expiry.
**Addresses:** F-EM-1 (at-least-once delivery foundation), F-FH-2 (lease-based failure detection), F-FH-4 (fencing tokens)
**Avoids:** Pitfalls 3.1 (fencing token not checked), 3.2 (goroutine outlives ownership), 5.3 (TTL under skew)

### Phase 3: Control Plane (Manager API)
**Rationale:** The Manager establishes the API contracts and data shapes that the scheduler consumes. Building it before the data plane prevents the scheduler from making assumptions about schedule definition structure. DAG validation at creation time is also foundational.
**Delivers:** chi-based REST API for schedule CRUD, cron syntax and timezone validation (robfig/cron), DAG cycle detection (transactional), per-tenant quota enforcement, audit log writes, versioned schedule definitions.
**Addresses:** F-SP-1 through F-SP-7 (all scheduling primitive creation), F-MT-1 and F-MT-2 (isolation and quotas), F-OB-5 (audit log), F-DH-1 (cycle detection at creation)
**Avoids:** Pitfall 7.1 (cycle detection not transactional), 7.4 (cross-tenant dependency leak)

### Phase 4: Occurrence Materialization (DB-only)
**Rationale:** The core scheduling logic — scanning `schedule_states.next_fire_time`, computing occurrences, applying misfire policies, inserting jobs — must be validated against a real DB before the time wheel optimization is layered on. A DB-only poll loop is simpler and proves correctness.
**Delivers:** Scheduler worker loop that materializes occurrences and creates jobs on time (with poll-interval latency), misfire policy engine (all five strategies with grace window), `catch_up` cap enforcement, dedupe key unique constraint protection.
**Addresses:** F-SP-6 (misfire policies), F-EM-3 (retry policy on jobs), F-EM-4 (timeout via lease TTL)
**Avoids:** Pitfalls 1.2 (wheel drift — DB is authoritative before wheel is introduced), 5.2 (DST transitions), 6.1 (catch_up explosion), 6.2 (grace window inconsistency), 6.3 (misfire evaluated before dependencies)

### Phase 5: Executor Pull Loop
**Rationale:** Completing the end-to-end flow from schedule creation to job execution before adding transport optimizations validates the entire pipeline. The pull path is the correctness path; WebSocket is a latency optimization on top.
**Delivers:** Executor that polls DB for queued jobs using `FOR UPDATE SKIP LOCKED`, leases and executes them, reports results, implements retry engine against retry policy, moves exhausted-retry jobs to dead-letter queue.
**Addresses:** F-EM-1 (at-least-once delivery end-to-end), F-EM-2 (distributed execution), F-EM-3 (retry backoff), F-EM-6 (idempotency keys), F-EM-7 (dead-letter queue), F-FH-1 and F-FH-3 (node loss recovery)
**Avoids:** No specific new pitfalls — validates the correctness path that all later phases depend on

### Phase 6: Time Wheel Optimization
**Rationale:** Once the DB-only path is correct and tested, the memory time wheel reduces dispatch latency and DB load. Building it after correctness is proven keeps the optimization separate from the correctness logic.
**Delivers:** Per-partition memory time wheel with 1-second resolution, promotion loop (minute-bucketed DB query into memory slots), wheel rebuild on partition acquisition, reconciliation on restart, DB state-check before dispatch (prevents stale wheel entries from misfiring canceled schedules).
**Addresses:** F-EM-5 (push-hint latency prerequisite), performance at ~1000 QPS target
**Avoids:** Pitfalls 1.1 (promotion window race), 1.2 (memory wheel drift), 1.3 (slot calculation bugs), 1.4 (wheel rebuild dropping in-flight tasks)

### Phase 7: WebSocket Infrastructure
**Rationale:** WebSocket hint delivery and control commands are latency and operational improvements on top of the working pull path. The executor already falls back to polling if no hints arrive, so WebSocket is safe to add incrementally.
**Delivers:** WebSocket server in scheduler (coder/websocket), connection registry per partition, hint broadcasting with bounded per-connection channels, control command channel (pause, drain, rebalance, throttle), heartbeat/ping-pong with stale connection eviction, executor reconnect with exponential backoff + jitter, stable executor_id for reconnect state transfer.
**Addresses:** F-EM-5 (push-hint / pull-claim fully realized), F-FH-7 (graceful drain), F-MT-4 (throttle command)
**Avoids:** Pitfalls 4.1 (reconnect storm), 4.2 (half-open connections), 4.3 (message ordering and backpressure), 4.4 (executor identity confusion)

### Phase 8: Dependency Resolution
**Rationale:** DAG dependency resolution is additive — it gates job dispatch based on upstream completion but does not change the dispatch mechanism itself. Building it after the full dispatch pipeline means the completion event infrastructure is already in place.
**Delivers:** Dependency resolver (co-located with scheduler worker initially), completion event processing, all/any/threshold resolution modes with correct partial-failure handling, dependency timeout monitoring, fan-out batching with configurable depth limits, dependency state migration on schedule version changes.
**Addresses:** F-DH-1 (basic DAG), F-DH-2 (resolution modes), F-DH-3 (dependency timeouts — can ship as v2 if timeline is tight)
**Avoids:** Pitfalls 7.2 (fan-out storm), 7.3 (threshold partial failures), 7.5 (stale deps after version change)

### Phase 9: Observability and Operations
**Rationale:** Cross-cutting instrumentation is most effectively added once all code paths exist. Earlier phases should include basic structured logging; full metrics, tracing, and operational tooling is the final layer.
**Delivers:** Full Prometheus metrics suite (due lag histogram, queue depth by state/tenant, lease churn, wheel depth, WebSocket connection count, pgxpool stats), OpenTelemetry tracing with span propagation through WebSocket messages, data retention policies, operational runbook for common interventions.
**Addresses:** F-OB-1 through F-OB-6 (complete observability suite)
**Avoids:** No new pitfalls — instruments existing code paths; the metrics for pitfall detection (lease churn rate, misfire rate, queue depth) are added here

### Phase Ordering Rationale

- **Schema before everything:** Partial indexes, partition key design, and fencing token columns are foundational; changing them after data exists is painful. This is the single most important sequencing decision.
- **Leases before materialization:** Every partition-scoped operation must be fenced. Building materialization without a correct lease layer creates correctness debt that corrupts data before it can be fixed.
- **Correctness path before optimization:** DB-only materialization (Phase 4) then pull-only executor (Phase 5) before time wheel (Phase 6) or WebSocket (Phase 7). This isolates correctness concerns from performance concerns.
- **Dependency resolution after dispatch:** The dependency resolver needs completed jobs to react to. Building it before the dispatch pipeline exists creates untestable dead code.
- **Observability last:** Instrumentation is only meaningful once the code paths it instruments are stable. Early metrics would measure the wrong things.

### Research Flags

Phases likely needing deeper research during planning:

- **Phase 2 (Lease Infrastructure):** The fencing token enforcement pattern in pgx (wrapping CAS in repository methods) has limited Go-specific examples. Review pgx v5 transaction patterns and consider a proof-of-concept for the split-brain scenario before committing to the implementation approach.
- **Phase 6 (Time Wheel):** The promotion window race (pitfall 1.1) and rebuild-dropping-in-flight (pitfall 1.4) are subtle concurrency bugs. This phase warrants dedicated design review and adversarial testing before merge.
- **Phase 8 (Dependency Resolution):** Threshold-mode partial failure logic (pitfall 7.3) and cross-schedule dependency semantics are algorithmically complex. The resolver's state machine should be formally specified before implementation begins.

Phases with standard patterns (research optional):

- **Phase 1 (Schema):** PostgreSQL schema design with partial indexes and pgx migrations via goose is well-documented. Follow the schema in ARCHITECTURE.md section 8 directly.
- **Phase 3 (Manager API):** chi v5 REST APIs are well-documented. The DAG cycle detection algorithm (topological sort) is standard. No novel patterns required.
- **Phase 5 (Executor Pull Loop):** `FOR UPDATE SKIP LOCKED` batch claiming is a well-established PostgreSQL pattern. The retry engine is straightforward.
- **Phase 7 (WebSocket):** coder/websocket API is well-documented. The connection registry pattern is standard. Focus on the pitfall checklist (4.1-4.4) rather than novel design.
- **Phase 9 (Observability):** prometheus/client_golang and otel instrumentation are well-documented. Define the metric names in ARCHITECTURE.md section 10 notes.

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Stack | HIGH | All library recommendations are current, battle-tested, with specific versions verified against pkg.go.dev as of research date. No low-confidence choices on the critical path. |
| Features | HIGH | Based on systematic comparison across 5 production scheduling systems. Anti-features list is well-reasoned. The feature dependency graph in FEATURES.md is directly useful for phase planning. |
| Architecture | HIGH | The 9-phase build order in ARCHITECTURE.md section 11 is derived from actual dependency chains, not arbitrary decomposition. The schema design is grounded in PostgreSQL performance patterns at scale. |
| Pitfalls | HIGH | 27 specific failure modes with concrete prevention strategies and phase mappings. Sources are applied domain expertise from distributed systems and scheduling implementations. |

**Overall confidence:** HIGH

### Gaps to Address

- **sqlc vs hand-written pgx queries:** This decision affects developer experience significantly but not correctness. Resolve during Phase 1 storage layer implementation by prototyping both for 2-3 repository methods.
- **Partition count initial value:** ARCHITECTURE.md recommends 4-8x expected max scheduler nodes, but the right starting value for tick-engine's deployment targets is not specified in research. Decide during Phase 1 based on project's scaling targets; use virtual partitions (1024+) if unsure.
- **Dependency resolver co-location vs extraction:** Starting co-located is the right call; the trigger for extraction (CPU-bound in the same process as the materialization loop) needs a clear metric threshold. Define this during Phase 8 planning.
- **Backpressure hysteresis parameters:** The high/low watermark values and minimum hold time for backpressure override (pitfall 6.4) are not specified. These are operational parameters that must be tuned under load; document the levers clearly and expose them as configuration knobs from Phase 4 onward.
- **Authentication model for WebSocket executor connections:** Research notes mTLS or token-in-upgrade-request as options but does not commit to one. Resolve during Phase 7 planning based on deployment context (internal service mesh vs. external executors).

## Sources

### Primary (HIGH confidence)
- `.planning/research/STACK.md` — Full library version matrix, rationale, and anti-recommendations; versions verified against pkg.go.dev 2026-02-21
- `.planning/research/ARCHITECTURE.md` — 9-phase build order, complete schema design, component boundary diagram, data flow traces; grounded in Tick Engine project specification
- `.planning/research/FEATURES.md` — Feature comparison matrix across Quartz, Temporal, Airflow, db-scheduler, Celery Beat; feature dependency graph
- `.planning/research/PITFALLS.md` — 27 failure modes across 7 categories with severity ratings and phase mappings; applied to tick-engine's specific architecture

### Secondary (MEDIUM confidence)
- Temporal, Airflow, db-scheduler public documentation — Feature comparison validation
- PostgreSQL documentation on `FOR UPDATE SKIP LOCKED`, partial indexes, MVCC and autovacuum — Schema design validation
- Varghese & Lauck "Hashed and Hierarchical Timing Wheels" — Time wheel slot calculation and pitfall grounding (pitfall 1.3)

### Tertiary (LOW confidence)
- cenkalti/backoff v5 for infrastructure retries — Reasonable choice but the simple alternative (20-line inline exponential backoff) is viable; evaluate during implementation
- koanf v2 vs Viper for configuration — MEDIUM-HIGH per STACK.md; Viper is a viable fallback if koanf creates friction

---
*Research completed: 2026-02-21*
*Ready for roadmap: yes*
