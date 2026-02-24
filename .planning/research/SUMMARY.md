# Project Research Summary

**Project:** tick-engine v1.1 Runtime Engine
**Domain:** Distributed scheduling system — runtime execution layer additions to an existing 17.8k LOC Go engine
**Researched:** 2026-02-24
**Confidence:** HIGH

## Executive Summary

Tick-engine v1.1 transforms an already-shipped distributed scheduler (v1.0) from a DB-polling dispatch model into a memory-accelerated, WebSocket-push runtime engine. The project builds on a solid Go/PostgreSQL foundation (pgx v5, chi v5, Raft for consensus, partition leasing with fencing tokens) and adds eight coherent feature areas: a two-tier time wheel, WebSocket push-hint/pull-claim dispatch, DAG runtime resolution, backpressure with tenant isolation, control plane commands, Prometheus observability, structured logging correlation, job/run history API, and TTL-based data retention. The key architectural principle that must be preserved throughout is that PostgreSQL remains the authoritative source of truth — all memory structures are caches that rebuild from DB on restart or rebalance.

The recommended approach is to add only two external dependencies (gorilla/websocket v1.5.3 and prometheus/client_golang v1.21.1) and implement everything else as custom code extending the existing stack. The time wheel (~150 lines), DAG resolver (~50 lines), and backpressure extension are domain-specific enough that no library adequately handles per-partition isolation, DB-backed promotion, and rebalance reconciliation. The build order is dictated by a clear dependency chain: structured logging and metrics first (cross-cutting foundation), then the time wheel (replaces the materializer's hot path), then WebSocket dispatch (builds on wheel as hint source), then DAG resolution and backpressure (layer onto dispatch), and finally the leaf features (control plane, history API, data retention) which are additive with no upstream dependencies.

The primary risks are correctness risks at integration boundaries, not architectural unknowns. Three of the seven critical pitfalls involve modifying the existing materializer/dispatcher/partition manager trio — the highest-value, most-tested code in v1.0. The time wheel promotion race with the existing ticker loop, wheel entries that ignore concurrent schedule state changes, and the WebSocket write goroutine blocking control commands are all bugs that appear only under load and are invisible in unit tests. These must be addressed by design (single event loop for promotion+tick, mandatory DB re-check before dispatch, separate priority channels for hints vs. commands) rather than retroactively.

## Key Findings

### Recommended Stack

The v1.0 stack is locked and validated. v1.1 adds exactly two new external dependencies. gorilla/websocket v1.5.3 is selected over coder/websocket because tick-engine's serialized write-pump pattern (one goroutine reads, one writes, coordinated via channels) already eliminates the concurrent-write constraint that makes coder/websocket advantageous — and gorilla's unarchived status (new maintainers joined mid-2024, v1.5.3 released 2025) and massive ecosystem adoption (Kubernetes, Grafana, ArgoCD) make it the lower-risk choice. prometheus/client_golang v1.21.1 is the industry-standard Prometheus client with label-based dimensionality that maps directly to tick-engine's tenant/partition/handler_ref observability needs; OpenTelemetry metrics SDK adds unnecessary complexity for what is ultimately a Prometheus endpoint.

Note: ARCHITECTURE.md section 4.7 recommends coder/websocket, but STACK.md contains the more recent and detailed analysis — gorilla/websocket is the correct selection. This discrepancy is noted for the implementation plan.

**Core technologies (new for v1.1):**
- gorilla/websocket v1.5.3: Scheduler-to-executor persistent connections — battle-tested, unarchived, trivial chi integration via standard http.HandlerFunc
- prometheus/client_golang v1.21.1: Prometheus metrics export — industry standard, label-aware, zero-config scraping
- Custom time wheel (`internal/timewheel`): Per-partition O(1) timer — no library satisfies partition isolation + DB promotion + rebuild-on-rebalance
- Custom DAG resolver (`internal/dag`): Runtime all/any/threshold dependency evaluation — 30-50 lines of state-machine counting, not graph traversal
- stdlib log/slog (existing): Correlation logging via `slog.With()` — already in use, no second logging path needed

**Locked v1.0 stack (unchanged):** Go 1.25, pgx v5.8.0, chi v5.2.5, goose v3.26.0, koanf v2.3.2, robfig/cron v3.0.1, ulid v2.1.1, hashicorp/raft v1.7.3, golang.org/x/time v0.14.0, serialx/hashring.

### Expected Features

**Must have (table stakes — milestone is incomplete without these):**
- Two-tier time wheel: per-partition memory wheel (60 slots, 1s tick) with DB minute-bucket promotion and rebalance reconciliation
- WebSocket dispatch: persistent executor connections, push-hint messages (best-effort), pull-claim from DB (authoritative), reconnect with fallback polling
- DAG runtime resolution: dependency state tracking, completion propagation, "all" gate (all upstreams must succeed)
- Backpressure: executor admission control, tenant concurrent job enforcement, materializer queue-depth throttle
- Control plane: pause/resume via push channel, drain command for graceful shutdown
- Observability metrics: due lag histogram, job latency, retry rate, misfire count, lease churn, queue depth gauge, Prometheus /metrics endpoint
- Structured logging: correlation fields (tenant_id, schedule_id, job_id, run_id) on all hot-path log lines, JSON in production
- History API: list jobs with filtering, list runs with filtering, job detail with full run history
- Data retention: TTL cleanup for completed jobs/runs (30d default), dead letters (90d), audit log (365d)

**Should have (high value, ship if time permits):**
- DAG "any" and "threshold" gates (differentiators with no equivalent in comparable schedulers)
- Dependency timeouts (prevents permanent blocking from failed upstreams)
- Rebalance command (explicit vs. passive via lease expiry — minutes faster)
- Command idempotency (command_id, version, TTL on all control commands)
- Executor connection registry with health and load tracking
- Backpressure metrics (backpressure_events_total) and queue depth gauge

**Defer to v1.2:**
- Per-tenant saturation override and WebSocket backpressure signaling (F-BP-4, F-BP-5)
- Throttle command with in-memory override map (F-CP-4)
- Schedule execution summary endpoint (F-HIST-4)
- Per-tenant retention periods (F-RET-4)
- Distributed tracing (OpenTelemetry) — defer until runtime is stable
- Table partitioning with pg_partman for retention at very high volume

**Anti-features (explicitly excluded per PROJECT.md):**
- Redis or third-tier cache between memory wheel and DB
- Sub-second tick precision
- gRPC transport
- Guaranteed/at-least-once hint delivery (hints are deliberately best-effort)
- Dynamic DAG modification at runtime
- Job preemption
- XCom-style data passing between dependent jobs
- Automated scaling decisions in the control plane
- Built-in dashboard UI

### Architecture Approach

v1.1 evolves the existing layered architecture by adding six new packages and modifying three existing ones. The materializer changes from "scan DB -> create jobs -> dispatch directly" to "scan DB -> create jobs -> insert into wheel", with the wheel owning dispatch timing. WebSocket dispatch is a second parallel path alongside the existing in-process handler path — applications using tick-engine as an embedded library continue to work unchanged. The DB remains the single source of truth: wheels rebuild from DB on rebalance, DAG states are persisted in a new `dependency_states` table (hash-partitioned to match the existing 16-partition schema), and control plane commands are persisted to DB before being pushed over WebSocket.

**New packages:**
1. `internal/timewheel` — Per-partition circular buffer (60 slots, 1s tick), promotion loop from DB minute-buckets, rebalance reconciliation; depends on partition manager events
2. `internal/wsconn` — Connection manager, read/write-pump goroutines, two-channel dispatch (hints vs. commands), ping/pong liveness
3. `internal/dag` — Runtime dependency resolver: on job completion, evaluate all/any/threshold gate, transition blocked jobs to queued
4. `internal/metrics` — Prometheus metric definitions with custom registry (not global, for testability); pgxpool stats collector
5. `internal/history` — Read-only job/run query service with cursor-based pagination and composite DB indexes
6. `internal/retention` — Background goroutine with batched DELETE+LIMIT+sleep; configurable per-table TTLs

**Modified existing packages:** `internal/scheduler` (materializer uses wheel inserter), `internal/dispatch` (adds WebSocket push-hint path), `internal/partition` (emits partition-gained/lost events)

**Startup order:** metrics registry -> dispatcher (modified) -> recovery scanner (modified) -> WebSocket manager (new) -> time wheel manager (new) -> DAG resolver (new) -> materializer (modified) -> API router (new routes) -> history service (new) -> retention cleaner (new) -> HTTP server

### Critical Pitfalls

1. **Time wheel promotion race with existing Materializer ticker** — Two independent tickers drift; jobs promoted after wheel has advanced past their slots fire one rotation late (60s). Fix: single goroutine event loop serializing promotion and tick advancement; dispatch immediately any items with scheduledTime <= now at promotion time rather than inserting into already-past slots.

2. **Wheel ignores concurrent schedule state changes from Manager API** — Paused or cancelled schedules fire once after the change if already promoted. Fix: mandatory lightweight DB re-check (`SELECT state FROM schedule_states`) before dispatching any wheel entry; or in-process invalidation channel for same-node mutations.

3. **WebSocket write goroutine blocks on slow executor, starving control commands** — gorilla/websocket forbids concurrent writes; single write pump with hints and commands in the same channel means a backed-up hint queue delays pause/drain commands by seconds or indefinitely. Fix: separate bounded channels — hint channel (drop-on-full, bounded at 100; hints are best-effort), command channel (priority, bounded at 10); 5s write deadlines on all writes.

4. **DAG cycle created by concurrent schedule updates bypassing READ COMMITTED isolation** — Two concurrent updates each pass validation independently, creating a cycle A->B->A; runtime resolver then hangs permanently. Fix: SERIALIZABLE transaction (or SELECT FOR UPDATE on affected subgraph) for cycle detection; mandatory dependency wait timeout as defense-in-depth.

5. **Prometheus metric cardinality explosion from schedule_id/job_id labels** — 100 tenants x 1000 schedules x 50 handlers = 5M time series; Prometheus memory explodes and dashboards become unusable. Fix: label allowlist enforced at registration time; only bounded labels (tenant_id, handler_ref, state, policy); keep schedule_id/job_id in logs only.

6. **Retention DELETE blocks active job polling queries** — Bulk DELETE generates WAL, triggers autovacuum, causes I/O contention that degrades lease renewals and job polling. Fix: batched deletes (LIMIT 1000, sleep between batches); ANALYZE after each batch; evaluate table partitioning (partition-drop is instant, no WAL, no autovacuum) at 5M+ row threshold.

7. **Backpressure oscillation between normal and degraded mode** — Single threshold causes rapid toggling (sawtooth queue depth pattern). Fix: two-threshold hysteresis (activate at 80%, deactivate only at 40%); minimum hold time of 60s once activated; per-tenant isolation so one saturated tenant does not affect others.

## Implications for Roadmap

Based on the combined research, suggested phase structure (7 phases):

### Phase 1: Structured Logging and Observability Foundation
**Rationale:** Cross-cutting concern that every subsequent phase must emit correctly from day one. Retrofitting correlation fields and metrics into already-merged code is expensive and creates inconsistency. The Prometheus label allowlist must exist before any metric is registered — it is a code review gate, not an implementation detail.
**Delivers:** `internal/metrics` package with custom Prometheus registry and metric definitions (due lag, job latency, retry, misfire, lease churn, queue depth, WS connections); `slog.With()` correlation helpers; `/metrics` endpoint on chi router; pgxpool stats collector.
**Addresses:** F-LOG-1, F-LOG-2, F-LOG-3, F-OBS-7; instrumentation hooks for F-OBS-1 through F-OBS-5 that later phases will call
**Avoids:** Metric cardinality explosion (Pitfall 5) — label allowlist defined and enforced at this phase; future inconsistency in log correlation fields

### Phase 2: Two-Tier Time Wheel
**Rationale:** The foundational runtime change that WebSocket dispatch, DAG resolution, and backpressure all depend on. The materializer's hot path must be restructured before any other feature modifies it, to avoid concurrent refactoring conflicts. The tick coordination design (single event loop vs. independent tickers) must be settled before a single line of wheel code is written.
**Delivers:** `internal/timewheel` package (circular buffer, promotion loop, rebalance reconciliation); modified `internal/scheduler/materializer.go` (WheelInserter interface replaces direct Dispatcher call); partition gained/lost events from `internal/partition/manager.go`; DB minute-bucket index via goose migration.
**Addresses:** F-TW-1, F-TW-2, F-TW-3, F-TW-4; configurable promotion window for F-TW-5
**Avoids:** Promotion race (Pitfall 1) — single event loop design; wheel ignores state changes (Pitfall 2) — mandatory DB re-check at dispatch; note table partitioning decision for retention (evaluate during this schema migration)
**Uses:** pgxpool (existing), metrics from Phase 1, slog correlation from Phase 1

### Phase 3: WebSocket Dispatch and Control Plane
**Rationale:** The wheel fires; WebSocket delivers. These two features share the write-pump architecture and the two-channel (hints vs. commands) design decision. Building them together prevents discovering the goroutine-blocks-on-slow-executor pitfall after the fact. Control plane commands reuse the same WebSocket channel — they belong in the same phase to get the channel architecture right once.
**Delivers:** `internal/wsconn` package (connection manager, write pumps, two-channel priority dispatch, ping/pong); hybrid dispatch path in Dispatcher (in-process OR WebSocket hint); `/ws/executor` endpoint; pause/resume commands (F-CP-1), drain command (F-CP-2), command idempotency (F-CP-5); executor connection registry (F-WS-5); backpressure capacity tracking via heartbeat acks.
**Addresses:** F-WS-1, F-WS-2, F-WS-3, F-WS-4, F-WS-5, F-CP-1, F-CP-2, F-CP-5
**Avoids:** Write goroutine blocking (Pitfall 3) — two-channel priority design built from day one
**Uses:** gorilla/websocket v1.5.3 (new), time wheel as hint source (Phase 2), metrics from Phase 1

### Phase 4: DAG Runtime Resolution
**Rationale:** Semi-independent of WebSocket but needs the Dispatcher completion hook that Phase 3 solidifies. New `dependency_states` table (hash-partitioned, matching existing 16-partition schema) and new `pending_deps`/`dep_failed` job states require auditing all state-checking queries across the codebase — a focused phase reduces regression risk.
**Delivers:** `internal/dag` package; `dependency_states` table migration; `pending_deps`/`dep_failed` job states in domain/job.go; "all" gate (must-have), "any" gate (should-have), "threshold" gate (should-have), dependency timeout sweep (should-have); completion hook in Dispatcher.handleSuccess().
**Addresses:** F-DAG-1, F-DAG-2, F-DAG-3, F-DAG-4, F-DAG-5, F-DAG-6
**Avoids:** Concurrent cycle creation (Pitfall 4) — SERIALIZABLE transaction for cycle detection + mandatory dependency timeout; threshold partial failure edge case — early fail when (M - failed_count) < threshold
**Uses:** Dispatcher completion hook (Phase 3), metrics from Phase 1

### Phase 5: Backpressure
**Rationale:** A synthesis feature — meaningful only after wheel (dispatch rate source), WebSocket (capacity reporting via heartbeat), and materializer (queue depth check) all exist. With all three in place, hysteresis-based backpressure can be designed correctly the first time rather than retrofitted.
**Delivers:** Materializer queue-depth throttle (F-BP-3); per-tenant saturation detection via CountQueuedForTenant; WebSocket capacity tracking from executor heartbeat acks; hysteresis thresholds (high-water 80%, low-water 40%, 60s minimum hold time); backpressure metrics (F-OBS-6); structured warning logs on state transitions.
**Addresses:** F-BP-1 (extension of existing semaphore), F-BP-2 (extension of existing tenant check), F-BP-3, F-BP-5; defers F-BP-4 per-tenant saturation override to v1.2
**Avoids:** Backpressure oscillation (Pitfall 7) — hysteresis and minimum hold time are requirements, not options

### Phase 6: History API
**Rationale:** Purely additive — no existing components change. Placed after Phase 3 when the dispatch path is stable and job/run tables have settled into their final v1.1 state (including `pending_deps` state from Phase 4). New DB indexes added via migration.
**Delivers:** `internal/history` package; `GET /v1/history/jobs`, `GET /v1/history/jobs/{id}`, `GET /v1/history/jobs/{id}/runs`, `GET /v1/history/runs`; cursor-based pagination (ULID-ordered); composite indexes on (tenant_id, created_at, schedule_id); schedule execution summary endpoint (F-HIST-4).
**Addresses:** F-HIST-1, F-HIST-2, F-HIST-3, F-HIST-4
**Uses:** Existing chi router, pgx, response/pagination helpers, TenantRequired middleware

### Phase 7: Data Retention
**Rationale:** Last because it deletes data that the history API was just built to expose — this ordering ensures retention is tested against history queries to confirm it does not corrupt historical views. The partitioning vs. DELETE decision (deferred from Phase 2) is finalized here based on observed data volume.
**Delivers:** `internal/retention` package; batched DELETE goroutine with configurable TTLs (jobs 30d, dead letters 90d, audit log 365d); ANALYZE after batches; per-tenant retention groundwork; decision documented on table partitioning threshold (5M rows).
**Addresses:** F-RET-1, F-RET-2, F-RET-3; defers F-RET-4 per-tenant retention to v1.2
**Avoids:** Retention DELETE blocking polling (Pitfall 6) — batch + LIMIT + ANALYZE strategy enforced

### Phase Ordering Rationale

- Logging and metrics first: Every phase emits to them from its first commit. The label allowlist is a code review gate that must precede any metric registration.
- Time wheel before WebSocket: The wheel is the hint source. Without it, WebSocket dispatch devolves into the same DB polling that v1.0 already does, making WebSocket pointless.
- WebSocket and control plane together: They share the write-pump architecture and the two-channel design decision. Separating them would require re-architecting the write pump mid-flight.
- DAG after dispatch stabilizes: Auditing `pending_deps` state handling across all job-state-checking queries is cleaner once the dispatch path has stopped changing.
- Backpressure after all three inputs exist: Hysteresis thresholds cannot be designed correctly until wheel rate, WebSocket capacity, and materializer queue depth all exist.
- History and retention as leaf features: They operate on a stable, fully-instrumented dataset and have no effect on the core dispatch path.

### Research Flags

Phases likely needing deeper research during planning:

- **Phase 2 (Time Wheel):** The tick coordination design is subtle — specifically the handoff between the Materializer's existing `time.Ticker` goroutine-per-partition pattern and the new wheel advancement loop. Review `Materializer.processPartition()` flow carefully before writing any code. The single-event-loop recommendation needs to be validated against the existing goroutine-per-partition model to confirm it does not serialize what should run in parallel.
- **Phase 3 (WebSocket + Control Plane):** The rebalance command (F-CP-3, should-have) requires coordinating Raft FSM, partition Manager, and WheelManager in a specific order. This interaction needs a sequence diagram before implementation to avoid introducing split-brain during explicit rebalance.
- **Phase 4 (DAG Resolution):** The SERIALIZABLE transaction approach for cycle detection may interact non-trivially with PostgreSQL's serialization failure retry behavior. The existing cycle detection in `internal/service/dag.go` may need targeted changes rather than wholesale wrapping in a serializable TX. Validate the approach with a concurrency test (10 goroutines adding random edges) before committing.

Phases with standard patterns (skip additional research):
- **Phase 1 (Logging/Metrics):** prometheus/client_golang and slog.With() are extremely well-documented. Implementation is mechanical.
- **Phase 6 (History API):** CRUD read layer over existing tables using existing chi/pgx stack. Cursor-based pagination pattern is established in the codebase.
- **Phase 7 (Retention):** Batched DELETE with LIMIT is a standard PostgreSQL pattern; no novel design needed.

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Stack | HIGH | Only two new dependencies; both are well-established, verified versions, with clear alternatives documented and rejected with rationale. Discrepancy between STACK.md and ARCHITECTURE.md on WebSocket library is resolved in favor of STACK.md. |
| Features | HIGH | Features are precisely scoped against the existing v1.0 codebase with specific file/method references (e.g., materializer.go:300, dispatcher.go:148-212). Must-have/should-have/defer tiers are opinionated and justified. |
| Architecture | HIGH | Based on direct codebase analysis of all `internal/` packages; component boundaries and startup/shutdown sequence verified against actual code structure. Six new packages with clear responsibility boundaries. |
| Pitfalls | HIGH | Pitfalls identified from codebase analysis with specific line references; recovery strategies and phase mappings provided. Seven critical pitfalls all have concrete prevention designs. |

**Overall confidence:** HIGH

### Gaps to Address

- **WebSocket library choice inconsistency:** STACK.md recommends gorilla/websocket; ARCHITECTURE.md section 4.7 recommends coder/websocket. Gorilla is the correct choice (STACK.md rationale is more recent and detailed). The ARCHITECTURE.md section should be treated as superseded for this decision.
- **Metrics /metrics endpoint access control:** PITFALLS.md flags that per-tenant queue depth exposed via `/metrics` could leak tenant information. The decision to either remove tenant_id from metrics labels or protect the endpoint with authentication must be made in Phase 1 before any metrics are registered.
- **Table partitioning timing:** PITFALLS.md recommends evaluating table partitioning during Phase 2 schema migration (because adding it later requires a table rewrite), but FEATURES.md defers pg_partman to v1.2. The resolution: evaluate and document the 5M-row threshold trigger during Phase 2 schema design, even if the partition migration itself is deferred.
- **Rebalance command sequence:** F-CP-3 (rebalance command) is scoped as "should-have" in Phase 3 but requires Raft coordination across nodes. The interaction with wheel rebuild (F-TW-4) needs a sequence diagram before Phase 3 implementation begins to confirm it is safe to include.

## Sources

### Primary (HIGH confidence)
- Existing codebase: `internal/dispatch/dispatcher.go`, `internal/scheduler/materializer.go`, `internal/partition/manager.go`, `internal/dispatch/recovery.go`, `internal/domain/job.go`, `internal/service/dag.go` — direct code analysis confirming integration points and line-level references
- gorilla/websocket GitHub (v1.5.3 confirmed unarchived, maintained, 2025 release) — library selection
- prometheus/client_golang GitHub (v1.21.1 stable release confirmed March 4, 2025) — library selection
- Go official slog documentation — structured logging patterns
- PostgreSQL partitioning documentation — retention strategy evaluation

### Secondary (MEDIUM confidence)
- Ratas hierarchical timer wheel (Snellman) — timing wheel design theory and slot calculation
- AWS builders library: "Avoiding Insurmountable Queue Backlogs" — backpressure patterns and materializer-level throttle design
- Airflow trigger rules (Astronomer docs) — DAG gate comparison for "all/any/threshold" scope
- Prometheus labels best practices (CNCF 2025) — cardinality guidance for label allowlist design
- PostgreSQL MVCC and dead tuples documentation — retention DELETE impact analysis

### Tertiary (LOW confidence)
- Go WebSocket community forum 2025 — gorilla vs. coder/websocket community consensus (supporting STACK.md recommendation)
- Resilience patterns in distributed systems (Technori 2026) — backpressure hysteresis validation

---
*Research completed: 2026-02-24*
*Ready for roadmap: yes*
