# Pitfalls Research: v1.1 Runtime Engine

**Domain:** Adding time wheel, WebSocket dispatch, DAG resolution, observability, backpressure, control plane, structured logging, history API, and data retention to an existing distributed scheduling engine (17.8k LOC Go, PostgreSQL)
**Researched:** 2026-02-24
**Confidence:** HIGH (domain expertise + codebase analysis + verified patterns)

---

## Critical Pitfalls

### Pitfall 1: Time Wheel Promotion Race with Existing Materializer Tick Loop

**What goes wrong:**
The existing `Materializer.Run()` uses a `time.NewTicker(cfg.TickSize)` to drive the materialization loop (materializer.go:115-128). When the time wheel is layered on top, a second ticker drives wheel advancement. These two tickers drift relative to each other. A job is promoted from the DB minute-bucket into the memory wheel at slot T+2, but by the time promotion completes, the wheel tick has already advanced past T+2. The job sits in the wheel until the next full rotation (or forever in a non-wrapping wheel). Under load, promotion batches take longer, widening the race window.

**Why it happens:**
The materializer currently owns the entire lifecycle: query due schedules, compute occurrences, insert jobs, dispatch. Adding a memory wheel creates a second time-driven path that must coordinate with the existing ticker. Developers treat the wheel as an independent optimization without integrating it into the existing tick coordination.

**How to avoid:**
- Use a single goroutine event loop (channel-based) that serializes both promotion and tick advancement. Do not use two independent `time.Ticker` instances.
- After each promotion batch, check for tasks with `scheduledTime <= now` and dispatch them immediately rather than inserting into already-passed slots.
- The existing `Materializer.tick()` method (materializer.go:137-150) should become the coordination point: wheel promotion happens within the same tick cycle, not as a parallel goroutine.

**Warning signs:**
- Sporadic jobs fire exactly one wheel rotation late (e.g., 60s late in a 60-slot wheel)
- Lateness correlates with promotion batch size
- Problem appears under load but not in unit tests with mock clocks

**Phase to address:**
Time Wheel phase -- the very first phase of v1.1. The tick coordination design must be settled before any wheel code is written.

---

### Pitfall 2: Memory Wheel Ignores Schedule State Changes from Manager API

**What goes wrong:**
The existing Manager API (handler/schedule.go) can pause, resume, cancel, or update schedules at any time. These mutations go to the DB. But once an occurrence is promoted into the memory wheel, the wheel has no mechanism to learn that the schedule was paused. The wheel fires the job anyway. The user pauses a schedule and still sees it execute once.

This is particularly dangerous because the existing `processPartition` (materializer.go:153-177) only checks the fencing token, not the schedule's current state. If the wheel bypasses `processPartition` and dispatches directly, the schedule state check is skipped entirely.

**Why it happens:**
The memory wheel is designed as a "read-ahead cache" of the DB, but unlike a cache, it has no invalidation path. The existing system has no pub/sub or event bus between the Manager API and the Scheduler loop -- they communicate only through the DB.

**How to avoid:**
- Before dispatching any job from the wheel, perform a lightweight DB check: `SELECT state FROM schedule_states WHERE schedule_id = $1 AND partition_id = $2`. This is a point read on a primary key and costs <1ms.
- Alternatively, introduce an in-process invalidation channel: when the Manager API mutates a schedule on this node, publish the schedule_id to a channel that the wheel consumes to remove stale entries. This only covers same-node mutations; cross-node mutations still require the DB check.
- Keep wheel entries minimal (occurrence_id + scheduled_time only); resolve full context from DB at dispatch time.

**Warning signs:**
- Paused schedules still fire once after pause
- Canceled one-time tasks execute despite cancellation
- Tests that mock the clock but not the Manager API pass, but integration tests fail

**Phase to address:**
Time Wheel phase. The DB re-check on dispatch must be in the first implementation. The invalidation channel can be deferred to the WebSocket/Control Plane phase.

---

### Pitfall 3: WebSocket Push-Hint Goroutine Blocks on Slow Executor, Starving Control Commands

**What goes wrong:**
The existing `Dispatcher.Dispatch()` (dispatcher.go:148-212) is non-blocking -- it uses a semaphore (`d.sem`) and returns immediately if capacity is full. The WebSocket push-hint channel introduces a new write path. If the scheduler sends hints faster than an executor consumes them, the per-connection write goroutine blocks on `conn.WriteMessage()`. Since gorilla/websocket does not support concurrent writes (it panics on concurrent write attempts), a single write goroutine handles both hints and control commands (pause/drain/rebalance). When the hint write blocks, control commands are also blocked. An operator sends "drain" but the executor never receives it because the hint queue is backed up.

**Why it happens:**
Gorilla/websocket has a well-documented limitation: `Close` and `WriteControl` can be called concurrently with other methods, but `WriteMessage` cannot. Developers use a single write pump goroutine (the standard pattern), but put both hints and commands into the same channel without priority separation.

**How to avoid:**
- Use a per-connection bounded channel for hints: `hintChan := make(chan Hint, 100)`. If the channel is full, drop the hint (hints are best-effort by design per PROJECT.md: "Push-hint / pull-claim dispatch pattern (hints are best-effort, DB lease is authoritative)").
- Use a separate priority channel for control commands: `cmdChan := make(chan Command, 10)`. The write pump goroutine selects from cmdChan first, then hintChan.
- Set write deadlines: `conn.SetWriteDeadline(time.Now().Add(5*time.Second))`. If the deadline fires, close the connection and force reconnect.
- Monitor per-connection hint queue depth as a Prometheus metric.

**Warning signs:**
- Control commands (pause, drain) take >5s to take effect
- Scheduler goroutine count grows unboundedly (blocked write goroutines)
- Memory usage on scheduler grows linearly with number of slow executors

**Phase to address:**
WebSocket Transport phase. The two-channel pattern (hints vs. commands) must be the architecture from day one, not retrofitted.

---

### Pitfall 4: DAG Cycle Created by Concurrent Schedule Updates Bypassing Existing Cycle Detection

**What goes wrong:**
The existing `DAGValidator` (service/dag.go) performs cycle detection at schedule creation time. It queries the current dependency graph, adds the proposed edge, and checks for cycles. But two concurrent requests can each pass validation independently: Request 1 adds A->B (no cycle), Request 2 adds B->A (no cycle yet because A->B is not committed). Both commit, creating the cycle A->B->A. The dependency resolver then enters an infinite wait or deadlock.

This is specifically dangerous in v1.1 because the DAG resolution phase adds **runtime** enforcement. In v1.0, cycles were only a definition-time concern. In v1.1, a cycle means jobs are permanently stuck in `pending` with no timeout (unless configured).

**Why it happens:**
The existing cycle detection runs within a regular transaction (not serializable). PostgreSQL's default `READ COMMITTED` isolation level allows both transactions to read the same snapshot of the dependency table, missing each other's uncommitted inserts.

**How to avoid:**
- Perform cycle detection within a `SERIALIZABLE` transaction, or use `SELECT ... FOR UPDATE` on all rows in the affected subgraph to create a serialization point.
- Add a periodic background cycle detection sweep (every 60s) as a safety net. If a cycle is found, mark affected jobs as `failed` with error "dependency cycle detected".
- Implement a dependency wait timeout (mandatory, not optional): if a job has been in `pending` dependency state for longer than `max_dependency_wait`, mark it as `failed`. This prevents infinite hangs even if a cycle slips through.

**Warning signs:**
- Jobs stuck in `pending` state for longer than any configured timeout
- Dependency resolver logs show circular references in resolution attempts
- Problem only occurs under concurrent schedule modifications (hard to reproduce)

**Phase to address:**
DAG Resolution phase. The serializable transaction for cycle detection should be implemented first, before the runtime resolver. The background sweep and mandatory timeout are defense-in-depth.

---

### Pitfall 5: Metric Cardinality Explosion from tenant_id + schedule_id + handler_ref Labels

**What goes wrong:**
The existing codebase logs `tenant_id`, `schedule_id`, `job_id`, and `handler_ref` as structured log fields (visible throughout dispatcher.go and materializer.go). When adding Prometheus metrics, developers naturally reuse these as label values: `job_dispatch_total{tenant_id="X", schedule_id="Y", handler_ref="Z"}`. With 100 tenants, 1000 schedules, and 50 handlers, this creates 5,000,000 time series. Prometheus ingestion slows, memory consumption explodes, and the monitoring system itself becomes the bottleneck -- exactly when you need it most.

**Why it happens:**
The existing `slog` structured logging uses these fields for debugging, and they are extremely useful for log correlation. Developers assume the same fields should appear on metrics. But logs are sampled/rotated while metrics are retained as time series. The cardinality constraints are fundamentally different.

**How to avoid:**
- Metrics use only bounded labels: `tenant_id` (bounded by tenant count), `handler_ref` (bounded by handler count), `state` (bounded by enum), `misfire_policy` (bounded by enum). Never use `schedule_id`, `job_id`, `run_id`, or `occurrence_id` as metric labels.
- Use histograms for latency distribution (not per-entity gauges).
- Define a label allowlist in code and enforce it with a custom `prometheus.Registerer` wrapper that rejects metrics with non-allowlisted labels.
- Add a Prometheus alert on `prometheus_tsdb_symbol_table_size_bytes` to detect cardinality growth early.
- Keep `schedule_id` and `job_id` in logs only, where they are invaluable for debugging.

**Warning signs:**
- Prometheus memory usage grows faster than data volume
- `prometheus_tsdb_head_series` exceeds 100K and climbing
- Grafana dashboards become slow or unresponsive
- Prometheus scrape duration exceeds 10s

**Phase to address:**
Observability phase. The label allowlist must be defined before any metric is registered. Enforce as a code review checklist item.

---

### Pitfall 6: Retention DELETE Jobs Block Active Job Polling Queries

**What goes wrong:**
The data retention feature adds periodic `DELETE FROM jobs WHERE state IN ('succeeded', 'dead_lettered') AND updated_at < NOW() - interval 'N days'`. This DELETE acquires row-level locks. Meanwhile, executors poll for jobs using `SELECT ... FROM jobs WHERE partition_key = $1 AND state = 'queued' ... FOR UPDATE SKIP LOCKED` (the existing pattern from recovery.go:170). On PostgreSQL, `FOR UPDATE SKIP LOCKED` skips rows locked by other transactions, but the DELETE's row locks on completed jobs can still cause contention on the shared index pages and trigger sequential scans as the planner's statistics become stale from the bulk mutation.

More critically, a large DELETE (millions of rows) generates massive WAL traffic and dead tuples. Autovacuum kicks in aggressively, and the combination of DELETE + VACUUM can saturate I/O, degrading all queries including lease renewals. The lease renewal pool (which the existing `postgres.Pools.Lease` was specifically designed to isolate) can still be affected by shared I/O contention.

**Why it happens:**
The existing system has no retention -- jobs and runs accumulate forever. Adding retention as a simple `DELETE` cron job seems straightforward but ignores PostgreSQL's MVCC behavior: DELETEs mark tuples as dead but don't reclaim space, and the subsequent autovacuum competes for I/O with the hot path.

**How to avoid:**
- Use PostgreSQL table partitioning by time (daily or weekly) for the `jobs` and `runs` tables. Retention becomes `ALTER TABLE jobs DETACH PARTITION jobs_20260220` followed by `DROP TABLE jobs_20260220`. Detach is fast, drop is a metadata operation. No dead tuples, no vacuum, no I/O contention.
- If partitioning is too invasive for the existing schema, use batched deletes with explicit limits: `DELETE FROM jobs WHERE ctid IN (SELECT ctid FROM jobs WHERE state IN (...) AND updated_at < $1 LIMIT 1000)`. Run every 30s with a 1000-row limit. This keeps transactions short and avoids I/O spikes.
- Schedule retention jobs during low-traffic windows if the workload has predictable troughs.
- Always run `ANALYZE` after batch deletes to keep the query planner's statistics fresh for the job polling queries.

**Warning signs:**
- Job polling latency spikes periodically (correlates with retention job schedule)
- `pg_stat_user_tables.n_dead_tup` for `jobs` table spikes after retention runs
- Lease renewal failures during retention windows
- `EXPLAIN ANALYZE` on job polling shows Seq Scan during retention

**Phase to address:**
Data Retention / Observability phase (last phase). But the table partitioning decision should be evaluated during the Time Wheel phase schema migration, because adding partitioning later requires a table rewrite.

---

### Pitfall 7: Backpressure Override Oscillation Between Normal and Degraded Mode

**What goes wrong:**
The existing system has tenant quotas (checked in dispatcher.go:170-190 via `CountRunningForTenant`). v1.1 adds backpressure that overrides misfire policies to `skip` or `next_only` under saturation. The system detects queue depth > high watermark, switches to skip mode, queue depth drops, system detects queue depth < high watermark, switches back to normal mode, queue spikes again. The system oscillates between modes at high frequency, making it impossible for operators to predict which schedules will be affected.

**Why it happens:**
The backpressure detection uses a single threshold without hysteresis. This is the classic thermostat problem: binary on/off control around a single setpoint causes rapid cycling.

**How to avoid:**
- Implement hysteresis with two thresholds: activate backpressure at `high_watermark` (e.g., 80% queue capacity), deactivate only when queue drops below `low_watermark` (e.g., 40%). The gap prevents oscillation.
- Add a minimum hold time: once backpressure is activated, it stays active for at least 60 seconds regardless of queue depth.
- Make backpressure per-tenant, not global. Only the saturated tenant has its policies overridden. The existing `CountRunningForTenant` in the dispatcher provides the per-tenant signal.
- Log every backpressure state transition with reason, affected tenant, and timestamp for post-incident analysis.

**Warning signs:**
- Backpressure state toggles more than once per minute
- Metrics show sawtooth patterns in queue depth
- Operators cannot explain why some schedules were skipped and others were not

**Phase to address:**
Backpressure / WebSocket Transport phase. The hysteresis design must be specified before implementation.

---

## Technical Debt Patterns

Shortcuts that seem reasonable but create long-term problems when adding v1.1 features to the existing v1.0 codebase.

| Shortcut | Immediate Benefit | Long-term Cost | When Acceptable |
|----------|-------------------|----------------|-----------------|
| Reusing `time.Now().UTC()` instead of DB time for wheel scheduling decisions | Simpler code, no extra DB round-trip | Clock skew between nodes causes misfire disagreements (different nodes disagree on "now") | Never for scheduling decisions; acceptable for log timestamps |
| Adding WebSocket as an optional dependency without fallback path | Faster initial implementation | If WebSocket fails, executors stop receiving hints and only recover when recovery scanner runs (30s+ delay) | Only in development; production must have pull-based fallback from day one |
| Putting all metrics in a single Prometheus registry | No need to think about metric organization | Cannot selectively disable expensive metrics during incidents; cardinality explosion takes down all metrics | Never -- use separate registries or at minimum a label allowlist |
| Skipping table partitioning for jobs/runs | No schema migration required | Retention DELETEs become the dominant I/O operation at scale; impossible to add partitioning without table rewrite | Acceptable if total data volume stays under 10M rows; plan migration at 5M |
| Adding dependency state to the existing `jobs` table instead of a separate `dependency_states` table | Fewer joins, simpler queries | Job table becomes wider, every job query pays the cost even for jobs without dependencies; harder to batch-update dependency states | Never -- the existing schema already separates concerns correctly |
| Storing control plane command history in-memory only | No DB schema change needed | Lost on restart; cannot audit which commands were applied; command replay after crash is impossible | Only for development/debugging |

## Integration Gotchas

Specific to adding v1.1 features to the existing v1.0 codebase.

| Integration Point | Common Mistake | Correct Approach |
|-------------------|----------------|------------------|
| Time wheel + existing Materializer | Running wheel as a completely separate goroutine that duplicates the materializer's job creation path, leading to double-dispatch | The wheel replaces the polling scan inside `Materializer.processPartition()` -- it is an optimization of the existing path, not a parallel path. The materializer remains the single owner of job creation. |
| WebSocket dispatch + existing `Dispatcher.Dispatch()` | Calling `Dispatch()` from both the materializer (existing) and the WebSocket hint receiver, leading to double-execution | Push-hints trigger executor pull, not direct dispatch. The executor receives a hint, then calls `ClaimQueuedJobs()` (existing DB-authoritative pattern from recovery.go:170). The `Dispatch()` method is called only after a successful DB claim. |
| DAG resolver + existing job state machine | Adding a new `pending_dependency` state to `JobTransitions` (domain/job.go:24-29) without updating all code paths that check for `queued` state | The `pending_dependency` state must be added to `JobTransitions`, and every query that uses `WHERE state = 'queued'` must be audited. The existing `ClaimQueuedJobs`, `FindStaleRunningJobs`, and the materializer's job polling must all be updated to either include or exclude the new state as appropriate. |
| Structured logging + existing `slog.Logger` usage | Adding new fields inconsistently -- some log lines have `tenant_id`, others don't, making correlation impossible | Create a `ContextLogger` that extracts correlation fields from `context.Context` automatically. Wrap the existing `slog.Logger` so all existing log sites gain correlation fields without modification. The existing dispatcher.go and materializer.go already pass `ctx` everywhere. |
| Retention + existing partial indexes | Running retention DELETEs that invalidate the existing partial indexes (e.g., `WHERE state = 'queued'`) by causing planner statistics to become stale | Run `ANALYZE jobs` after each retention batch. Better: use table partitioning so retention is a partition drop, which does not affect partial index statistics on active partitions. |
| Backpressure + existing misfire policy | Applying backpressure override at the materializer level, changing the misfire decision for occurrences that have already been committed to DB as `fired` | Backpressure must be applied BEFORE the misfire decision in `processSchedule()` (materializer.go:181-307). If backpressure is active for a tenant, override the misfire policy to `skip` or `next_only` before calling `ApplyMisfirePolicy()`. Never change an already-committed occurrence state. |
| Control plane + existing lease manager | Sending a "drain" command to an executor but not coordinating with the partition `Manager` (partition/manager.go), so the manager continues dispatching to the draining executor | Control plane commands must flow through the partition Manager. A "drain" command causes the Manager to mark the executor as draining, stop sending hints to it, and wait for its in-flight jobs to complete before reassigning its work. |

## Performance Traps

Patterns that work at small scale but fail as the system grows with v1.1 features.

| Trap | Symptoms | Prevention | When It Breaks |
|------|----------|------------|----------------|
| Unbounded memory wheel size | Memory usage grows linearly with promotion window x schedule count | Cap wheel entries per partition (e.g., 10K); spill overflow back to DB; monitor `wheel_entries_total` gauge | >50K schedules per partition with 5-minute promotion window |
| Per-job dependency resolution query (N+1) | Hub job with 500 dependents takes seconds to resolve | Batch resolution: `UPDATE dependency_states SET status = 'ready' WHERE from_ref_id = $1` in a single query | Fan-out >50 dependents per job |
| WebSocket connection per executor per partition | Connection count = executors x partitions; each connection has read/write goroutines | One WebSocket connection per executor, multiplexed across partitions via message routing | >100 executors x >64 partitions = 6400 connections |
| Prometheus histogram with default buckets for sub-second latency | Most observations fall in the same bucket, making p50/p99 useless | Custom bucket boundaries: `[]float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}` for dispatch latency | Immediately (default buckets start at .005 which is too coarse) |
| Retention DELETE without LIMIT on high-churn tables | Single DELETE locks millions of rows, WAL bloat, autovacuum cannot keep up | Batched deletes with `LIMIT 1000` and 30s intervals; or partition-drop strategy | >1M completed jobs per day |
| Structured logging with `slog.Any()` for job payload | Payload serialization on every log line, even at INFO level, causes GC pressure | Log payload only at DEBUG level; use `slog.LogValuer` interface for lazy evaluation | >100 jobs/second with payloads >1KB |

## Security Mistakes

Domain-specific security issues when adding v1.1 features.

| Mistake | Risk | Prevention |
|---------|------|------------|
| WebSocket connection without tenant authentication | Any client can connect and receive push-hints for all tenants, leaking schedule timing information | Require tenant authentication in WebSocket handshake; validate `executor_id` + `tenant_id` in the upgrade request; reject connections without valid credentials |
| Control plane commands without authorization | Any authenticated executor could send "drain" or "rebalance" commands affecting other tenants | Control plane commands require operator-level authorization, not executor-level; separate the command channel from the hint channel |
| Dependency resolution across tenant boundaries | Tenant A creates a dependency on Tenant B's schedule, leaking execution timing or blocking Tenant B | Enforce `tenant_id` matching on all dependency operations; the existing `service/dag.go` checks must be extended to runtime resolution |
| History API without tenant scoping | Job history query returns results from all tenants if `tenant_id` filter is missing | Use the existing `TenantRequired` middleware (middleware/tenant.go) on all history API endpoints; add `AND tenant_id = $1` to every history query |
| Metric endpoint leaking tenant-specific data | `/metrics` endpoint exposes per-tenant queue depths and error rates to any scraper | Either remove `tenant_id` from metrics (use only in logs), or protect the `/metrics` endpoint with authentication |

## "Looks Done But Isn't" Checklist

Things that appear complete but are missing critical pieces for v1.1 features.

- [ ] **Time Wheel:** Often missing reconciliation after rebalance -- verify that when a partition moves to a new node, the new node's wheel is rebuilt from DB and all in-flight jobs from the old node are accounted for (not just new ones)
- [ ] **WebSocket Transport:** Often missing half-open connection detection -- verify that ping/pong is implemented at the application level (not just TCP keepalives) with explicit timeout and eviction
- [ ] **DAG Resolution:** Often missing threshold mode with partial failures -- verify that `threshold(3)` with 3 failures out of 5 upstream jobs correctly marks the dependency as `failed` (impossible to meet), not just `pending`
- [ ] **Observability:** Often missing the `due_lag` metric -- verify it measures `time.Now() - job.ScheduledTime` at dispatch time, not at creation time (which would include materialization delay but not scheduling delay)
- [ ] **Backpressure:** Often missing per-tenant isolation -- verify that one saturated tenant's backpressure does not affect other tenants' misfire policies
- [ ] **Control Commands:** Often missing command idempotency -- verify that replaying the same `command_id` twice has the same effect as executing it once (state machine, not imperative action)
- [ ] **Retention:** Often missing `ANALYZE` after batch deletes -- verify that job polling query plans are still using partial indexes after a retention run
- [ ] **History API:** Often missing pagination -- verify that `GET /v1/jobs?tenant_id=X` with 1M matching rows returns paginated results, not a 500MB JSON response
- [ ] **Structured Logging:** Often missing consistency -- verify that every log line in the dispatch and materialization hot paths includes `tenant_id`, `schedule_id`, `job_id`, and `partition_id` (check with `grep -L 'tenant_id' internal/dispatch/*.go`)

## Recovery Strategies

When pitfalls occur despite prevention, how to recover.

| Pitfall | Recovery Cost | Recovery Steps |
|---------|---------------|----------------|
| Wheel promotion race (jobs fire late) | LOW | Stop the wheel, fall back to DB polling (existing materializer path), fix the race, re-enable wheel. No data loss because DB is source of truth. |
| WebSocket write goroutine blocked | LOW | Close the blocked connection (write deadline timeout handles this). Executor reconnects and pulls from DB. Hints are best-effort; no data loss. |
| DAG cycle at runtime | MEDIUM | Identify stuck jobs via `SELECT * FROM jobs WHERE state = 'pending_dependency' AND created_at < NOW() - interval '1 hour'`. Manually fail them or add the dependency timeout that should have been there. Run cycle detection sweep to find and break the cycle. |
| Metric cardinality explosion | MEDIUM | Drop the offending metric series: `curl -X POST prometheus:9090/api/v1/admin/tsdb/delete_series -d 'match[]={__name__="offending_metric"}'`. Fix the label, redeploy. Prometheus will compact on next cycle. |
| Retention DELETE blocks polling | LOW | Kill the retention query (`pg_terminate_backend`), switch to batched deletes, and schedule during low traffic. If using partitioning, recovery is immediate (detach the partition). |
| Backpressure oscillation | LOW | Set the minimum hold time to a large value (5 minutes) immediately. This stops the oscillation. Then tune the high/low watermarks based on observed queue behavior. |
| Control command applied out of order | MEDIUM | Commands must be idempotent and versioned. If out-of-order application caused incorrect state, replay the command log in order (requires command history to be persisted, not in-memory). |

## Pitfall-to-Phase Mapping

How v1.1 roadmap phases should address these pitfalls.

| Pitfall | Prevention Phase | Verification |
|---------|------------------|--------------|
| Time wheel promotion race | Time Wheel (Phase 6) | Unit test: promote tasks at tick boundary, verify none are skipped; load test: 1000 QPS with 1s tick, verify p99 lateness <2s |
| Wheel ignores schedule state changes | Time Wheel (Phase 6) | Integration test: create schedule, promote to wheel, pause schedule, verify job is NOT dispatched from wheel |
| WebSocket goroutine blocks on slow executor | WebSocket Transport (Phase 7) | Integration test: connect executor that never reads, send 200 hints, verify control command still delivered within 5s |
| DAG cycle via concurrent updates | DAG Resolution (Phase 8) | Concurrency test: 10 goroutines adding random edges, verify no cycles exist in final graph; safety net: dependency timeout test |
| Metric cardinality explosion | Observability (Phase 9) | Code review gate: no metric may use `schedule_id`, `job_id`, `run_id`, or `occurrence_id` as a label; automated test that registers all metrics and asserts label names are in allowlist |
| Retention DELETE blocks polling | Data Retention (Phase 9) | Load test: run retention during peak dispatch, verify job polling p99 latency does not degrade >2x |
| Backpressure oscillation | WebSocket Transport / Backpressure (Phase 7) | Chaos test: inject sustained 120% load for 5 minutes, verify backpressure activates once and stays active until load drops below low watermark |
| Control command ordering | Control Plane (Phase 7) | Test: send pause then resume in rapid succession, verify final state is resumed; send same command_id twice, verify idempotent |
| RecoveryScanner omits RetryConfig (existing tech debt) | Time Wheel (Phase 6) or WebSocket (Phase 7) | Fix during v1.1: denormalize `retry_config` onto jobs table (consistent with existing `handler_ref` pattern from Phase 5.1) |

## v1.0 Integration Points Requiring Special Attention

These existing v1.0 code locations will be directly modified or extended by v1.1 features. Each is a potential integration regression.

| File | What Changes | Risk |
|------|-------------|------|
| `internal/scheduler/materializer.go` | Time wheel replaces DB polling scan inside `processPartition()`; dispatch path changes from direct `Dispatch()` to wheel insertion | HIGH -- this is the core scheduling path; any regression means jobs are missed or duplicated |
| `internal/dispatch/dispatcher.go` | WebSocket hint delivery added alongside existing in-process dispatch; DAG dependency check added before execution | HIGH -- the `Dispatch()` method is called from multiple paths (materializer, recovery scanner, dead-letter replay) |
| `internal/dispatch/recovery.go` | Must coordinate with wheel (rebuild after rebalance) and WebSocket (reconnect after node failure) | MEDIUM -- recovery is already complex; adding wheel/WS awareness increases surface area |
| `internal/partition/manager.go` | Wheel rebuild on partition acquisition; WebSocket connection routing per partition; control plane command handling | HIGH -- partition manager is the orchestration point for all partition-scoped state |
| `internal/domain/job.go` | New `pending_dependency` state added to `JobTransitions` | MEDIUM -- every code path that checks job state must be audited |
| `internal/repository/job.go` | New queries for dependency-gated dispatch; history API queries; retention DELETE/partition management | MEDIUM -- new query patterns must not interfere with existing partial indexes |

## Sources

- Codebase analysis: `internal/dispatch/dispatcher.go`, `internal/scheduler/materializer.go`, `internal/partition/manager.go`, `internal/dispatch/recovery.go`, `internal/domain/job.go`
- v1.0 milestone audit: `.planning/milestones/v1.0-MILESTONE-AUDIT.md`
- Existing concerns: `.planning/codebase/CONCERNS.md`
- [Gorilla WebSocket concurrent write issues](https://github.com/gorilla/websocket/issues/913)
- [Gorilla WebSocket package documentation](https://pkg.go.dev/github.com/gorilla/websocket)
- [nhooyr WebSocket package](https://pkg.go.dev/nhooyr.io/websocket)
- [Prometheus cardinality management](https://last9.io/blog/how-to-manage-high-cardinality-metrics-in-prometheus/)
- [Prometheus labels best practices (CNCF)](https://www.cncf.io/blog/2025/07/22/prometheus-labels-understanding-and-best-practices/)
- [PostgreSQL partition drop vs DELETE](https://www.simplethread.com/beyond-delete/)
- [PostgreSQL time-based retention strategies](https://blog.sequinstream.com/time-based-retention-strategies-in-postgres/)
- [PostgreSQL MVCC and dead tuples](https://skylinecodes.substack.com/p/postgresql-dead-tuples-mvcc-autovacuum)
- [Backpressure in distributed systems](https://dev.to/devcorner/effective-backpressure-handling-in-distributed-systems-techniques-implementations-and-workflows-16lm)
- [Idempotency and ordering in event-driven systems (CockroachDB)](https://www.cockroachlabs.com/blog/idempotency-and-ordering-in-event-driven-systems/)
- [Go slog structured logging guide](https://go.dev/blog/slog)
- [Apache Airflow DAG scheduler deadlock issue](https://github.com/apache/airflow/issues/25765)
- [Resilience patterns in distributed systems](https://technori.com/2026/02/24230-the-complete-guide-to-resilience-patterns-in-distributed-systems/gabriel/)

---
*Pitfalls research for: Tick Engine v1.1 Runtime Engine*
*Researched: 2026-02-24*
