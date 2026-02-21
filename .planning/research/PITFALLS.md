# Pitfalls: Distributed Scheduling System (Tick Engine)

**Research Date:** 2026-02-21
**Dimension:** Common mistakes and critical failure modes in distributed scheduling systems
**Project Context:** Go-based distributed scheduler with PostgreSQL, two-tier time wheel, WebSocket executor transport, DAG dependencies, lease-based partitioning, targeting ~1000 QPS per node

---

## 1. Time Wheel Implementation Pitfalls

### 1.1 Promotion Window Race with Tick Advancement

**What goes wrong:** The promotion loop loads DB buckets into the memory wheel while the tick goroutine simultaneously advances and dequeues. If promotion and tick are not synchronized, a task can be promoted into a slot that the tick has already passed, causing it to sit in the wheel until the next full rotation (or forever in a non-wrapping wheel).

**Warning signs:**
- Sporadic tasks fire exactly one wheel rotation late (e.g., 60 seconds late in a 60-slot wheel)
- Lateness correlates with promotion batch size (larger batches take longer, more likely to race)
- Problem disappears under low load and reappears under high load

**Prevention strategy:**
- Promote into slots that are strictly ahead of the current tick pointer, never into the current or past slots
- Use a "promotion fence": after loading a batch, check if any loaded tasks have `scheduled_time <= now`; dispatch those immediately instead of inserting into the wheel
- Protect tick advancement and promotion with a mutex or use a single-goroutine event loop (Go channel-based) to serialize wheel mutations

**Phase:** Core implementation (time wheel module). Must be correct before any integration testing.

---

### 1.2 Memory Wheel Drift from DB Source of Truth

**What goes wrong:** The memory wheel and DB diverge silently. A schedule is paused or canceled via the Manager API, but the corresponding occurrence is already loaded into the memory wheel. The wheel fires the task anyway because it never re-checks DB state before dispatch.

**Warning signs:**
- Paused schedules still fire once after pause
- Canceled one-time tasks execute despite cancellation
- No mechanism to invalidate wheel entries

**Prevention strategy:**
- Before dispatching any task from the wheel, perform a lightweight DB state check: verify the occurrence is still `due` and the schedule is still `active`
- Implement a "wheel invalidation" channel: when the Manager API mutates a schedule, publish an invalidation event that the scheduler's wheel can consume to remove or skip stale entries
- Keep the wheel entries minimal (occurrence_id + scheduled_time only); always resolve full state from DB at dispatch time

**Phase:** Core implementation. The invalidation channel can be deferred to Phase 2 if the DB re-check on dispatch is implemented in Phase 1.

---

### 1.3 Non-Power-of-Two Wheel Sizes Causing Slot Calculation Bugs

**What goes wrong:** Classic hierarchical time wheels (Hashed and Hierarchical Timing Wheels, Varghese & Lauck) assume power-of-two slot counts for efficient modular arithmetic. Using arbitrary slot counts (e.g., 60 slots for "one per second in a minute") introduces off-by-one errors in slot calculation, especially at wheel boundaries.

**Warning signs:**
- Tasks fire one tick early or late at wheel wrap-around points
- Inconsistent behavior when `scheduled_time % slot_count` has edge-case remainders
- Tests pass for mid-wheel slots but fail for slot 0 or the last slot

**Prevention strategy:**
- Use power-of-two slot counts (64, 128, 256) with bitwise masking for O(1) slot calculation
- If using 60-slot wheels for human-readable alignment, exhaustively test slot 0, slot 59, and the wrap-around transition
- Separate "time to slot" mapping into a pure function with comprehensive unit tests covering DST transitions, leap seconds, and boundary conditions

**Phase:** Core implementation (time wheel data structure).

---

### 1.4 Wheel Rebuild on Rebalance Dropping In-Flight Tasks

**What goes wrong:** When a partition moves from Worker A to Worker B, Worker A destroys its in-memory wheel for that partition. Worker B rebuilds from DB. But tasks that were dequeued from Worker A's wheel and are mid-dispatch (between dequeue and DB state update) are lost -- they are no longer in the wheel and not yet updated in DB.

**Warning signs:**
- Tasks disappear during rebalance events (not duplicated, not fired -- just gone)
- Problem is intermittent and correlates with rebalance timing
- Overdue reconciliation loop eventually catches them, but with significant delay

**Prevention strategy:**
- Implement a "drain before release" protocol: when a worker loses a partition lease, it stops dequeuing new tasks but completes all in-flight dispatches before releasing ownership
- Use a reconciliation sweep after wheel rebuild: scan DB for `due` occurrences in the past promotion window that are not in the new wheel
- Track in-flight dispatch count per partition; block lease release until count reaches zero or timeout

**Phase:** Partition management module. Must be designed alongside the lease/rebalance protocol, not retrofitted.

---

## 2. PostgreSQL Performance Traps at High QPS

### 2.1 Hot Row Contention on schedule_states.next_fire_time

**What goes wrong:** Every tick cycle, the scheduler scans `schedule_states` by `next_fire_time` to find due schedules. After materializing occurrences, it updates `next_fire_time` to the next value. At 1000 QPS with many schedules firing per second, this creates massive write contention on the same rows and index pages, causing lock waits and deadlocks.

**Warning signs:**
- `pg_stat_activity` shows many queries waiting on `ScheduleStatePKey` or the `next_fire_time` index
- `deadlock_timeout` errors in logs correlating with tick frequency
- Throughput plateaus well below 1000 QPS despite available CPU/memory

**Prevention strategy:**
- Partition the scan: each scheduler worker only scans schedules in its owned partitions, reducing contention to partition-scoped rows
- Use `SELECT ... FOR UPDATE SKIP LOCKED` to avoid blocking on rows already being processed by another transaction
- Batch updates: collect all `next_fire_time` updates and issue a single `UPDATE ... FROM (VALUES ...)` statement instead of per-row updates
- Consider making `schedule_states` a partitioned table (by `tenant_id` hash) so index updates hit different physical pages

**Phase:** Phase 1 schema design and Phase 2 materialization loop. Schema partitioning decisions are hard to change later.

---

### 2.2 Bloated Indexes from High-Churn Job State Transitions

**What goes wrong:** The `jobs` table has indexes on `(partition_key, state)` and `(tenant_id, state, scheduled_time)`. Jobs transition through 4-7 states in their lifetime, and each transition updates the indexed `state` column. PostgreSQL's MVCC creates dead tuples on every update. Under sustained 1000 QPS, the dead tuple accumulation outpaces autovacuum, causing index bloat that degrades query performance exponentially.

**Warning signs:**
- `pg_stat_user_tables.n_dead_tup` grows continuously for the `jobs` table
- Query plans for job polling switch from index scan to sequential scan as indexes bloat
- `VACUUM` takes increasingly long; autovacuum cannot keep up
- Disk usage grows much faster than expected

**Prevention strategy:**
- Tune autovacuum aggressively for the `jobs` table: `autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_vacuum_cost_delay = 0`, `autovacuum_naptime = 10s`
- Use partial indexes: `CREATE INDEX idx_jobs_queued ON jobs (partition_key, scheduled_time) WHERE state = 'queued'` -- this index only contains rows in the hot state, stays small, and is not affected by state transitions to other states
- Implement table partitioning by time (daily or hourly) so old partitions can be dropped instead of vacuumed
- Consider an append-only state log pattern: instead of updating `state` in-place, insert state transitions into a separate `job_state_log` table and query the latest state via a view

**Phase:** Phase 1 schema design (partial indexes and partitioning must be decided early). Autovacuum tuning is Phase 2 load testing.

---

### 2.3 Connection Pool Exhaustion During Batch Materialization

**What goes wrong:** The occurrence materialization loop opens a transaction per batch. If multiple partitions materialize simultaneously and each holds a DB connection for the duration of a batch insert (which may take 50-200ms under load), the connection pool is exhausted. Subsequent operations (lease renewals, job polling, health checks) block waiting for connections, causing cascading timeouts.

**Warning signs:**
- Lease renewals fail with "connection pool timeout" errors
- Health check endpoints become unresponsive during materialization bursts
- `pgbouncer` or connection pool metrics show 100% utilization spikes

**Prevention strategy:**
- Reserve a separate connection pool (or pool partition) for lease renewals and health checks -- these are latency-critical and must never be blocked by bulk operations
- Limit concurrent materialization transactions with a semaphore: `maxConcurrentMaterializations = poolSize / 2`
- Use short-lived transactions: batch inserts into groups of 100-500 rows with explicit commits between batches, releasing the connection back to the pool between batches
- Set statement timeouts on materialization queries to prevent long-running transactions from holding connections indefinitely

**Phase:** Phase 1 connection pool architecture. The pool partitioning decision must be made at initialization.

---

### 2.4 Sequential Scan Trap on Job Polling Queries

**What goes wrong:** Executors poll for jobs using `SELECT ... FROM jobs WHERE partition_key = $1 AND state = 'queued' ORDER BY priority, scheduled_time LIMIT $2 FOR UPDATE SKIP LOCKED`. As the `jobs` table grows to millions of rows, PostgreSQL's query planner may decide a sequential scan is cheaper than an index scan (especially if statistics are stale or the `state` distribution is skewed). A single sequential scan at 1M+ rows takes seconds, destroying polling latency.

**Warning signs:**
- Job dispatch latency spikes from <10ms to >1s
- `EXPLAIN ANALYZE` shows Seq Scan on `jobs` for polling queries
- Problem appears after table reaches a certain size threshold

**Prevention strategy:**
- Use partial indexes (as in 2.2): `CREATE INDEX idx_jobs_poll ON jobs (partition_key, priority, scheduled_time) WHERE state = 'queued'` -- the planner will always prefer this small, targeted index
- Run `ANALYZE` after bulk inserts to keep statistics fresh
- Set `random_page_cost = 1.1` (for SSD storage) to make the planner favor index scans
- Consider using `SET LOCAL enable_seqscan = off` in the polling query's transaction as a last resort (but fix the root cause instead)

**Phase:** Phase 1 schema design (partial indexes) and Phase 2 load testing (planner tuning).

---

## 3. Lease and Partition Management Edge Cases

### 3.1 Fencing Token Not Checked on Every Write

**What goes wrong:** The system correctly assigns fencing tokens (generation numbers) to lease holders, but application code only checks the token on lease acquisition, not on every subsequent DB write. A stale lease holder (whose lease expired but whose goroutine is still running due to GC pause or network delay) continues writing with an outdated fencing token, corrupting state.

**Warning signs:**
- Duplicate job materializations after lease handover events
- Occurrence state transitions that violate expected ordering (e.g., `materialized` then `due` again)
- Stale worker logs show successful writes after lease expiry timestamp

**Prevention strategy:**
- Include `lease_id` and `fencing_token` as WHERE clause conditions on every write: `UPDATE jobs SET state = 'leased' WHERE job_id = $1 AND partition_lease_id = $2 AND fencing_token = $3`
- If the UPDATE affects 0 rows, the caller must immediately stop processing that partition and yield
- Wrap this pattern in a repository/DAO layer so it cannot be bypassed
- Add a database trigger or check constraint that rejects writes with stale fencing tokens (defense in depth)

**Phase:** Phase 1 core lease module. This pattern must be baked into the data access layer from day one.

---

### 3.2 Lease Renewal Goroutine Outlives Partition Ownership

**What goes wrong:** In Go, a goroutine that renews leases runs on a ticker. When a partition is revoked (e.g., during rebalance), the renewal goroutine is not properly canceled. It continues renewing the lease, re-acquiring ownership after the new owner has started, causing split-brain.

**Warning signs:**
- Two workers simultaneously believe they own the same partition
- Lease table shows rapidly alternating `holder_id` values
- Duplicate task executions with different `run_id` values for the same occurrence

**Prevention strategy:**
- Use `context.Context` with cancellation for every lease-bound goroutine. When a partition is released, cancel the context, which stops the renewal goroutine
- Implement a strict ownership state machine per partition: `ACQUIRING -> OWNED -> DRAINING -> RELEASED`. The renewal goroutine only runs in `OWNED` state
- Add lease acquisition logic that checks `holder_id == self` before renewing -- if someone else holds it, stop immediately
- Log and alert on "renewal of non-owned lease" as a critical error

**Phase:** Phase 1 partition lifecycle module.

---

### 3.3 Thundering Herd on Lease Expiry

**What goes wrong:** When a scheduler node dies, all its partition leases expire simultaneously. Every surviving node detects the expired leases at roughly the same time and races to acquire them. This creates a burst of competing `UPDATE ... SET holder_id = $me WHERE expires_at < now()` queries that overwhelm the DB.

**Warning signs:**
- Massive spike in DB write latency after a node failure
- Some partitions are acquired by multiple nodes briefly (race condition)
- Recovery from node failure takes much longer than the lease TTL would suggest

**Prevention strategy:**
- Stagger lease acquisition attempts with jitter: `delay = random(0, lease_ttl / 2)` before attempting to acquire an expired lease
- Use `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` to acquire one expired lease at a time, preventing multiple workers from competing on the same row
- Implement a lease coordinator or use a consistent hashing ring to pre-assign "backup owners" for each partition, reducing competition
- Rate-limit lease acquisitions per node to prevent a single node from grabbing all expired leases

**Phase:** Phase 2 cluster management. Can be implemented after basic lease acquisition works, but must be in place before production.

---

### 3.4 Partition Count Chosen at Deploy Time, Impossible to Change

**What goes wrong:** The partition count is hardcoded or configured at cluster initialization. As load grows, the fixed partition count becomes a bottleneck (too few partitions = hot spots; too many = excessive overhead). Changing the partition count requires rehashing all schedules, which is operationally catastrophic.

**Warning signs:**
- Uneven load distribution across scheduler nodes (some partitions are 10x hotter than others)
- Cannot add nodes beyond the partition count
- Planning discussions mention "we need to re-partition" -- this is a multi-day migration

**Prevention strategy:**
- Use virtual partitions (consistent hashing with virtual nodes): map 1024+ virtual partitions to physical nodes. Adding a node only moves a fraction of virtual partitions
- Store the partition assignment in the `schedule_states` or `occurrences` table so it can be re-computed without data migration
- Design the partition key function to be pluggable from the start: `partitionOf(tenant_id, schedule_id) -> partition_id` should be a configurable strategy, not a hardcoded hash
- Implement partition split/merge operations for when rebalancing is needed

**Phase:** Phase 1 architecture decision. The partitioning scheme is foundational and extremely costly to change.

---

## 4. WebSocket Connection Lifecycle Bugs

### 4.1 Reconnect Storm After Scheduler Restart

**What goes wrong:** The scheduler restarts and all connected executors detect the broken connection simultaneously. Every executor immediately reconnects, creating a thundering herd that overwhelms the new scheduler process before it has finished initialization (loading partition state, rebuilding wheels).

**Warning signs:**
- Scheduler OOMs or becomes unresponsive within seconds of restart
- Connection accept queue fills up; executors get "connection refused"
- First 30 seconds after restart show zero job dispatches despite pending work

**Prevention strategy:**
- Implement exponential backoff with jitter on executor reconnect: `delay = min(base * 2^attempt + random(0, jitter), max_delay)`
- Add a "not ready" state to the scheduler's WebSocket handler: accept connections but send a `NOT_READY` frame; executors wait and retry after a delay
- Implement a connection rate limiter on the scheduler: accept at most N new connections per second
- Executors should fall back to pull-based polling during reconnection, so job dispatch continues even without the push channel

**Phase:** Phase 2 executor transport. The pull-based fallback should be the Phase 1 implementation; WebSocket push is an optimization.

---

### 4.2 Half-Open Connections Leaking Executor Slots

**What goes wrong:** A network partition or load balancer timeout silently kills the TCP connection between scheduler and executor, but neither side detects it. The scheduler still counts the executor as connected and sends hints to it (which are silently dropped). The executor believes it is connected and waits for hints (which never arrive). Both sides are stuck.

**Warning signs:**
- Executor metrics show "connected" but zero hints received for extended periods
- Scheduler shows N connected executors but only N-K are actually receiving hints
- Job dispatch latency increases because executors are not being prompted to poll

**Prevention strategy:**
- Implement WebSocket ping/pong at the application level (not just TCP keepalives): scheduler sends ping every 15-30 seconds; if no pong within 5 seconds, close and clean up
- Set `TCP_KEEPALIVE` with aggressive intervals (10s idle, 3 probes, 5s interval) as a belt-and-suspenders measure
- Implement an executor heartbeat: executor sends a `HEARTBEAT` message every N seconds; scheduler evicts executors that miss K consecutive heartbeats
- Track "last message received" timestamp per connection; alert when any connection exceeds a staleness threshold

**Phase:** Phase 2 WebSocket transport. This is the most common WebSocket bug in production systems and must be addressed before launch.

---

### 4.3 Message Ordering and Backpressure on Push Channel

**What goes wrong:** The scheduler pushes hints faster than the executor can consume them. The WebSocket write buffer fills up, and the scheduler's write goroutine blocks. Since Go's `websocket.WriteMessage` is blocking, this stalls the goroutine that is also responsible for other tasks (like processing acks or handling control commands on the same connection).

**Warning signs:**
- Scheduler goroutine count grows unboundedly
- Some executors stop receiving control commands (pause, drain) because the write goroutine is blocked on hints
- Memory usage on scheduler grows linearly with stalled connections

**Prevention strategy:**
- Use a per-connection outbound channel with a bounded buffer: `hintChan := make(chan Hint, 100)`. If the channel is full, drop the hint (hints are best-effort by design)
- Separate the write path for hints vs. control commands: control commands use a priority channel that is never dropped
- Set write deadlines on WebSocket writes: `conn.SetWriteDeadline(time.Now().Add(5 * time.Second))`. If the deadline fires, close the connection and force reconnect
- Monitor per-connection queue depth as a metric; alert when any connection's queue is consistently full

**Phase:** Phase 2 WebSocket transport implementation.

---

### 4.4 Executor Identity and Reconnect State Confusion

**What goes wrong:** An executor disconnects and reconnects, but the scheduler treats it as a new connection. The old connection's state (assigned partitions, in-flight job tracking, backpressure signals) is orphaned. The executor now has two identities on the scheduler side, leading to duplicate hints and incorrect capacity tracking.

**Warning signs:**
- Scheduler's connected executor count grows over time without new executor deployments
- Memory leak proportional to reconnect frequency
- Executor receives duplicate hints for the same job

**Prevention strategy:**
- Assign each executor a stable `executor_id` (e.g., hostname + PID or a persistent UUID from local storage). Include it in the WebSocket handshake
- On reconnect, the scheduler looks up existing state by `executor_id`, cleans up the old connection, and transfers state to the new connection
- Implement a "connection replaced" notification so the old connection's resources are explicitly freed
- Set a maximum connection age and force periodic reconnects to prevent stale state accumulation

**Phase:** Phase 2 WebSocket transport. Executor identity must be part of the connection protocol from the first implementation.

---

## 5. Clock Skew Issues

### 5.1 Scheduler Nodes Disagree on "Now" During Tick

**What goes wrong:** Two scheduler nodes have clocks that differ by 2-3 seconds. Node A's tick fires and materializes occurrences for time T. Node B's tick fires 2 seconds later (by its clock, which thinks it is also time T) and tries to materialize the same occurrences. Dedupe prevents duplicates, but Node B now believes it is "behind" and triggers misfire logic unnecessarily, potentially skipping or double-firing schedules.

**Warning signs:**
- Misfire policy triggers on schedules that are not actually overdue
- Occurrence materialization logs show conflicting timestamps from different nodes
- `skip` misfire policy causes missed tasks when clocks are only slightly skewed

**Prevention strategy:**
- Use DB server time (`NOW()` or `clock_timestamp()`) as the authoritative clock for all scheduling decisions, not the application's `time.Now()`
- Add a `grace_window` to misfire detection that exceeds the maximum expected clock skew (e.g., if NTP guarantees <1s skew, use 2s grace)
- Log the delta between application time and DB time on every tick; alert if it exceeds a threshold
- Enforce NTP synchronization on all nodes with monitoring (e.g., `chrony` tracking alerts)

**Phase:** Phase 1 core time handling. The decision to use DB time vs. application time is architectural and must be consistent everywhere.

---

### 5.2 DST Transitions Causing Double-Fire or Missed Fire

**What goes wrong:** A cron schedule `0 2 * * *` (daily at 2:00 AM) in timezone `America/New_York` hits a DST transition. In spring (clocks jump forward), 2:00 AM does not exist -- the schedule is skipped. In fall (clocks jump back), 2:00 AM occurs twice -- the schedule fires twice.

**Warning signs:**
- Users report missed or double executions on DST transition days
- Tests only use UTC and never exercise timezone logic
- Cron library silently handles DST by picking "nearest" time without configuration

**Prevention strategy:**
- Store all internal timestamps in UTC; convert to local timezone only for cron expression evaluation
- Define explicit DST policies per schedule: `skip_nonexistent` (spring: skip), `fire_first` (fall: fire only the first occurrence), `fire_both` (fall: fire both), `fire_next` (spring: fire at next valid time)
- Use a cron library that explicitly handles DST (e.g., `github.com/robfig/cron/v3` with timezone support) and test it against known DST edge cases
- Add integration tests that simulate DST transitions by setting `TZ` and advancing mock clocks through the transition boundary

**Phase:** Phase 1 schedule computation module. DST handling is a correctness requirement, not an optimization.

---

### 5.3 Lease TTL Miscalculated Under Clock Skew

**What goes wrong:** Worker A acquires a lease with `expires_at = A.now() + 30s`. Worker B checks if the lease is expired using `B.now() > expires_at`. If B's clock is 5 seconds ahead of A's, B sees the lease as expired 5 seconds early and steals it while A is still actively using it.

**Warning signs:**
- Lease theft events that occur before the expected TTL
- Split-brain incidents that correlate with NTP drift or cloud VM clock adjustments
- Lease churn rate is higher than expected given the configured TTL

**Prevention strategy:**
- Use DB-side time for lease expiry checks: `UPDATE leases SET holder_id = $me WHERE partition_id = $p AND expires_at < NOW()` -- this uses the DB server's clock, which is the same for all callers
- Alternatively, use monotonic clock durations instead of wall clock timestamps for TTL calculations within the same node
- Add a "safety margin" to lease TTLs: the effective TTL is `configured_ttl - max_expected_skew`
- Never compare timestamps from different hosts directly

**Phase:** Phase 1 lease module. Using DB-side time for lease operations is a foundational decision.

---

## 6. Misfire Handling Mistakes

### 6.1 catch_up Policy Without a Cap Causing Queue Explosion

**What goes wrong:** A schedule is paused for 24 hours. When resumed, the `catch_up` misfire policy materializes all missed occurrences. For a per-minute schedule, that is 1,440 occurrences created in a single batch, each generating a job. This overwhelms the job queue, exhausts the connection pool, and starves other tenants.

**Warning signs:**
- Job queue depth spikes from hundreds to tens of thousands after a schedule resume
- Other tenants' job dispatch latency increases dramatically
- DB connection pool is saturated; lease renewals fail

**Prevention strategy:**
- Always enforce `max_catchup` (e.g., 10-100) as an upper bound on catch-up materializations, even if the user does not configure one
- Implement staggered catch-up: materialize catch-up occurrences in batches (e.g., 10 per tick cycle) rather than all at once
- Apply tenant quotas to catch-up materializations: a single schedule's catch-up cannot exceed the tenant's per-second rate limit
- Log a warning when catch-up exceeds a threshold; expose `catch_up_count` as a metric for alerting

**Phase:** Phase 1 misfire policy implementation. The cap must be enforced from the first implementation.

---

### 6.2 Grace Window Applied Inconsistently Across Policies

**What goes wrong:** The `grace_window` determines how late an occurrence can be before misfire logic kicks in. But different code paths apply it differently: the materialization loop checks `scheduled_time + grace_window < now()`, while the dispatch path checks `scheduled_time < now() - grace_window`. These are equivalent, but subtle variations in comparison operators (`<` vs `<=`) or timestamp precision (second vs. millisecond) cause some occurrences to be treated as "on time" in one path and "misfired" in another.

**Warning signs:**
- Occurrences at exactly the grace window boundary behave inconsistently
- Different log entries for the same occurrence show conflicting misfire decisions
- Misfire rate metrics do not match manual audit of occurrence timestamps

**Prevention strategy:**
- Centralize the misfire decision into a single pure function: `func isMisfired(scheduledTime, now time.Time, graceWindow time.Duration) bool` used by all code paths
- Use consistent comparison: `now.Sub(scheduledTime) > graceWindow` (strictly greater than) everywhere
- Truncate all timestamps to 1-second resolution at creation time to prevent precision mismatches
- Write property-based tests that verify: for any `(scheduledTime, now, graceWindow)` triple, the misfire decision is the same regardless of which code path evaluates it

**Phase:** Phase 1 misfire module. Must be a shared utility, not duplicated logic.

---

### 6.3 Misfire Policy Evaluated Before Dependencies Are Resolved

**What goes wrong:** A job has both a misfire policy and upstream dependencies. The occurrence materializes and the misfire policy sees it as overdue (because the dependency has not resolved yet). It applies `skip`, discarding the occurrence. Later, the dependency resolves successfully -- but the occurrence is already gone.

**Warning signs:**
- Dependent jobs that take longer than the grace window are consistently skipped
- Users report that adding dependencies to schedules causes missed executions
- The problem does not occur for schedules without dependencies

**Prevention strategy:**
- Separate misfire evaluation from dependency resolution: misfire policy applies only to the occurrence-to-job materialization step, not to the job dispatch step
- Once a job is materialized, it enters the dependency wait state. Dependency wait time does not count toward misfire lateness
- Alternatively, extend the grace window for jobs with dependencies by the dependency timeout value
- Document clearly in the API: misfire policy governs "when was the occurrence supposed to fire," not "when does the job actually execute"

**Phase:** Phase 1 misfire and dependency interaction design. This architectural boundary must be defined before implementation.

---

### 6.4 Backpressure Override Oscillation

**What goes wrong:** Under load, the system switches misfire policy to `skip` to shed load. This reduces queue depth. The system detects reduced load and switches back to the original policy. Load spikes again. The system oscillates between policies, causing unpredictable behavior and making it impossible for operators to reason about which occurrences were skipped and why.

**Warning signs:**
- Misfire policy override toggles rapidly (multiple times per minute)
- Operators cannot predict which schedules will be affected by backpressure
- Metrics show sawtooth patterns in queue depth and misfire rate

**Prevention strategy:**
- Implement hysteresis: switch to backpressure mode when queue depth exceeds `high_watermark`, but only switch back when it drops below `low_watermark` (e.g., high=80%, low=40%)
- Add a minimum hold time: once backpressure override is activated, it stays active for at least N seconds (e.g., 60s) regardless of queue depth
- Make backpressure overrides per-tenant, not global: only affected tenants have their policies overridden
- Log every override transition with reason, affected tenants, and duration for post-incident analysis

**Phase:** Phase 2 backpressure handling. Basic misfire policies come first; backpressure override is a production hardening feature.

---

## 7. DAG Dependency Resolution Problems

### 7.1 Cycle Detection Only at Creation, Not at Update

**What goes wrong:** The system validates that a new dependency does not create a cycle. But a sequence of updates can create a cycle incrementally: add A->B, then B->C, then C->A. If cycle detection only checks the new edge against the current graph, and concurrent updates are processed in parallel, two concurrent adds can each pass validation independently but together create a cycle.

**Warning signs:**
- Dependency resolver enters an infinite loop or deadlock
- Jobs in a cycle are permanently stuck in `pending` state
- The cycle only appears under concurrent schedule modifications

**Prevention strategy:**
- Perform cycle detection within a serializable transaction that locks all involved dependency rows
- Re-validate the entire subgraph (not just the new edge) on every dependency modification
- Implement a periodic background cycle detection sweep as a safety net
- Add a circuit breaker: if a job has been in `pending` dependency state for longer than `max_dependency_wait`, mark it as `failed` with a clear error

**Phase:** Phase 1 dependency management. Cycle detection must be transactionally safe from the start.

---

### 7.2 Fan-Out Resolution Storm on Hub Completion

**What goes wrong:** A single "hub" job has 500 dependents. When the hub job completes, the dependency resolver must update 500 `dependency_state` rows, check if each dependent's conditions are met, and potentially release 500 jobs into the queue. This single completion event generates hundreds of DB queries and can take seconds, blocking the resolver for other completions.

**Warning signs:**
- Job completion latency spikes for jobs that are dependencies of many others
- Dependency resolver's processing queue backs up after hub job completions
- DB CPU spikes correlate with high fan-out job completions

**Prevention strategy:**
- Implement batch dependency resolution: `UPDATE dependency_states SET status = 'ready' WHERE from_ref_id = $hub_job_id` in a single query, then batch-check all affected dependents
- Limit fan-out at the API level: enforce a maximum number of dependents per job (e.g., 100) with a clear error message
- Process high fan-out completions asynchronously: enqueue a "resolve dependencies" task instead of resolving inline
- Add an index on `(from_ref_id, status)` in `dependency_states` to make the fan-out query efficient

**Phase:** Phase 1 dependency resolver (batch resolution). Fan-out limits can be Phase 2 but should be designed for.

---

### 7.3 Threshold Mode with Partial Failures

**What goes wrong:** A dependency has mode `threshold(3)` meaning "3 of 5 upstream jobs must succeed." Two of the five fail. The remaining three are still running. The threshold can still be met, so the dependent should wait. But the resolver sees 2 failures and does not properly account for the fact that 3 successes are still possible. It either (a) prematurely marks the dependency as `blocked` or (b) waits forever because it does not realize the threshold is now impossible (if 3 fail).

**Warning signs:**
- Threshold dependencies resolve incorrectly when some upstreams fail
- Dependent jobs are stuck in `pending` even though enough upstreams have completed
- Threshold dependencies that are mathematically impossible are never cleaned up

**Prevention strategy:**
- Track three counters per threshold dependency: `succeeded_count`, `failed_count`, `total_count`
- Resolution logic: if `succeeded_count >= threshold`, mark as `ready`; if `total_count - failed_count < threshold`, mark as `failed` (impossible to meet); otherwise, wait
- Implement this as a pure function with exhaustive unit tests covering all combinations of success/failure sequences
- Run the check on every upstream completion, not just on success events

**Phase:** Phase 1 dependency resolver. Threshold mode is the most complex dependency type and must be rigorously tested.

---

### 7.4 Cross-Tenant Dependency Leaking Isolation

**What goes wrong:** The dependency model allows `from_ref_id` and `to_ref_id` to reference any schedule or job. If tenant isolation is not enforced at the dependency creation layer, Tenant A could create a dependency on Tenant B's schedule, leaking execution timing information or blocking Tenant B's jobs.

**Warning signs:**
- Dependency creation succeeds with `from_ref_id` belonging to a different tenant than `to_ref_id`
- Tenant A's job completion triggers dependency resolution for Tenant B
- Performance issues in one tenant cascade to another via shared dependency chains

**Prevention strategy:**
- Enforce `tenant_id` matching on all dependency operations: both the source and target of a dependency must belong to the same tenant
- Add a database constraint: `CHECK (from_tenant_id = to_tenant_id)` or validate in the application layer before insert
- Dependency resolver queries must always include `AND tenant_id = $current_tenant` to prevent cross-tenant resolution
- If cross-tenant dependencies are ever needed, make them an explicit, audited feature with separate authorization

**Phase:** Phase 1 dependency and multi-tenancy modules. Tenant isolation is a security boundary.

---

### 7.5 Stale Dependencies After Schedule Version Change

**What goes wrong:** Schedule A v1 has a dependency on Schedule B. Schedule A is updated to v2 with a new cron expression. The existing dependency still references Schedule A's old occurrences/jobs. New occurrences from v2 do not inherit the dependency, or worse, old dependencies are applied to new occurrences that have different semantics.

**Warning signs:**
- After updating a schedule, its dependencies stop working
- Old dependency states interfere with new occurrences from the updated schedule
- `generation` field in occurrences does not align with dependency `from_ref_id`

**Prevention strategy:**
- When a schedule definition changes (new generation), explicitly re-evaluate all dependencies: are they still valid? Do they apply to the new generation?
- Store dependencies at the schedule level (not the occurrence/job level) so they automatically apply to all future occurrences
- If dependencies reference specific occurrences or jobs (not schedules), document that they are one-shot and do not survive version changes
- Implement a dependency migration step during schedule updates: old pending dependencies are either carried forward or explicitly canceled

**Phase:** Phase 1 schedule versioning and dependency interaction. This is an architectural decision about dependency semantics.

---

## Summary: Phase Mapping

| Pitfall | Phase | Severity |
|---------|-------|----------|
| 1.1 Promotion window race | Phase 1 - Core | Critical |
| 1.2 Memory wheel drift from DB | Phase 1 - Core | High |
| 1.3 Non-power-of-two wheel sizes | Phase 1 - Core | Medium |
| 1.4 Wheel rebuild dropping in-flight | Phase 1 - Partitions | Critical |
| 2.1 Hot row contention on next_fire_time | Phase 1 - Schema | High |
| 2.2 Index bloat from state churn | Phase 1 - Schema | High |
| 2.3 Connection pool exhaustion | Phase 1 - Infrastructure | High |
| 2.4 Sequential scan on job polling | Phase 1 - Schema | High |
| 3.1 Fencing token not checked on writes | Phase 1 - Leases | Critical |
| 3.2 Lease renewal goroutine outlives ownership | Phase 1 - Leases | Critical |
| 3.3 Thundering herd on lease expiry | Phase 2 - Cluster | Medium |
| 3.4 Partition count impossible to change | Phase 1 - Architecture | High |
| 4.1 Reconnect storm after restart | Phase 2 - Transport | Medium |
| 4.2 Half-open connections | Phase 2 - Transport | High |
| 4.3 Message ordering and backpressure | Phase 2 - Transport | Medium |
| 4.4 Executor identity confusion | Phase 2 - Transport | Medium |
| 5.1 Clock disagreement on "now" | Phase 1 - Core | Critical |
| 5.2 DST double-fire / missed fire | Phase 1 - Scheduling | High |
| 5.3 Lease TTL miscalculated under skew | Phase 1 - Leases | Critical |
| 6.1 catch_up without cap | Phase 1 - Misfire | High |
| 6.2 Grace window inconsistency | Phase 1 - Misfire | Medium |
| 6.3 Misfire evaluated before dependencies | Phase 1 - Design | High |
| 6.4 Backpressure override oscillation | Phase 2 - Hardening | Medium |
| 7.1 Cycle detection not transactional | Phase 1 - Dependencies | Critical |
| 7.2 Fan-out resolution storm | Phase 1 - Dependencies | High |
| 7.3 Threshold mode partial failures | Phase 1 - Dependencies | High |
| 7.4 Cross-tenant dependency leak | Phase 1 - Security | Critical |
| 7.5 Stale deps after version change | Phase 1 - Versioning | Medium |

---

*Research completed: 2026-02-21*
*Source: Domain expertise applied to tick-engine project specifications (PROJECT.md, concepts.md, ARCHITECTURE.md, CONCERNS.md)*
