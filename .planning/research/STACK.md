# Stack Research: v1.1 Runtime Engine Additions

**Domain:** Distributed scheduling system -- runtime engine layer
**Researched:** 2026-02-24
**Confidence:** HIGH
**Scope:** NEW dependencies only. Existing stack (pgx v5.8.0, chi v5.2.5, goose v3.26.0, koanf v2.3.2, robfig/cron v3.0.1, ulid v2.1.1, hashicorp/raft v1.7.3, golang.org/x/time v0.14.0) is validated and unchanged.

---

## Existing Stack (DO NOT CHANGE)

These are shipped in v1.0 and remain as-is:

| Component | Library | Version | Status |
|-----------|---------|---------|--------|
| Language | Go | 1.25.0 | Locked |
| PostgreSQL driver | jackc/pgx/v5 | v5.8.0 | Locked |
| HTTP router | go-chi/chi/v5 | v5.2.5 | Locked |
| Migrations | pressly/goose/v3 | v3.26.0 | Locked |
| Config | knadh/koanf/v2 | v2.3.2 | Locked |
| Cron parsing | robfig/cron/v3 | v3.0.1 | Locked |
| ID generation | oklog/ulid/v2 | v2.1.1 | Locked |
| Consensus | hashicorp/raft | v1.7.3 | Locked |
| Rate limiting | golang.org/x/time | v0.14.0 | Locked |
| Validation | go-playground/validator/v10 | v10.30.1 | Locked |
| Hash ring | serialx/hashring | v0.0.0 | Locked |
| Logging | log/slog (stdlib) | Go 1.25 | Locked |

---

## New Dependencies for v1.1

### 1. WebSocket: gorilla/websocket v1.5.3

| Field | Value |
|-------|-------|
| **Module** | `github.com/gorilla/websocket` |
| **Version** | v1.5.3 |
| **Purpose** | Persistent scheduler-to-executor connections for push-hint/pull-claim dispatch and control plane commands |
| **Confidence** | HIGH |

**Why gorilla/websocket over coder/websocket:**

The v1.0 research recommended `coder/websocket` (nhooyr successor) for its native `context.Context` support and concurrent write safety. After deeper analysis for v1.1's actual usage patterns, gorilla/websocket is the better fit:

1. **Tick-engine's write pattern is already serialized.** The scheduler sends push-hints and control commands from a single goroutine per connection (the connection writer loop). There is no concurrent write scenario -- a write-pump goroutine reads from a channel and writes sequentially. Gorilla's "no concurrent writes" constraint costs nothing because the architecture already serializes writes through a channel.

2. **gorilla/websocket is unarchived and maintained.** New core maintainers joined in mid-2024. Releases continue through 2025 (v1.5.3). The "archived" concern from the v1.0 research is no longer valid.

3. **Battle-tested at massive scale.** Used by Kubernetes API server, Grafana, ArgoCD, and essentially every major Go infrastructure project. gorilla/websocket is the most widely deployed WebSocket library in Go.

4. **Chi integration is trivial.** The `Upgrader.Upgrade(w, r, nil)` call works directly in any `http.HandlerFunc`, which is what chi routes accept. No adapter needed.

5. **Simpler mental model.** One goroutine reads, one goroutine writes, both coordinated via channels. This matches tick-engine's existing concurrency patterns (channel-based semaphore in Dispatcher, goroutine-per-partition in Materializer).

**Where coder/websocket would be better:** If executors needed to send large concurrent payloads back to the scheduler without a write-pump. tick-engine executors report results to the DB (not back over WebSocket), so this does not apply.

**Integration with existing stack:**

```go
// In chi router (server.go):
r.Get("/ws/executor", wsHandler.HandleConnect)

// Handler upgrades HTTP to WebSocket:
var upgrader = websocket.Upgrader{
    ReadBufferSize:  1024,
    WriteBufferSize: 1024,
    CheckOrigin:     func(r *http.Request) bool { return true }, // Auth via token in handshake
}

func (h *WSHandler) HandleConnect(w http.ResponseWriter, r *http.Request) {
    conn, err := upgrader.Upgrade(w, r, nil)
    // ... register connection, start read/write pumps
}
```

**Connection lifecycle for tick-engine:**

- Executor connects via `GET /ws/executor` with auth token in query param or header
- Server upgrades, registers connection in per-partition registry
- Write pump goroutine: reads from `chan []byte`, calls `conn.WriteMessage()`
- Read pump goroutine: reads executor messages (claim results, heartbeats), dispatches to handlers
- Ping/pong: gorilla's `SetPingHandler`/`SetPongHandler` with configurable deadline for liveness detection
- On partition rebalance: drain connections for reassigned partitions

---

### 2. Prometheus Metrics: prometheus/client_golang v1.21.1

| Field | Value |
|-------|-------|
| **Module** | `github.com/prometheus/client_golang` |
| **Version** | v1.21.1 |
| **Purpose** | Expose operational metrics via `/metrics` endpoint for Prometheus scraping |
| **Confidence** | HIGH |

**Why v1.21.1:** This is the latest stable release (Mar 4, 2025). v1.22.0 is in release-candidate status with experimental zstd support -- avoid RC versions in production infrastructure. v1.21.1 fixes a performance regression from v1.21.0 and an iOS build issue.

**Why Prometheus client over alternatives:**

- **Industry standard.** Prometheus is the metrics backend for 90%+ of Go infrastructure services. The client library is maintained by the Prometheus team itself.
- **Zero-config scraping.** Expose `promhttp.Handler()` on `/metrics`, point Prometheus at it. No collector agent, no push gateway required for the common case.
- **Label-based dimensionality.** tick-engine needs metrics partitioned by `tenant_id`, `partition_id`, `schedule_type`, `state` -- Prometheus labels handle this natively.
- **promauto for registration.** `promauto.NewHistogramVec(...)` auto-registers with the default registry, eliminating manual `MustRegister()` calls.
- **pgxpool stats integration.** The existing `pgxpool.Pool.Stat()` method returns connection pool metrics (acquired, idle, total, wait count/duration) that can be exported via a custom Prometheus Collector.

**What NOT to use:**

- **OpenTelemetry metrics directly** -- OTel metrics SDK is GA but adds significant complexity (meter provider, exporter, view configuration). For a system that exports to Prometheus anyway, use the Prometheus client directly. If OTel collection is needed later, use the Prometheus-to-OTLP bridge.
- **expvar** -- too primitive; no labels, no histograms, no Prometheus compatibility.
- **StatsD/Datadog client** -- vendor-specific push model. Prometheus pull model is simpler for infrastructure.

**Metrics to instrument (from PROJECT.md requirements):**

```go
// Package metrics defines all Prometheus metrics for tick-engine.
package metrics

import (
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"
)

// Scheduler metrics
var (
    DueLag = promauto.NewHistogramVec(prometheus.HistogramOpts{
        Namespace: "tick_engine",
        Name:      "due_lag_seconds",
        Help:      "Delay from scheduled fire time to actual materialization",
        Buckets:   []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60},
    }, []string{"tenant_id", "partition_id"})

    JobLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
        Namespace: "tick_engine",
        Name:      "job_latency_seconds",
        Help:      "End-to-end job execution latency from queued to completed",
        Buckets:   prometheus.DefBuckets,
    }, []string{"tenant_id", "handler_ref"})

    RetryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
        Namespace: "tick_engine",
        Name:      "retry_total",
        Help:      "Total retry attempts",
    }, []string{"tenant_id", "outcome"}) // outcome: retried, exhausted

    MisfireTotal = promauto.NewCounterVec(prometheus.CounterOpts{
        Namespace: "tick_engine",
        Name:      "misfire_total",
        Help:      "Total misfired occurrences by policy applied",
    }, []string{"tenant_id", "policy"})

    LeaseChurn = promauto.NewCounterVec(prometheus.CounterOpts{
        Namespace: "tick_engine",
        Name:      "lease_churn_total",
        Help:      "Partition lease acquisitions and releases",
    }, []string{"partition_id", "event"}) // event: acquired, released, expired

    WheelDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
        Namespace: "tick_engine",
        Name:      "wheel_depth",
        Help:      "Number of items currently in the memory time wheel",
    }, []string{"partition_id"})

    QueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
        Namespace: "tick_engine",
        Name:      "queue_depth",
        Help:      "Number of jobs by state",
    }, []string{"tenant_id", "state"})

    WSConnections = promauto.NewGauge(prometheus.GaugeOpts{
        Namespace: "tick_engine",
        Name:      "ws_connections_active",
        Help:      "Number of active WebSocket executor connections",
    })

    BackpressureEvents = promauto.NewCounterVec(prometheus.CounterOpts{
        Namespace: "tick_engine",
        Name:      "backpressure_events_total",
        Help:      "Backpressure events by type",
    }, []string{"tenant_id", "type"}) // type: throttled, shed, queued
)
```

**Integration with chi router:**

```go
import "github.com/prometheus/client_golang/prometheus/promhttp"

// In NewRouter(), outside /v1 group (no tenant auth required):
r.Handle("/metrics", promhttp.Handler())
```

No chi-specific middleware wrapper is needed. The `promhttp.Handler()` is a standard `http.Handler` that chi accepts directly. For per-route HTTP metrics, write a simple chi middleware (15 lines) that observes request duration and status code -- avoid third-party chi-prometheus middleware packages which add unnecessary dependencies for thin wrappers.

---

### 3. Time Wheel: Custom Implementation (no library)

| Field | Value |
|-------|-------|
| **Module** | None -- custom code in `internal/scheduler/wheel.go` |
| **Version** | N/A |
| **Purpose** | Per-partition in-memory timer for O(1) occurrence firing at 1-second resolution |
| **Confidence** | HIGH |

**Why custom, not a library:**

Evaluated the Go timing wheel ecosystem:

- **RussellLuo/timingwheel** -- Kafka-inspired, ~500 stars. Generic timer wheel with DelayQueue. Does not support per-partition isolation, DB-backed rebuild, or promotion window concept. Would require wrapping in so much adapter code that the wheel itself becomes incidental.
- **ankur-anand/taskwheel** -- Newer, O(1) per tick. Same problem: generic timer, no partition awareness, no rebuild-from-DB.
- **thinkgos/timer** -- Unlimited hierarchy, DelayQueue-driven advancement. Closest to what's needed but still generic.

tick-engine's time wheel has three domain-specific requirements that no library satisfies:

1. **Per-partition isolation.** Each leased partition owns a separate wheel instance. On partition rebalance, wheels are created/destroyed with the partition lifecycle.
2. **DB minute-bucket promotion.** A background goroutine queries `occurrences WHERE bucket_minute BETWEEN now AND now + promotion_window` and loads them into the wheel. This is tick-engine's specific query pattern.
3. **Rebuild on rebalance.** When a node acquires a partition, it rebuilds the wheel from DB state, reconciling any in-flight jobs. This requires domain knowledge of job states.

**Implementation is small:** A hierarchical timing wheel with 1-second granularity, 3600 slots (1 hour), and a promotion loop is approximately 150-200 lines of Go. The data structure is a circular array of linked lists -- standard CS, not library-worthy complexity.

**What the implementation needs from existing stack:**

- `pgxpool.Pool` for DB queries (promotion, rebuild)
- `slog.Logger` for structured logging of promotion/rebuild events
- `context.Context` for cancellation on partition loss

---

### 4. DAG Runtime Resolution: Custom Implementation (no library)

| Field | Value |
|-------|-------|
| **Module** | None -- custom code in `internal/resolver/` |
| **Version** | N/A |
| **Purpose** | Runtime dependency resolution for job DAGs with all/any/threshold patterns |
| **Confidence** | HIGH |

**Why custom:**

The existing v1.0 codebase already has DAG cycle detection at definition time (`internal/service/dag.go`). Runtime resolution is the complementary runtime component that evaluates whether a dependent job's prerequisites are met.

The resolution logic is domain-specific:

- **all** -- all upstream jobs must complete successfully
- **any** -- at least one upstream job must complete successfully
- **threshold** -- at least N of M upstream jobs must complete successfully

This is not a graph library problem. It is a state-machine evaluation: query `dependency_states` table, count completed/failed/pending, compare against the dependency pattern. The algorithm is 30-50 lines of code.

**What NOT to use:**

- Generic DAG libraries (`souleb/dag`, `heimdalr/dag`) -- these provide graph construction and traversal. tick-engine already has graph construction (definition time). Runtime resolution is a DB query + counting logic, not graph traversal.
- Workflow engines (Temporal SDK, Cadence) -- massively over-scoped. tick-engine IS the scheduler; embedding another scheduler's SDK would create circular dependencies in purpose.

**Integration points:**

- Extends existing `internal/service/dag.go` (cycle detection) with `internal/resolver/resolver.go` (runtime evaluation)
- Queries `dependency_states` table via new repository methods
- Called by the Dispatcher before executing a dependent job
- Updates `dependency_states` when upstream jobs complete

---

### 5. Structured Logging Enhancements: stdlib log/slog (no new dependency)

| Field | Value |
|-------|-------|
| **Module** | None -- stdlib `log/slog` already in use |
| **Version** | Go 1.25 stdlib |
| **Purpose** | Add correlation fields (tenant_id, schedule_id, job_id, run_id) to all log lines |
| **Confidence** | HIGH |

**No new dependency needed.** The codebase already uses `log/slog` with JSON handler. v1.1 adds structured correlation by creating scoped loggers:

```go
// Create a scoped logger for a job execution context:
logger := slog.With(
    "tenant_id", tenantID,
    "schedule_id", scheduleID,
    "job_id", jobID,
    "run_id", runID,
    "partition_id", partitionID,
)
logger.Info("job dispatched via websocket")
// Output: {"time":"...","level":"INFO","msg":"job dispatched via websocket",
//          "tenant_id":"...","schedule_id":"...","job_id":"...","run_id":"...","partition_id":"..."}
```

**Pattern for middleware correlation:**

```go
// HTTP middleware injects request_id and tenant_id into context logger:
func CorrelationMiddleware(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        logger := slog.With(
            "request_id", r.Header.Get("X-Request-ID"),
            "tenant_id", r.Header.Get("X-Tenant-ID"),
        )
        ctx := ContextWithLogger(r.Context(), logger)
        next.ServeHTTP(w, r.WithContext(ctx))
    })
}
```

**What NOT to add:**

- **zap** -- unnecessary; slog is sufficient and already in use. Adding zap would create two logging paths.
- **OpenTelemetry slog bridge (otelslog)** -- adds OTel dependency for log-trace correlation. Defer until tracing is implemented. slog's `InfoContext(ctx, ...)` already propagates context; the bridge can be added later without code changes.
- **logrus** -- legacy; slog supersedes it.

---

### 6. History API, Backpressure, Control Plane, Data Retention: No New Dependencies

These features are built entirely on existing stack components:

#### History API

- **Stack:** chi router (existing) + pgx queries (existing) + response/pagination helpers (existing in `internal/api/response/`)
- **Implementation:** New `handler.HistoryHandler` with `GET /v1/jobs` and `GET /v1/runs` endpoints. Cursor-based pagination using existing `response.Pagination` pattern. Filter by tenant, schedule, state, time range.
- **No new dependency.** This is a CRUD read layer over existing `jobs` and `runs` tables.

#### Backpressure Handling

- **Stack:** `golang.org/x/time/rate` (already in go.mod v0.14.0) + channel-based semaphore (already in Dispatcher)
- **Implementation:** The Dispatcher already implements backpressure via semaphore (`sem chan struct{}`). v1.1 extends this with:
  - Per-tenant token bucket using `rate.Limiter` (already available)
  - Saturation detection: when semaphore is >80% full, signal backpressure to WebSocket connections
  - Overflow policy: shed (reject), queue (buffer), or throttle (slow down push-hints)
- **No new dependency.** `golang.org/x/time/rate` is already imported.

#### Control Plane Commands

- **Stack:** WebSocket (new, gorilla/websocket above) + JSON message protocol (stdlib `encoding/json`)
- **Implementation:** Define a message envelope type with command discriminator:
  ```go
  type ControlMessage struct {
      Type    string          `json:"type"`    // "pause", "resume", "drain", "rebalance", "throttle"
      Payload json.RawMessage `json:"payload"`
  }
  ```
  Sent from scheduler to executors over the WebSocket write pump. Executors handle by adjusting local state (stop pulling, drain in-flight, adjust rate).
- **No new dependency.** JSON encoding + WebSocket transport.

#### Data Retention with TTL

- **Stack:** PostgreSQL (existing) + goose migrations (existing) + pgx scheduled queries (existing)
- **Implementation:** Two approaches, both using existing stack:
  1. **Partition-based retention (preferred for high volume):** Range-partition `jobs` and `runs` tables by `created_at` month. Drop old partitions via a retention goroutine. Requires goose migration to convert existing tables to partitioned tables.
  2. **DELETE-based retention (simpler, fine for moderate volume):** A background goroutine runs `DELETE FROM jobs WHERE state IN ('completed','failed') AND updated_at < now() - interval '$TTL'` periodically. Use `LIMIT` to bound each batch.
  - Dead-letter archival: Move expired dead-letter entries to a `dead_letters_archive` table or delete after configurable retention.
- **No new dependency.** PostgreSQL's native partitioning + scheduled deletes via Go goroutine.

---

## Recommended Stack

### New Dependencies (v1.1 additions)

| Technology | Version | Purpose | Why Recommended |
|------------|---------|---------|-----------------|
| gorilla/websocket | v1.5.3 | Scheduler-executor WebSocket transport | Battle-tested, unarchived, chi-compatible, matches serialized write-pump pattern |
| prometheus/client_golang | v1.21.1 | Operational metrics export | Industry standard, label-based dimensionality, native Go, zero-config scraping |

### Custom Implementations (no external dependency)

| Component | Location | Purpose | Why Custom |
|-----------|----------|---------|------------|
| Time wheel | `internal/scheduler/wheel.go` | Per-partition O(1) timer | Domain-specific: partition isolation, DB promotion, rebuild on rebalance |
| DAG resolver | `internal/resolver/` | Runtime dependency evaluation | Domain-specific: all/any/threshold patterns, state-machine counting |
| Correlation logging | `internal/observability/logging.go` | Structured log fields | stdlib slog.With() is sufficient; no library needed |
| History API | `internal/api/handler/history.go` | Job/run query endpoints | CRUD reads over existing tables with existing chi/pgx stack |
| Backpressure | `internal/dispatch/backpressure.go` | Tenant-aware load shedding | Extends existing semaphore + golang.org/x/time/rate already in go.mod |
| Control plane | `internal/transport/control.go` | Pause/resume/drain/rebalance commands | JSON messages over WebSocket, no special protocol needed |
| Data retention | `internal/storage/retention.go` | TTL cleanup for completed runs/jobs | PostgreSQL DELETE with LIMIT or partition drops, scheduled by Go goroutine |

---

## Installation

```bash
# New dependencies for v1.1 (add to existing go.mod)
go get github.com/gorilla/websocket@v1.5.3
go get github.com/prometheus/client_golang@v1.21.1
```

That is it. Two `go get` commands. Everything else is custom code or uses existing dependencies.

---

## Alternatives Considered

| Recommended | Alternative | Why Not |
|-------------|-------------|---------|
| gorilla/websocket v1.5.3 | coder/websocket v1.8.17 | gorilla is more battle-tested; coder/websocket's concurrent write safety is unnecessary for tick-engine's serialized write-pump pattern; gorilla's API is more widely understood |
| gorilla/websocket v1.5.3 | gobwas/ws | Too low-level; requires manual frame handling; only justified at 100k+ connections per node |
| prometheus/client_golang v1.21.1 | OpenTelemetry metrics SDK | OTel adds complexity (meter provider, exporter config) for the same Prometheus endpoint; use Prometheus client directly |
| prometheus/client_golang v1.21.1 | VictoriaMetrics Go client | Less adoption; Prometheus client is the universal standard |
| Custom time wheel | RussellLuo/timingwheel | No per-partition isolation, no DB promotion, no rebuild-from-DB; would need more wrapper code than the wheel itself |
| Custom DAG resolver | Generic DAG library | Runtime resolution is state-machine counting (30-50 lines), not graph traversal; libraries add complexity for no value |
| log/slog (stdlib) | uber-go/zap | zap would add a second logging path; slog is already in use and sufficient |
| DELETE-based retention | pg_partman extension | pg_partman requires PostgreSQL extension installation (ops burden); DELETE with LIMIT is simpler and sufficient at tick-engine's scale |

---

## What NOT to Add

| Avoid | Why | What to Do Instead |
|-------|-----|-------------------|
| OpenTelemetry SDK (tracing) | Adds 5+ transitive dependencies; tracing is not in v1.1 scope | Defer to v1.2; instrument with Prometheus metrics first |
| gRPC | Explicitly out of scope per PROJECT.md | WebSocket for executor transport |
| Redis | Explicitly out of scope per PROJECT.md; two-tier (memory + DB) is the design | Custom time wheel + PostgreSQL |
| External timer library | Domain-specific requirements make generic libraries a poor fit | Custom 150-line time wheel |
| chi-prometheus middleware | Thin wrapper adding a dependency for 15 lines of code | Write a simple chi middleware for HTTP request metrics |
| zap/zerolog | slog is already in use; switching creates two logging paths | Extend slog with correlation fields via slog.With() |
| testcontainers-go | Already recommended in v1.0 research; add when writing integration tests | Include in phase plan, not here |
| Message queue (NATS, RabbitMQ) | WebSocket + DB is sufficient for push-hint/pull-claim | Control plane messages over WebSocket |

---

## Version Compatibility

| Package | Compatible With | Notes |
|---------|-----------------|-------|
| gorilla/websocket v1.5.3 | Go 1.20+, chi v5, net/http | Upgrade handler works in any http.HandlerFunc |
| prometheus/client_golang v1.21.1 | Go 1.22+, chi v5, net/http | promhttp.Handler() is a standard http.Handler; requires Go 1.22 minimum which tick-engine exceeds (Go 1.25) |
| prometheus/client_golang v1.21.1 | pgx v5.8.0 | No direct interaction; pgxpool.Stat() values exported via custom Collector |
| gorilla/websocket v1.5.3 | koanf v2.3.2 | No interaction; WebSocket config (buffer sizes, timeouts) loaded via koanf |

---

## Integration Points with Existing Stack

### WebSocket + chi Router

gorilla/websocket upgrades happen inside standard `http.HandlerFunc` handlers registered on the chi router. The WebSocket endpoint lives alongside REST endpoints:

```
/v1/schedules/...    -- REST API (existing chi routes)
/v1/dead-letters/... -- REST API (existing chi routes)
/ws/executor         -- WebSocket upgrade (new gorilla/websocket handler)
/health              -- Health check (existing)
/ready               -- Readiness probe (existing)
/metrics             -- Prometheus metrics (new promhttp.Handler())
```

### Prometheus + pgxpool

Export pool stats by implementing `prometheus.Collector` that reads `pgxpool.Pool.Stat()`:

```go
type PoolStatsCollector struct {
    pool *pgxpool.Pool
    // gauge descriptors for acquired, idle, total, max connections
}

func (c *PoolStatsCollector) Collect(ch chan<- prometheus.Metric) {
    stat := c.pool.Stat()
    // emit gauges for stat.AcquiredConns(), stat.IdleConns(), etc.
}
```

### Prometheus + Existing Dispatcher

Instrument the existing `Dispatcher.Dispatch()` and `processResult()` methods by calling `metrics.JobLatency.Observe()`, `metrics.RetryTotal.Inc()`, etc. at state transition points. No structural changes to the Dispatcher -- just add metric calls alongside existing `slog` calls.

### WebSocket + Existing Dispatcher

The Dispatcher currently accepts `DispatchRequest` structs and executes handlers in-process. v1.1 adds a WebSocket dispatch path:

1. Materializer creates a job (existing flow)
2. Instead of in-process Dispatch, send a push-hint over WebSocket to the target executor
3. Executor receives hint, pulls job from DB via `SELECT FOR UPDATE SKIP LOCKED` (existing pattern)
4. Executor runs handler, reports result to DB (existing run/job state transitions)
5. Scheduler observes completion via DB poll or WebSocket ack

The existing `Dispatcher` interface remains; a new `WSDispatcher` adapter wraps WebSocket communication while the DB remains authoritative for state.

---

## Sources

- [gorilla/websocket GitHub](https://github.com/gorilla/websocket) -- confirmed unarchived, v1.5.3 available, actively maintained
- [gorilla/websocket pkg.go.dev](https://pkg.go.dev/github.com/gorilla/websocket) -- API docs, Upgrader pattern
- [coder/websocket GitHub](https://github.com/coder/websocket) -- evaluated as alternative, v1.8.17
- [Prometheus client_golang GitHub](https://github.com/prometheus/client_golang) -- v1.21.1 stable release (Mar 4, 2025)
- [Prometheus client_golang releases](https://github.com/prometheus/client_golang/releases) -- version history, v1.22.0-rc.0 in pre-release
- [promauto pkg.go.dev](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promauto) -- auto-registration API
- [promhttp pkg.go.dev](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promhttp) -- HTTP handler for metrics endpoint
- [Go slog blog post](https://go.dev/blog/slog) -- official structured logging guide
- [Better Stack slog guide](https://betterstack.com/community/guides/logging/logging-in-go/) -- context-aware logging patterns
- [RussellLuo/timingwheel](https://github.com/RussellLuo/timingwheel) -- evaluated, rejected for domain-specific reasons
- [PostgreSQL partitioning docs](https://www.postgresql.org/docs/current/ddl-partitioning.html) -- partition-based retention strategy
- [Data Egret retention strategies](https://dataegret.com/2025/05/data-archiving-and-retention-in-postgresql-best-practices-for-large-datasets/) -- PostgreSQL data retention best practices 2025
- [WebSocket in 2025 Go Forum](https://forum.golangbridge.org/t/websocket-in-2025/38671) -- community consensus on gorilla vs coder/websocket

---

*Stack research for: tick-engine v1.1 Runtime Engine*
*Researched: 2026-02-24*
*Delta from v1.0: +2 dependencies (gorilla/websocket, prometheus/client_golang), 0 changed, 0 removed*
