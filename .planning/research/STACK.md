# Stack Research: Distributed Scheduling System in Go

**Research Date:** 2026-02-21
**Project:** tick-engine
**Dimension:** Technology stack for greenfield distributed scheduling system
**Downstream Consumer:** Roadmap creation and initial implementation

---

## Executive Summary

This document prescribes the standard 2025/2026 Go stack for building tick-engine, a distributed scheduling system targeting ~1000 QPS per node with PostgreSQL persistence, WebSocket executor transport, and a two-tier time wheel. Every recommendation includes a specific version, rationale, and confidence level. Anti-recommendations (what NOT to use) are called out explicitly.

---

## 1. Language and Runtime

### Go 1.24+

- **Version:** Go 1.24 (released Feb 2025) or Go 1.25 (released Aug 2025)
- **Confidence:** HIGH
- **Rationale:** Go 1.24 introduced `rand/v2` improvements and enhanced toolchain management. Go 1.25 adds `go.sum` verification improvements. Both are current stable releases supported by all recommended libraries. The project requires goroutine-per-partition concurrency, channel-based signaling, and `context.Context` propagation -- all first-class Go strengths.
- **What NOT to use:** Do not target Go 1.22 or earlier. The `log/slog` stdlib (Go 1.21+) is a hard dependency, and several libraries now require Go 1.24+.

---

## 2. PostgreSQL Driver and Connection Pooling

### pgx v5 (`github.com/jackc/pgx/v5`) -- v5.8.0

- **Version:** v5.8.0 (Dec 26, 2025)
- **Confidence:** HIGH
- **Rationale:** pgx is the de facto standard PostgreSQL driver for Go in 2025. It provides:
  - Native PostgreSQL wire protocol (no `database/sql` overhead when used directly)
  - Built-in connection pooling via `pgxpool` with configurable min/max connections, health checks, and lifecycle hooks
  - COPY protocol support for bulk inserts (critical for batch occurrence materialization)
  - Named prepared statements (reduces parse overhead for hot-path queries like lease renewal and job claiming)
  - Row-level tracing hooks (`pgx.QueryTracer`) for OpenTelemetry integration
  - `pgtype` package with rich PostgreSQL type support (intervals, timestamps with timezone, JSONB)
  - Advisory lock support for distributed coordination primitives
- **Connection Pooling:** Use `pgxpool.Pool` directly. It exposes `Stat()` for Prometheus metrics (acquired connections, idle connections, wait time). Configure `MaxConns` to `runtime.NumCPU() * 2` per service instance, `HealthCheckPeriod` to 30s, `MaxConnLifetimeJitter` to prevent thundering herd on reconnection.
- **What NOT to use:**
  - `lib/pq` -- effectively abandoned; no active development since 2023; lacks COPY, advisory locks, and modern type support
  - `database/sql` wrapper around pgx -- adds unnecessary abstraction for this project. Use pgx's native interface directly for performance-critical paths (lease CAS, job claim, occurrence dedupe). Reserve `database/sql` compatibility only if you need to swap drivers, which this project explicitly does not (PostgreSQL is a hard constraint)
  - `go-pg` / `bun` ORM -- adds query-builder abstraction that obscures the SQL. For a system where query correctness is safety-critical (CAS on leases, atomic state transitions), write explicit SQL

### pgxpool Configuration Recommendations

```go
config.MaxConns = int32(runtime.NumCPU() * 2)
config.MinConns = 4
config.MaxConnLifetime = 30 * time.Minute
config.MaxConnLifetimeJitter = 5 * time.Minute
config.MaxConnIdleTime = 5 * time.Minute
config.HealthCheckPeriod = 30 * time.Second
```

---

## 3. Database Migrations

### goose v3 (`github.com/pressly/goose/v3`) -- v3.26.0

- **Version:** v3.26.0 (Oct 3, 2025)
- **Confidence:** HIGH
- **Rationale:** goose is the most widely adopted Go migration tool with PostgreSQL support. Key advantages for tick-engine:
  - Supports both SQL and Go-based migrations (SQL for schema, Go for data migrations during rebalance)
  - Embeddable as a library (call from `main()` on startup) or standalone CLI
  - Sequential versioned migrations with `Up` and `Down` support
  - Transaction-per-migration by default (critical for schema safety)
  - Works with `pgx` via `goose.SetDialect("postgres")` and `database/sql` adapter
- **What NOT to use:**
  - `golang-migrate/migrate` v4 -- while popular (v4.19.1), it has a more complex driver/source abstraction that adds unnecessary indirection. goose is simpler and sufficient
  - `atlas` -- powerful but opinionated toward declarative schema management. For a system with complex migration ordering (indexes depend on partitioning strategy), imperative migrations are safer
  - Hand-rolled migrations -- error-prone, no rollback tracking

---

## 4. HTTP Router

### chi v5 (`github.com/go-chi/chi/v5`) -- v5.2.5

- **Version:** v5.2.5 (Feb 5, 2026)
- **Confidence:** HIGH
- **Rationale:** chi is the standard lightweight router for Go services that need more than `net/http.ServeMux` but less than a full framework. Key advantages:
  - 100% compatible with `net/http` -- handlers are `http.HandlerFunc`, no proprietary context
  - Middleware chaining (logging, recovery, request ID, tenant extraction, auth)
  - Route groups for manager API vs health/metrics endpoints
  - Zero external dependencies
  - ~1000 LOC -- easy to audit and understand
  - Used by the Go community as the default choice when `net/http` routing (Go 1.22+ enhanced mux) is insufficient
- **Manager API:** Use chi for the schedule CRUD REST API (manager service). The scheduler and executor services use WebSocket, not REST, for their hot paths.
- **What NOT to use:**
  - `gorilla/mux` -- archived/unmaintained since 2022; community has moved on
  - `gin` -- faster benchmarks but brings its own `gin.Context` that breaks `net/http` compatibility and complicates middleware reuse
  - `echo` v4/v5 -- similar to gin in wrapping `http.Handler`; v5 is not yet stable; echo's `echo.Context` is non-standard
  - `net/http.ServeMux` alone -- Go 1.22 added method-based routing, but it still lacks middleware chaining, route groups, and URL parameter extraction at the level needed for a multi-tenant API

---

## 5. WebSocket Library

### coder/websocket (`github.com/coder/websocket`) -- v1.8.14+

- **Version:** v1.8.14 (Sep 5, 2025; likely newer available)
- **Confidence:** HIGH
- **Rationale:** This is the successor to `nhooyr.io/websocket`, now maintained by Coder. It is the recommended WebSocket library for Go in 2025:
  - Built on `net/http` -- works with any HTTP server/mux including chi
  - Supports `context.Context` for cancellation and timeouts (critical for graceful shutdown and drain)
  - Concurrent-safe reads and writes (the executor connection model requires concurrent push-hints and pull-claims)
  - Automatic ping/pong with configurable intervals (required for executor heartbeats)
  - Compression support via `permessage-deflate` (reduces bandwidth for large job payloads)
  - Clean API: `Dial()` for client, `Accept()` for server, `Read()`/`Write()` for messages
  - ISC license (permissive)
- **Usage in tick-engine:**
  - **Scheduler service:** Accepts WebSocket connections from executors. Sends push-hints (job available notifications) and control commands (pause, drain, rebalance, throttle).
  - **Executor (client):** Maintains persistent WebSocket connection to scheduler. Receives hints, pulls jobs from DB, reports results.
  - **Connection management:** Use a connection registry per partition. On partition rebalance, drain connections for old partition assignments.
- **What NOT to use:**
  - `gorilla/websocket` -- archived since 2022. While still functional, it lacks `context.Context` support, has no concurrent write safety, and receives no security patches. Many tutorials still reference it; ignore them.
  - `gobwas/ws` -- low-level, requires manual frame handling. Only justified for extreme performance (100k+ concurrent connections per node). tick-engine targets hundreds of executor connections, not hundreds of thousands.
  - Raw `net` TCP -- unnecessarily low-level; loses HTTP upgrade, TLS, and proxy compatibility

---

## 6. Time Wheel Implementation

### Custom implementation (no external library)

- **Confidence:** HIGH
- **Rationale:** There is no widely adopted, production-quality hierarchical time wheel library in the Go ecosystem as of 2025. The available options (`RussellLuo/timingwheel`, `antlabs/timer`) are either:
  - Low star counts with no production users at scale
  - API designs that don't match tick-engine's per-partition ownership model
  - Missing features like wheel rebuild-from-DB and partition-scoped isolation

  tick-engine's time wheel has specific requirements that make a custom implementation the right choice:
  - **Per-partition isolation:** Each partition owns its own wheel segment. No shared state across partitions.
  - **DB-backed rebuild:** On partition rebalance, the wheel must be reconstructable from DB minute-buckets. This is not a generic timer feature.
  - **1-second tick resolution:** A simple slot array with 3600 slots (1 hour of seconds) per partition is sufficient. This is ~50 lines of code, not a library.
  - **Promotion from DB:** A background goroutine loads the next N minutes of occurrences from DB into the memory wheel. This is domain-specific logic, not reusable timer behavior.

- **Implementation approach:**
  ```
  type TimeWheel struct {
      slots    [3600]*list.List  // 1 hour of 1-second slots
      current  int               // current slot index
      baseTime time.Time         // time corresponding to slot 0
  }
  ```
  - `Add(scheduledTime, occurrence)` -- computes slot index, appends to slot's list
  - `Tick()` -- advances current, returns all items in the new slot
  - `Rebuild(occurrences []Occurrence)` -- clears and repopulates from DB query
  - Wrap in a `PartitionWheel` that maps `partitionID -> *TimeWheel`

- **What NOT to use:**
  - `time.AfterFunc` / `time.Timer` per occurrence -- O(n) timers overwhelm the runtime scheduler at 1000 QPS. The time wheel provides O(1) insert and O(1) tick.
  - External timer libraries -- they add a dependency for code that must be tightly coupled to the partition lifecycle and DB promotion logic anyway
  - Redis-based delay queues (e.g., `ZRANGEBYSCORE`) -- explicitly out of scope per PROJECT.md

---

## 7. Cron Expression Parsing

### robfig/cron v3 (`github.com/robfig/cron/v3`) -- v3.0.1

- **Version:** v3.0.1 (stable since Jan 2020; no breaking changes expected)
- **Confidence:** HIGH
- **Rationale:** This is the undisputed standard for cron expression parsing in Go. Every Go scheduling project uses it. Key features:
  - Standard 5-field cron expressions and optional seconds field
  - `cron.ParseStandard()` for 5-field, `cron.NewParser(cron.SecondOptional | ...)` for custom formats
  - `Schedule.Next(time.Time) time.Time` -- exactly the interface needed for occurrence materialization
  - Timezone-aware scheduling via `cron.WithLocation()`
  - Zero external dependencies
- **Usage:** Use ONLY the parser/`Schedule` interface for computing `next_fire_time`. Do NOT use the `cron.Cron` scheduler (the runner that manages goroutines). tick-engine has its own materialization loop and time wheel; it only needs the math.
- **What NOT to use:**
  - `cron.Cron` (the scheduler component of the same library) -- tick-engine IS the scheduler; using cron's built-in runner would create conflicting scheduling loops
  - `adhocore/gronx` -- alternative parser, but less battle-tested and fewer adopters
  - Custom cron parser -- cron expression parsing has subtle edge cases (DST transitions, February 29, etc.) that robfig/cron handles correctly

---

## 8. Configuration Management

### koanf v2 (`github.com/knadh/koanf/v2`) -- v2.3.2

- **Version:** v2.3.2 (Jan 25, 2026)
- **Confidence:** MEDIUM-HIGH
- **Rationale:** koanf is the modern replacement for Viper in Go projects that need multi-source configuration without Viper's heavy dependency tree. Advantages:
  - Providers: file (YAML/TOML/JSON), environment variables, command-line flags
  - Clean merge semantics (env overrides file overrides defaults)
  - Struct unmarshalling with `mapstructure` tags
  - Minimal dependencies compared to Viper
  - No global state -- multiple koanf instances for different config scopes
- **tick-engine config needs:** Lease TTL, promotion window, tick interval, batch sizes, DB connection string, WebSocket listen address, tenant defaults, partition count. koanf handles all of these with environment variable override for container deployment.
- **Alternative:** `spf13/viper` v1.21.0 is still viable and more widely known, but its dependency tree is significantly larger (pulls in `fsnotify`, `pflag`, `mapstructure`, `hcl`, etc.). For a new project, koanf is cleaner.
- **What NOT to use:**
  - Hand-rolled `os.Getenv()` -- doesn't scale to 20+ config knobs with defaults, validation, and structured access
  - `envconfig` alone -- fine for 12-factor apps but lacks file-based config and merge semantics needed for operator tuning guides

---

## 9. Testing Framework

### Standard library `testing` + testify v1.11.1

- **Version:** testify v1.11.1 (Aug 27, 2025)
- **Confidence:** HIGH
- **Rationale:** Go's built-in `testing` package is the foundation. testify adds assertions and mocking that reduce boilerplate:
  - `assert` -- readable assertions: `assert.Equal(t, expected, actual)` vs manual `if` checks
  - `require` -- assertions that stop the test on failure (critical for setup steps)
  - `suite` -- test suites with `SetupTest`/`TeardownTest` for database-backed integration tests
  - `mock` -- interface mocking for unit tests of service layers
- **What NOT to use:**
  - `gocheck` -- abandoned
  - `ginkgo`/`gomega` -- BDD-style testing is not idiomatic Go; adds significant cognitive overhead for contributors
  - `goconvey` -- same BDD concern; additionally its web UI encourages testing patterns that don't compose well with CI

### testcontainers-go (`github.com/testcontainers/testcontainers-go`) -- v0.40.0+

- **Version:** v0.40.0 (Nov 6, 2025; likely newer available)
- **Confidence:** HIGH
- **Rationale:** Integration tests for tick-engine MUST run against real PostgreSQL. testcontainers-go spins up ephemeral Docker containers:
  - `testcontainers.GenericContainer` with `postgres:16-alpine` image
  - Automatic port mapping and connection string generation
  - Container cleanup on test completion
  - Supports parallel test execution with isolated containers
  - PostgreSQL module available: `github.com/testcontainers/testcontainers-go/modules/postgres`
- **Usage:** Create a shared `TestDB(t *testing.T) *pgxpool.Pool` helper that starts a PostgreSQL container, runs goose migrations, and returns a connection pool. Use `t.Cleanup()` for teardown.
- **What NOT to use:**
  - SQLite in-memory for testing -- PostgreSQL-specific features (advisory locks, `FOR UPDATE SKIP LOCKED`, `COPY`, `LISTEN/NOTIFY`) cannot be tested
  - Shared test database -- creates test interference and ordering dependencies
  - Mocking the entire database layer -- misses query bugs, schema mismatches, and transaction semantics

### uber-go/mock (`go.uber.org/mock`) -- v0.6.0

- **Version:** v0.6.0 (Aug 18, 2025)
- **Confidence:** MEDIUM-HIGH
- **Rationale:** Code-generated mocks for Go interfaces. Successor to `golang/mock` (which is archived). Use for unit-testing service layers that depend on repository interfaces.
  - `mockgen` generates type-safe mock implementations
  - Expectation-based assertions (`EXPECT().Method().Return()`)
  - Works with `go generate` for CI integration
- **When to use:** Mock repository interfaces when testing scheduler logic, dependency resolver logic, or executor retry logic in isolation. Do NOT mock pgx directly.
- **What NOT to use:**
  - `golang/mock` -- archived; uber-go/mock is the maintained fork
  - `testify/mock` -- functional but less type-safe than generated mocks; manual mock implementations are error-prone for interfaces with many methods

---

## 10. Observability

### Logging: `log/slog` (stdlib)

- **Version:** Go 1.21+ stdlib (stable)
- **Confidence:** HIGH
- **Rationale:** `log/slog` is the standard structured logging interface in Go since 1.21. For a new project in 2025, there is no reason to add an external dependency:
  - JSON handler for production: `slog.NewJSONHandler(os.Stdout, nil)`
  - Text handler for development: `slog.NewTextHandler(os.Stderr, nil)`
  - Structured attributes: `slog.Info("job dispatched", "job_id", jobID, "tenant_id", tenantID, "partition", partitionID)`
  - `slog.With()` for creating child loggers with bound context (attach tenant_id, partition_id to all logs in a scope)
  - Context-aware: `slog.InfoContext(ctx, ...)` propagates trace IDs
- **What NOT to use:**
  - `go.uber.org/zap` -- excellent library (v1.27.1) but unnecessary for a new project. slog provides the same structured logging with zero dependencies. If you later need zap's performance (benchmarked faster at extreme throughput), you can plug a zap handler behind the slog interface.
  - `logrus` -- effectively legacy; structured logging, but slog supersedes it
  - `zerolog` -- same argument as zap; only justified if slog's allocation profile becomes a measured bottleneck

### Metrics: Prometheus client (`github.com/prometheus/client_golang`) -- v1.23.2

- **Version:** v1.23.2 (Sep 5, 2025)
- **Confidence:** HIGH
- **Rationale:** Prometheus is the de facto standard for Go service metrics. The client library provides:
  - Counter, Gauge, Histogram, Summary metric types
  - `promhttp.Handler()` for `/metrics` endpoint
  - Labels for multi-dimensional metrics (tenant_id, partition_id, schedule_type)
  - Collector interface for custom metrics (pool stats from pgxpool, wheel depth)
- **tick-engine metrics to instrument:**
  - `tick_engine_due_lag_seconds` (histogram) -- delay from scheduled_time to actual materialization
  - `tick_engine_job_latency_seconds` (histogram) -- end-to-end job execution latency
  - `tick_engine_retry_total` (counter, labels: tenant, outcome)
  - `tick_engine_misfire_total` (counter, labels: tenant, policy)
  - `tick_engine_lease_churn_total` (counter, labels: partition)
  - `tick_engine_wheel_depth` (gauge, labels: partition) -- items in memory wheel
  - `tick_engine_queue_depth` (gauge, labels: tenant, state) -- jobs by state
  - `tick_engine_ws_connections` (gauge) -- active WebSocket executor connections
  - `tick_engine_pgxpool_*` (gauges) -- connection pool stats from `pgxpool.Stat()`
- **What NOT to use:**
  - OpenTelemetry metrics alone -- OTel metrics are stable but Prometheus is the collection backend for 90%+ of Go infrastructure. Use Prometheus client directly and export via OTel collector if needed.
  - StatsD / Datadog client -- vendor-specific; Prometheus is vendor-neutral
  - `expvar` -- too primitive for labeled metrics

### Tracing: OpenTelemetry (`go.opentelemetry.io/otel`) -- v1.40.0

- **Version:** v1.40.0 (Feb 2, 2026)
- **Confidence:** HIGH
- **Rationale:** OpenTelemetry is the industry standard for distributed tracing. The Go SDK is stable (traces and metrics both GA). For tick-engine:
  - Trace the full chain: schedule creation -> occurrence materialization -> job dispatch -> executor run -> completion
  - Propagate trace context through WebSocket messages (inject `traceparent` header into push-hints)
  - Span attributes: `tenant_id`, `schedule_id`, `job_id`, `run_id`, `partition_id`
  - Exporters: OTLP (to Jaeger, Grafana Tempo, or any OTel-compatible backend)
  - pgx integration: `github.com/jackc/pgx/v5` supports `QueryTracer` interface -- implement with OTel spans for DB query visibility
- **Packages to use:**
  - `go.opentelemetry.io/otel` -- API
  - `go.opentelemetry.io/otel/sdk/trace` -- SDK
  - `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc` -- OTLP gRPC exporter
  - `go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp` -- HTTP middleware for chi
- **What NOT to use:**
  - Jaeger client library directly -- deprecated in favor of OTel
  - Zipkin client -- same; OTel is the convergence point
  - Custom trace ID propagation -- use W3C `traceparent` standard via OTel

---

## 11. Additional Libraries

### ID Generation: ULID (`github.com/oklog/ulid/v2`) -- v2.1.1

- **Version:** v2.1.1 (Apr 13, 2024; stable)
- **Confidence:** HIGH
- **Rationale:** ULIDs are lexicographically sortable, time-ordered, and 128-bit. Ideal for job_id, run_id, occurrence_id:
  - Time-ordered: enables efficient range queries and natural ordering
  - Shorter string representation than UUID (26 chars vs 36)
  - Monotonic generation within same millisecond via `ulid.Monotonic()`
  - Compatible with PostgreSQL `bytea` or `char(26)` columns
- **What NOT to use:**
  - UUID v4 -- random, not sortable, poor index locality for time-series queries
  - UUID v7 -- viable alternative (time-ordered UUID), but Go stdlib lacks a v7 generator; would need `google/uuid` which added v7 support. ULID has a more established Go library.
  - Auto-increment integers -- not suitable for distributed ID generation without coordination

### Retry/Backoff: cenkalti/backoff v5 (`github.com/cenkalti/backoff/v5`) -- v5.0.3

- **Version:** v5.0.3 (Jul 23, 2025)
- **Confidence:** MEDIUM
- **Rationale:** Provides exponential backoff with jitter for transient failure retry in internal components (DB reconnection, lease renewal retry, WebSocket reconnection). v5 uses generics for cleaner API.
- **Note:** tick-engine's user-facing retry policies (per-job `RetryPolicy`) should be implemented as domain logic, not delegated to this library. Use cenkalti/backoff only for infrastructure-level retries.
- **Alternative:** Implement a simple `backoff.Exponential()` inline -- it's ~20 lines of code. The library is a convenience, not a necessity.

### JSON: `encoding/json` (stdlib) or `github.com/goccy/go-json`

- **Version:** stdlib (Go 1.24+)
- **Confidence:** MEDIUM-HIGH
- **Rationale:** Job payloads are JSON. The stdlib `encoding/json` is sufficient for correctness. If payload serialization becomes a bottleneck at 1000 QPS, `goccy/go-json` is a drop-in replacement with 2-3x faster marshaling.
- **Recommendation:** Start with stdlib. Profile before adding a dependency.

---

## 12. Project Structure

### Standard Go Layout

Follow the official Go module layout for multi-binary projects:

```
tick-engine/
    go.mod
    go.sum
    cmd/
        manager/
            main.go           # Manager service entry point
        scheduler/
            main.go           # Scheduler service entry point
        executor/
            main.go           # Executor service entry point (example/reference)
    internal/
        domain/
            schedule.go       # ScheduleDefinition, ScheduleState types
            job.go            # Job, JobState types
            occurrence.go     # Occurrence types and dedupe logic
            run.go            # Run types
            dependency.go     # Dependency, DependencyState types
            lease.go          # Lease, fencing token types
            tenant.go         # Tenant, ResourcePolicy types
            misfire.go        # MisfirePolicy enum and logic
        scheduler/
            loop.go           # Main scheduler tick loop
            materializer.go   # Occurrence materialization
            wheel.go          # Time wheel implementation
            partition.go      # Partition manager (lease acquisition, renewal)
            dispatcher.go     # Job dispatch coordinator
        executor/
            client.go         # WebSocket client for executor connections
            handler.go        # Handler invocation and result reporting
            retry.go          # Retry policy engine
        resolver/
            resolver.go       # Dependency resolution engine
            state.go          # Dependency state machine
        manager/
            api.go            # REST API handlers (chi routes)
            validation.go     # Schedule definition validation
            dag.go            # DAG cycle detection
        storage/
            postgres.go       # pgxpool initialization and helpers
            migrate.go        # goose migration runner
            queries/          # SQL queries (or sqlc-generated code)
            schedule_repo.go  # Schedule CRUD
            job_repo.go       # Job queries (claim, state transition)
            occurrence_repo.go
            lease_repo.go     # Lease acquire, renew, release
            audit_repo.go
        transport/
            ws_server.go      # WebSocket server (accept connections, manage registry)
            ws_client.go      # WebSocket client (connect, reconnect, heartbeat)
            protocol.go       # Message types for push-hint / pull-claim / control
        config/
            config.go         # koanf setup, struct definitions, defaults
        observability/
            metrics.go        # Prometheus metric definitions
            tracing.go        # OTel tracer setup
            logging.go        # slog configuration
    migrations/
        001_initial_schema.sql
        002_indexes.sql
    pkg/
        client/
            client.go         # Public SDK for creating schedules (manager API client)
    deployments/
        docker-compose.yml    # Local dev: PostgreSQL, Jaeger/Tempo
        Dockerfile            # Multi-stage build
    Makefile                  # build, test, lint, migrate targets
```

### Key Conventions

- **`internal/`** -- All business logic lives here. Prevents external imports of internal packages. This is the standard Go convention.
- **`cmd/`** -- Each service binary gets its own `main.go`. Dependency injection happens here.
- **`pkg/`** -- Only for code intended to be imported by external consumers (e.g., a client SDK).
- **`internal/domain/`** -- Pure domain types with no external dependencies. State machines, enums, validation.
- **`internal/storage/`** -- All database access. No database types leak into domain or service layers.
- **`internal/transport/`** -- WebSocket protocol handling, message serialization. Decoupled from business logic.
- **`migrations/`** -- Top-level for visibility. Run by goose on startup or via CI.
- **No `src/` directory** -- Go projects do not use `src/`. The existing STRUCTURE.md references `src/` which is a TypeScript convention; this must be corrected for Go.

### What NOT to do

- Do not use the `golang-standards/project-layout` repository as a template -- it is not official and has been criticized by the Go team. Follow `go.dev/doc/modules/layout` instead.
- Do not put Go code in a `src/` directory.
- Do not create `models/`, `controllers/`, `services/` -- these are MVC patterns from other ecosystems. Go uses domain-oriented packages.
- Do not use barrel files or `index.go` -- Go imports are explicit per-package.

---

## 13. Build and Development Tooling

### Linting: golangci-lint

- **Confidence:** HIGH
- **Rationale:** Standard Go meta-linter. Configure with `.golangci.yml` enabling: `errcheck`, `govet`, `staticcheck`, `unused`, `gosec`, `gocritic`, `goimports`.

### Code Generation: `go generate` + sqlc (optional)

- **Confidence:** MEDIUM
- **Rationale:** `sqlc` generates type-safe Go code from SQL queries. Excellent fit for tick-engine's many repository queries. Alternative: hand-written pgx queries with `pgx.RowToStructByName`. Evaluate both during initial implementation.

### Makefile Targets

```makefile
build:       go build ./cmd/...
test:        go test ./...
test-int:    go test -tags integration ./...
lint:        golangci-lint run
migrate:     go run ./cmd/migrate up
generate:    go generate ./...
docker:      docker compose up -d
```

---

## 14. Version Matrix Summary

| Component | Library | Version | Confidence |
|-----------|---------|---------|------------|
| Language | Go | 1.24+ | HIGH |
| PostgreSQL driver | jackc/pgx/v5 | v5.8.0 | HIGH |
| Connection pool | pgxpool (in pgx) | v5.8.0 | HIGH |
| Migrations | pressly/goose/v3 | v3.26.0 | HIGH |
| HTTP router | go-chi/chi/v5 | v5.2.5 | HIGH |
| WebSocket | coder/websocket | v1.8.14+ | HIGH |
| Time wheel | Custom | N/A | HIGH |
| Cron parsing | robfig/cron/v3 | v3.0.1 | HIGH |
| Configuration | knadh/koanf/v2 | v2.3.2 | MEDIUM-HIGH |
| Assertions | stretchr/testify | v1.11.1 | HIGH |
| Integration tests | testcontainers-go | v0.40.0+ | HIGH |
| Mock generation | uber-go/mock | v0.6.0 | MEDIUM-HIGH |
| Logging | log/slog (stdlib) | Go 1.21+ | HIGH |
| Metrics | prometheus/client_golang | v1.23.2 | HIGH |
| Tracing | opentelemetry-go | v1.40.0 | HIGH |
| ID generation | oklog/ulid/v2 | v2.1.1 | HIGH |
| Retry/backoff | cenkalti/backoff/v5 | v5.0.3 | MEDIUM |

---

## 15. Decisions Deferred

| Decision | When to Decide | Options |
|----------|---------------|---------|
| sqlc vs hand-written queries | During storage layer implementation | sqlc for type safety vs pgx.RowTo for flexibility |
| goccy/go-json vs stdlib | After profiling payload serialization | Switch only if measured bottleneck |
| Separate resolver service vs co-located | During scheduler implementation | Start co-located, extract if CPU-bound |
| Rate limiting library | During backpressure implementation | `golang.org/x/time/rate` (stdlib-adjacent) |
| API documentation | After manager API stabilizes | go-swagger or oapi-codegen from OpenAPI spec |

---

## 16. Confidence Level Definitions

- **HIGH:** Industry consensus, battle-tested at scale, no credible alternative for this use case. Use without further evaluation.
- **MEDIUM-HIGH:** Strong choice with minor alternatives. Proceed unless specific project constraint conflicts.
- **MEDIUM:** Reasonable choice but alternatives exist with different tradeoffs. Revisit if early implementation reveals friction.
- **LOW:** Speculative; needs proof-of-concept before committing.

---

*Research completed: 2026-02-21*
*Versions verified against pkg.go.dev as of research date*
*Next step: Feed into roadmap creation for tick-engine v1 implementation*
