# Phase 6: Observability Foundation - Research

**Researched:** 2026-02-25
**Domain:** Prometheus metrics instrumentation + Go structured logging with context correlation
**Confidence:** HIGH

## Summary

Phase 6 builds a cross-cutting observability foundation that all subsequent v1.1 phases will instrument against. The project already uses `log/slog` with JSON output and passes `*slog.Logger` via dependency injection throughout the codebase. The observability work adds three capabilities: (1) a Prometheus metrics registry with a custom wrapper that enforces `te_` prefix naming and a label allowlist (panicking at startup on violation), (2) enriched structured logging with six mandatory correlation fields propagated via `context.Context`, and (3) a separate ops HTTP server on `:9090` serving `/metrics`, `/healthz`, and `/readyz`.

The codebase is Go 1.25+ using `log/slog` (stdlib). The project already has `*slog.Logger` wired through Materializer, Dispatcher, RecoveryScanner, and partition Manager via constructor injection. The main gap is that log lines lack correlation fields (tenant_id, schedule_id, job_id, run_id, component, partition_id) and no Prometheus metrics exist. The existing `/health` and `/ready` endpoints on port 8080 will be migrated to the ops server on port 9090.

**Primary recommendation:** Use `prometheus/client_golang` v1.21+ with a custom `NewRegistry()` and a thin `Registry` wrapper struct that validates metric names and labels at registration time. Use stdlib `log/slog` with a `LogFromContext` helper that extracts a pre-enriched logger from `context.Context`. No third-party logging library needed.

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- Namespace prefix: `te_` for all metrics (e.g. `te_job_latency_seconds`)
- Strict Prometheus suffixes: `_total` for counters, `_seconds` for durations, `_bytes` for sizes
- `tenant_id` as the universal label on every metric; component-specific labels (schedule_id, partition_id, etc.) added per-metric as needed
- Custom scheduler-tuned histogram buckets for latency: 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60 seconds
- JSON structured logging (one JSON object per line)
- Six standard fields on all hot-path log lines: `tenant_id`, `schedule_id`, `job_id`, `run_id`, `component`, `partition_id`
- Correlation propagated via `context.Context` with logger extraction (`log.FromContext(ctx)` pattern)
- Hot-path operations (tick, dispatch, materialize) at DEBUG level; cold-path (lease changes, recovery, startup) at INFO; errors always logged
- Separate ops HTTP server on port :9090 (configurable)
- Serves `/metrics` (Prometheus scrape), `/healthz` (liveness), `/readyz` (readiness)
- No authentication on metrics endpoint -- access controlled via network policy/firewall
- Label allowlist defined as a Go code constant (changes require code change + deploy)
- Global allowlist -- one master list of all valid label names, any metric can use any subset
- Panic at startup if a metric registration uses a label not on the allowlist
- Registry wrapper also enforces `te_` prefix on metric names -- catches naming mistakes at init time

### Claude's Discretion
- Specific structured logging library choice (slog, zerolog, zap -- pick what fits)
- Exact health/readiness check implementation (what constitutes "ready")
- Internal metrics registry wrapper API design
- Default label allowlist contents beyond tenant_id

### Deferred Ideas (OUT OF SCOPE)
None -- discussion stayed within phase scope
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|-----------------|
| OBSV-01 | Prometheus `/metrics` endpoint exposes due lag, job latency, retry rates, misfire counts, lease churn | Custom registry with `promhttp.HandlerFor` on ops server; histogram for latency, counters for retry/misfire/lease events, gauge for due lag |
| OBSV-02 | All hot-path log lines include structured correlation fields (tenant_id, schedule_id, job_id, run_id) | `slog.With()` enrichment stored in `context.Context`; `LogFromContext(ctx)` helper extracts pre-enriched logger |
| OBSV-03 | Queue depth and WebSocket connection count exposed as Prometheus gauges | `prometheus.Gauge` registered with custom registry; queue depth set during materializer/dispatcher operations; WebSocket gauge registered but zero until Phase 8 |
| OBSV-04 | Label allowlist enforced at metric registration to prevent cardinality explosion | Custom `Registry` wrapper validates label names against allowlist constant at registration time; panics on violation |
</phase_requirements>

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `prometheus/client_golang` | v1.21.1+ (STATE.md specifies v1.21.1) | Prometheus metrics primitives and registry | Official Go client; industry standard for Prometheus instrumentation |
| `log/slog` (stdlib) | Go 1.25 built-in | Structured JSON logging with context | Already used throughout codebase; zero additional dependencies; JSON handler built in |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `prometheus/client_golang/prometheus/promhttp` | (same as above) | HTTP handler for `/metrics` endpoint | Expose metrics via `promhttp.HandlerFor(registry, opts)` |
| `prometheus/client_golang/prometheus/promauto` | (same as above) | Auto-registration of metrics | NOT recommended -- use explicit registration through custom wrapper |
| `net/http` (stdlib) | Go 1.25 built-in | Ops HTTP server on :9090 | Separate server for metrics/health/readiness |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| `log/slog` | `zerolog` or `zap` | zerolog/zap are faster but add dependency; slog is already used throughout the codebase -- switching would require rewriting all existing logging callsites. **Use slog.** |
| Custom registry wrapper | `promauto` package | promauto auto-registers with default registry and has no allowlist enforcement; custom wrapper is required to meet OBSV-04 |
| veqryn/slog-context | Custom LogFromContext | slog-context adds external dependency for something achievable in ~20 lines of stdlib code; keep it simple |

**Installation:**
```bash
go get github.com/prometheus/client_golang@v1.21.1
```

Note: `prometheus/client_golang` is already listed as a dependency in STATE.md. The `go get` command ensures it appears in go.mod.

## Architecture Patterns

### Recommended Project Structure
```
internal/
├── observability/           # NEW: Phase 6 observability package
│   ├── metrics.go           # Registry wrapper, metric definitions, allowlist
│   ├── metrics_test.go      # Allowlist enforcement tests, metric registration tests
│   ├── logging.go           # LogFromContext, WithCorrelation, context helpers
│   ├── logging_test.go      # Context enrichment tests
│   └── server.go            # Ops HTTP server (:9090) with /metrics, /healthz, /readyz
├── config/
│   └── config.go            # Add OpsConfig section for ops server port
```

### Pattern 1: Custom Metrics Registry with Allowlist Enforcement

**What:** A thin `Registry` struct wrapping `prometheus.Registry` that validates metric names (must start with `te_`) and label names (must be in the global allowlist) at registration time.

**When to use:** Every metric registration in the application.

**Example:**
```go
// internal/observability/metrics.go

package observability

import (
    "fmt"
    "strings"

    "github.com/prometheus/client_golang/prometheus"
)

// AllowedLabels is the global label allowlist.
// Adding a new label requires a code change + deploy.
var AllowedLabels = map[string]struct{}{
    "tenant_id":    {},
    "schedule_id":  {},
    "job_id":       {},
    "run_id":       {},
    "partition_id": {},
    "component":    {},
    "handler_ref":  {},
    "policy":       {},
    "state":        {},
    "action":       {},
}

const metricPrefix = "te_"

// Registry wraps prometheus.Registry with name and label validation.
type Registry struct {
    inner *prometheus.Registry
}

// NewRegistry creates a new validated metrics registry.
func NewRegistry() *Registry {
    return &Registry{inner: prometheus.NewRegistry()}
}

// MustRegister registers collectors, panicking if name/label validation fails.
func (r *Registry) MustRegister(cs ...prometheus.Collector) {
    for _, c := range cs {
        r.validateCollector(c)
    }
    r.inner.MustRegister(cs...)
}

// Gatherer returns the underlying Gatherer for promhttp.HandlerFor.
func (r *Registry) Gatherer() prometheus.Gatherer {
    return r.inner
}

func (r *Registry) validateCollector(c prometheus.Collector) {
    ch := make(chan *prometheus.Desc, 10)
    go func() {
        c.Describe(ch)
        close(ch)
    }()
    for desc := range ch {
        r.validateDesc(desc)
    }
}

func (r *Registry) validateDesc(desc *prometheus.Desc) {
    // desc.String() returns "Desc{fqName: "te_foo", ...}"
    // Parse the fqName to validate prefix.
    fqName := extractFQName(desc)
    if !strings.HasPrefix(fqName, metricPrefix) {
        panic(fmt.Sprintf("metric %q must start with %q", fqName, metricPrefix))
    }

    // Validate labels against allowlist.
    labels := extractVariableLabels(desc)
    for _, label := range labels {
        if _, ok := AllowedLabels[label]; !ok {
            panic(fmt.Sprintf("metric %q uses label %q not in allowlist", fqName, label))
        }
    }
}
```

### Pattern 2: Context-Based Logger Enrichment

**What:** Store a pre-enriched `*slog.Logger` in `context.Context`. Callers use `LogFromContext(ctx)` to retrieve it with all correlation fields already attached.

**When to use:** Every hot-path function that receives a `context.Context`.

**Example:**
```go
// internal/observability/logging.go

package observability

import (
    "context"
    "log/slog"
)

type ctxKey struct{}

// WithLogger stores a logger in the context.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
    return context.WithValue(ctx, ctxKey{}, logger)
}

// LogFromContext retrieves the logger from context, falling back to slog.Default().
func LogFromContext(ctx context.Context) *slog.Logger {
    if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok {
        return l
    }
    return slog.Default()
}

// WithCorrelation enriches the context's logger with correlation fields.
// Returns a new context with the enriched logger.
func WithCorrelation(ctx context.Context, attrs ...slog.Attr) context.Context {
    logger := LogFromContext(ctx)
    args := make([]any, len(attrs))
    for i, a := range attrs {
        args[i] = a
    }
    return WithLogger(ctx, logger.With(args...))
}
```

**Usage in hot-path (materializer):**
```go
// At the start of processSchedule:
ctx = observability.WithCorrelation(ctx,
    slog.String("tenant_id", def.TenantID.String()),
    slog.String("schedule_id", def.ID.String()),
    slog.String("component", "materializer"),
    slog.Int("partition_id", def.PartitionID),
)
logger := observability.LogFromContext(ctx)
logger.Debug("processing schedule", "occurrences", len(occurrences))
```

### Pattern 3: Separate Ops HTTP Server

**What:** A second `net/http.Server` on a configurable port (default `:9090`) serving `/metrics`, `/healthz`, and `/readyz`. Completely separate from the API server on `:8080`.

**When to use:** Started in `main.go` alongside the API server.

**Example:**
```go
// internal/observability/server.go

package observability

import (
    "encoding/json"
    "net/http"
    "sync/atomic"

    "github.com/prometheus/client_golang/prometheus/promhttp"
)

// OpsServer serves operational endpoints: /metrics, /healthz, /readyz.
type OpsServer struct {
    registry *Registry
    ready    *atomic.Bool
    srv      *http.Server
}

// NewOpsServer creates an ops server bound to the given address.
func NewOpsServer(addr string, registry *Registry, ready *atomic.Bool) *OpsServer {
    mux := http.NewServeMux()
    s := &OpsServer{
        registry: registry,
        ready:    ready,
        srv:      &http.Server{Addr: addr, Handler: mux},
    }

    mux.Handle("/metrics", promhttp.HandlerFor(
        registry.Gatherer(),
        promhttp.HandlerOpts{},
    ))
    mux.HandleFunc("/healthz", s.healthz)
    mux.HandleFunc("/readyz", s.readyz)

    return s
}

func (s *OpsServer) healthz(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(http.StatusOK)
    json.NewEncoder(w).Encode(map[string]string{"status": "alive"})
}

func (s *OpsServer) readyz(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    if s.ready != nil && s.ready.Load() {
        w.WriteHeader(http.StatusOK)
        json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
    } else {
        w.WriteHeader(http.StatusServiceUnavailable)
        json.NewEncoder(w).Encode(map[string]string{"status": "not_ready"})
    }
}
```

### Pattern 4: Metric Definitions as Package-Level Vars

**What:** Define all metrics as package-level variables in `metrics.go`, registered during `init` or via a `RegisterMetrics(reg)` function. This makes metrics discoverable and prevents scattered registration.

**When to use:** All metric definitions.

**Example:**
```go
// Metric definitions -- all registered centrally.
var (
    DueLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "te_due_lag_seconds",
        Help: "Seconds between scheduled time and actual processing time",
    }, []string{"tenant_id", "partition_id"})

    JobLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "te_job_latency_seconds",
        Help:    "Job execution latency in seconds",
        Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
    }, []string{"tenant_id", "handler_ref"})

    RetryTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_retry_total",
        Help: "Total number of job retries",
    }, []string{"tenant_id"})

    MisfireTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_misfire_total",
        Help: "Total number of misfire events",
    }, []string{"tenant_id", "policy", "action"})

    LeaseChurnTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
        Name: "te_lease_churn_total",
        Help: "Total lease acquisition/expiration/release events",
    }, []string{"action"}) // action: acquired, expired, released, stale

    QueueDepth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
        Name: "te_queue_depth",
        Help: "Number of jobs in queued state per tenant",
    }, []string{"tenant_id"})

    WebSocketConnections = prometheus.NewGauge(prometheus.GaugeOpts{
        Name: "te_websocket_connections",
        Help: "Number of active WebSocket connections (zero until Phase 8)",
    })
)

// RegisterMetrics registers all metrics with the custom registry.
func RegisterMetrics(reg *Registry) {
    reg.MustRegister(
        DueLag,
        JobLatency,
        RetryTotal,
        MisfireTotal,
        LeaseChurnTotal,
        QueueDepth,
        WebSocketConnections,
    )
}
```

### Anti-Patterns to Avoid
- **Using `prometheus.DefaultRegistry`:** Always use the custom `Registry` wrapper. Default registry includes Go runtime metrics and bypasses the allowlist.
- **Using `promauto` for auto-registration:** Bypasses the label allowlist enforcement. All metrics must go through the custom `Registry.MustRegister()`.
- **Passing correlation fields as function parameters:** Use `context.Context` with `WithCorrelation` instead. Avoids parameter explosion across hot-path call chains.
- **Logging at INFO in hot-path loops:** Tick, dispatch, and materialize operations execute every second. Use DEBUG for hot-path, INFO for cold-path (lease changes, recovery, startup).
- **Storing metrics references in each struct:** Define metrics as package-level vars in `observability/metrics.go` and import them. Components increment metrics by importing the observability package, not by receiving metrics as constructor parameters.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Prometheus metric exposition | Custom /metrics text formatter | `promhttp.HandlerFor(gatherer, opts)` | Text format spec is complex; promhttp handles content negotiation, gzip, error handling |
| Histogram bucket computation | Manual quantile tracking | `prometheus.HistogramVec` with custom `Buckets` | Thread-safe, efficient, handles observation counting and sum automatically |
| JSON structured logging | Custom JSON encoder for log output | `slog.NewJSONHandler(os.Stdout, opts)` | Already in use; handles escaping, nested objects, timestamp formatting |
| Context-based logger propagation | Custom middleware framework | stdlib `context.WithValue` + `slog.With()` | ~20 lines of helper code; no framework needed |
| Label cardinality prevention | Runtime label scanning/filtering | Registration-time validation (panic on bad labels) | Catch-early is cheaper; runtime filtering misses issues until production load |

**Key insight:** The prometheus/client_golang library handles the hard parts (thread-safe metric collection, text format serialization, histogram bucket math). The custom wrapper is thin -- it only validates names and labels, then delegates to the real registry. Don't over-abstract.

## Common Pitfalls

### Pitfall 1: Default Registry Leaking Go Runtime Metrics
**What goes wrong:** Using `prometheus.DefaultRegisterer` or `promauto` registers metrics on the global default registry, which includes `go_*` and `process_*` collectors. The `/metrics` output becomes noisy and the allowlist doesn't apply.
**Why it happens:** Convenience of `promauto.NewCounter(...)` vs. explicit registration.
**How to avoid:** Always use `prometheus.NewRegistry()` and `promhttp.HandlerFor(customRegistry, opts)`. Never use `promhttp.Handler()` (uses default registry).
**Warning signs:** `/metrics` output shows `go_goroutines`, `go_memstats_*`, `process_*` metrics.

### Pitfall 2: Cardinality Explosion from Unbounded Labels
**What goes wrong:** Adding `job_id` or `run_id` as metric labels creates a new time series per job. With 1000 QPS, this is 1000 new time series per second -- Prometheus OOMs.
**Why it happens:** Confusion between log correlation fields (where high cardinality is fine) and metric labels (where it kills Prometheus).
**How to avoid:** The allowlist prevents this, but be careful with the allowlist contents. `job_id` and `run_id` should be in the allowlist for LOG fields but should NOT be used as Prometheus metric labels. The allowlist gates what CAN be used, not what MUST be used. Per-metric label selection is separate.
**Warning signs:** `te_job_latency_seconds` has labels `{tenant_id, job_id}` -- this is wrong. Use `{tenant_id, handler_ref}`.

### Pitfall 3: Forgetting to Enrich Context Before Logging
**What goes wrong:** Callers log without calling `WithCorrelation` first, so log lines lack tenant_id/schedule_id. Correlation is only as good as the earliest enrichment point.
**Why it happens:** New code paths skip context enrichment.
**How to avoid:** Establish clear "enrichment boundaries" -- the materializer enriches at processSchedule entry, the dispatcher enriches at Dispatch entry, recovery enriches at ScanPartitions entry. Document these in code comments.
**Warning signs:** Grep for `logger.Info` / `logger.Debug` in hot-path code that doesn't call `LogFromContext(ctx)`.

### Pitfall 4: Ops Server Blocking Application Startup
**What goes wrong:** If the ops server on :9090 fails to bind (port conflict), it crashes the whole application.
**Why it happens:** Using `ListenAndServe()` synchronously or `log.Fatal` in the goroutine.
**How to avoid:** Start the ops server in a goroutine, log errors, and let the main application continue. The ops server is auxiliary -- a startup failure should warn, not crash.
**Warning signs:** Application doesn't start because port 9090 is occupied.

### Pitfall 5: Log Level Configuration Not Wired
**What goes wrong:** All logs emit at DEBUG level in production because the `log.level` config isn't connected to the slog handler's level option.
**Why it happens:** The existing code creates `slog.NewJSONHandler(os.Stdout, nil)` in main.go -- `nil` opts means default INFO level but isn't configurable.
**How to avoid:** Use `slog.HandlerOptions{Level: parsedLevel}` and wire it to `cfg.Log.Level`. The codebase already has `LogConfig.Level` in config.go but it isn't used when creating the logger.
**Warning signs:** Hot-path DEBUG logs flooding production stdout.

### Pitfall 6: Not Updating Existing /health and /ready Endpoints
**What goes wrong:** Two servers serving health checks (old on :8080, new on :9090). Kubernetes probes may point to wrong port.
**Why it happens:** Forgetting to remove the old endpoints from the API router when adding the ops server.
**How to avoid:** Remove `/health` and `/ready` from `api/server.go` router and add `/healthz` and `/readyz` on the ops server. Update any documentation or config referencing the old endpoints.
**Warning signs:** Both `:8080/health` and `:9090/healthz` respond to requests.

## Code Examples

### Extracting Metric Name and Labels from prometheus.Desc

The `prometheus.Desc` type doesn't expose its fields directly. Use the `String()` method to parse the fqName and labels:

```go
// Source: prometheus/client_golang Desc.String() format
// Desc{fqName: "te_foo_total", help: "help text", constLabels: {}, variableLabels: [{tenant_id} {partition_id}]}

import (
    "regexp"
    "strings"
)

var (
    fqNameRe = regexp.MustCompile(`fqName: "([^"]+)"`)
    varLabelRe = regexp.MustCompile(`variableLabels: \[([^\]]*)\]`)
    labelNameRe = regexp.MustCompile(`\{(\w+)`)
)

func extractFQName(desc *prometheus.Desc) string {
    m := fqNameRe.FindStringSubmatch(desc.String())
    if len(m) < 2 {
        return ""
    }
    return m[1]
}

func extractVariableLabels(desc *prometheus.Desc) []string {
    s := desc.String()
    m := varLabelRe.FindStringSubmatch(s)
    if len(m) < 2 || m[1] == "" {
        return nil
    }
    matches := labelNameRe.FindAllStringSubmatch(m[1], -1)
    labels := make([]string, 0, len(matches))
    for _, match := range matches {
        if len(match) >= 2 {
            labels = append(labels, match[1])
        }
    }
    return labels
}
```

**Note:** This regex approach is pragmatic but fragile if the Desc.String() format changes. An alternative is to register and immediately unregister from a throwaway registry, catching registration errors. However, the regex approach has been stable across prometheus/client_golang versions. The planner should include a test that verifies the parsing against known metric descriptors.

### Wiring the Ops Server in main.go

```go
// In main.go, after config load:

// Create observability registry.
metricsRegistry := observability.NewRegistry()
observability.RegisterMetrics(metricsRegistry)

// Create and start ops server.
opsReady := &atomic.Bool{} // shared with existing ready flag
opsServer := observability.NewOpsServer(cfg.Ops.Addr, metricsRegistry, opsReady)
go func() {
    if err := opsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
        logger.Error("ops server error", "error", err)
    }
}()

// ... later, after all components initialized:
opsReady.Store(true)

// ... in shutdown sequence (before pools.Close):
opsServer.Shutdown(shutdownCtx)
```

### Enriching Context in Materializer

```go
// In Materializer.processSchedule():
func (m *Materializer) processSchedule(ctx context.Context, def *domain.ScheduleDefinition, ...) error {
    ctx = observability.WithCorrelation(ctx,
        slog.String("tenant_id", def.TenantID.String()),
        slog.String("schedule_id", def.ID.String()),
        slog.String("component", "materializer"),
        slog.Int("partition_id", def.PartitionID),
    )
    logger := observability.LogFromContext(ctx)

    occurrences := ComputeOccurrences(def, state, now, m.cfg.MaxCatchupWindow)
    logger.Debug("computed occurrences", "count", len(occurrences))
    // ...
}
```

### Enriching Context in Dispatcher

```go
// In Dispatcher.executeJob():
func (d *Dispatcher) executeJob(ctx context.Context, job *domain.Job, ...) {
    ctx = observability.WithCorrelation(ctx,
        slog.String("tenant_id", job.TenantID.String()),
        slog.String("schedule_id", job.ScheduleID.String()),
        slog.String("job_id", job.ID.String()),
        slog.String("component", "dispatcher"),
        slog.Int("partition_id", job.PartitionID),
    )
    // run_id added after run creation:
    ctx = observability.WithCorrelation(ctx,
        slog.String("run_id", runID.String()),
    )
    logger := observability.LogFromContext(ctx)
    logger.Debug("executing job", "handler_ref", handlerRef)
    // ...
}
```

### Recording Metrics in Hot-Path

```go
// In Materializer after job creation:
observability.MisfireTotal.WithLabelValues(
    def.TenantID.String(),
    decision.Policy,
    string(decision.Action),
).Inc()

// Due lag: time between scheduled_time and now
lag := time.Since(occ.ScheduledTime).Seconds()
observability.DueLag.WithLabelValues(
    def.TenantID.String(),
    fmt.Sprintf("%d", def.PartitionID),
).Set(lag)

// In Dispatcher after job completion:
duration := time.Since(startTime).Seconds()
observability.JobLatency.WithLabelValues(
    job.TenantID.String(),
    handlerRef,
).Observe(duration)
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `log` stdlib (unstructured) | `log/slog` (structured) | Go 1.21 (Aug 2023) | JSON output, key-value pairs, levels, context-aware |
| `prometheus.DefaultRegistry` | `prometheus.NewRegistry()` custom | Always recommended | Avoids runtime metric pollution, enables testing isolation |
| `promauto` auto-register | Explicit `MustRegister()` | Best practice | Required for custom wrapper enforcement |
| Separate logging lib (zap/zerolog) | stdlib `log/slog` | Go 1.21+ | Zero-dependency structured logging; performance gap narrowed |

**Deprecated/outdated:**
- `golang.org/x/exp/slog`: Moved to stdlib `log/slog` in Go 1.21. Do not import the experimental version.
- `promhttp.Handler()`: Uses default registry. Use `promhttp.HandlerFor()` with custom registry instead.

## Open Questions

1. **Desc.String() parsing stability**
   - What we know: The regex approach for extracting fqName and variable labels from `prometheus.Desc.String()` works on current versions.
   - What's unclear: Whether the format is guaranteed stable across versions.
   - Recommendation: Include a test that registers known metrics and validates the parsing. If the format changes, the test fails immediately. Alternatively, consider using an intermediate `prometheus.Registry` to attempt registration and catch errors (though this is more complex). The regex approach is the pragmatic choice for v1.1.

2. **Queue depth metric source**
   - What we know: OBSV-03 requires a queue depth gauge. The current codebase doesn't track queue depth in memory.
   - What's unclear: Whether to query the DB for queue depth or track it in-memory via atomic counters.
   - Recommendation: Use an in-memory atomic counter incremented/decremented by the materializer (on job creation) and dispatcher (on job completion/failure). A periodic DB query would add load and lag. The counter won't survive restarts but will converge quickly as the materializer creates new jobs. Register the gauge in Phase 6; the materializer and dispatcher instrument it in the same phase since they're the only writers.

3. **Existing /health and /ready endpoint migration**
   - What we know: The API server on :8080 currently serves `/health` and `/ready`. The ops server on :9090 will serve `/healthz` and `/readyz`.
   - What's unclear: Whether to remove the old endpoints immediately or keep both during transition.
   - Recommendation: Keep the old endpoints on :8080 as-is for backward compatibility during v1.1 development. Add the canonical `/healthz` and `/readyz` on :9090. Document that :9090 is the canonical ops port. Removing the old endpoints can be a follow-up task.

4. **Config section naming for ops server**
   - What we know: The existing config has `[server]` for the API server with `addr = ":8080"`.
   - What's unclear: Best name for the ops server config section.
   - Recommendation: Add `[ops]` section with `addr = ":9090"`. Add `OpsConfig` struct to config.go. Follow existing pattern of env override: `TICK_OPS_ADDR`.

## Sources

### Primary (HIGH confidence)
- [prometheus/client_golang pkg.go.dev](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus) - Registry, Collector, Desc API reference
- [promhttp pkg.go.dev](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promhttp) - HandlerFor, HandlerOpts API reference
- [log/slog pkg.go.dev](https://pkg.go.dev/log/slog) - Logger, Handler, HandlerOptions API reference
- [Go official slog blog post](https://go.dev/blog/slog) - Context-based logging patterns
- [prometheus/client_golang releases](https://github.com/prometheus/client_golang/releases) - Version v1.21.1+ confirmed available

### Secondary (MEDIUM confidence)
- [Contextual Logging in Go with Slog - Better Stack](https://betterstack.com/community/guides/logging/golang-contextual-logging/) - Middleware patterns for context logger
- [Instrumenting a Go application for Prometheus](https://prometheus.io/docs/guides/go-application/) - Official Prometheus Go instrumentation guide
- [Metric and label naming - Prometheus](https://prometheus.io/docs/practices/naming/) - Naming conventions for metrics and labels

### Tertiary (LOW confidence)
- None -- all findings verified against primary or secondary sources.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH - stdlib slog already in use, prometheus/client_golang is the canonical Go client
- Architecture: HIGH - patterns derived from existing codebase structure (DI via constructors, context propagation, separate servers)
- Pitfalls: HIGH - cardinality explosion and default registry issues are well-documented in Prometheus community

**Research date:** 2026-02-25
**Valid until:** 2026-03-27 (stable libraries, unlikely to change)
