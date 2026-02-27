// Package observability provides Prometheus metrics infrastructure with
// label allowlist enforcement and an ops HTTP server for /metrics, /healthz,
// and /readyz endpoints.
//
// All metric names must start with "te_" and all variable labels must be
// in the global AllowedLabels map. Violations panic at registration time
// so CI catches issues before production.
package observability

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// AllowedLabels is the global label allowlist.
// Adding a new label requires a code change + deploy.
// NOTE: job_id and run_id are in the allowlist for log correlation but
// should NOT be used as high-cardinality Prometheus labels on hot-path
// metrics (per RESEARCH.md Pitfall 2). The allowlist gates what CAN be
// used, not what MUST be used.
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
	"executor_id":  {},
	"entity_type":  {},
}

const metricPrefix = "te_"

// Regex patterns for parsing prometheus.Desc.String() output.
// In client_golang v1.21.1 the format is:
//   Desc{fqName: "te_foo", ..., variableLabels: {tenant_id,partition_id}}
var (
	fqNameRe   = regexp.MustCompile(`fqName: "([^"]+)"`)
	varLabelRe = regexp.MustCompile(`variableLabels: \{([^}]*)\}`)
)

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
	fqName := extractFQName(desc)
	if !strings.HasPrefix(fqName, metricPrefix) {
		panic(fmt.Sprintf("metric %q must start with %q", fqName, metricPrefix))
	}

	labels := extractVariableLabels(desc)
	for _, label := range labels {
		if _, ok := AllowedLabels[label]; !ok {
			panic(fmt.Sprintf("metric %q uses label %q not in allowlist", fqName, label))
		}
	}
}

// extractFQName parses the fully-qualified metric name from a Desc's String()
// representation.
func extractFQName(desc *prometheus.Desc) string {
	m := fqNameRe.FindStringSubmatch(desc.String())
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

// extractVariableLabels parses the variable label names from a Desc's String()
// representation. In client_golang v1.21.1 the format is:
//
//	variableLabels: {tenant_id,partition_id}
func extractVariableLabels(desc *prometheus.Desc) []string {
	s := desc.String()
	m := varLabelRe.FindStringSubmatch(s)
	if len(m) < 2 || m[1] == "" {
		return nil
	}
	parts := strings.Split(m[1], ",")
	labels := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			labels = append(labels, p)
		}
	}
	return labels
}

// Metric definitions -- all registered centrally via RegisterMetrics.
var (
	// DueLag tracks seconds between scheduled time and actual processing time.
	DueLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_due_lag_seconds",
		Help: "Seconds between scheduled time and actual processing time",
	}, []string{"tenant_id", "partition_id"})

	// JobLatency tracks job execution latency in seconds with scheduler-tuned buckets.
	JobLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "te_job_latency_seconds",
		Help:    "Job execution latency in seconds",
		Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
	}, []string{"tenant_id", "handler_ref"})

	// RetryTotal counts total number of job retries.
	RetryTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_retry_total",
		Help: "Total number of job retries",
	}, []string{"tenant_id"})

	// MisfireTotal counts total number of misfire events.
	MisfireTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_misfire_total",
		Help: "Total number of misfire events",
	}, []string{"tenant_id", "policy", "action"})

	// LeaseChurnTotal counts lease acquisition/expiration/release events.
	LeaseChurnTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_lease_churn_total",
		Help: "Total lease acquisition/expiration/release events",
	}, []string{"action"})

	// QueueDepth tracks number of jobs in queued state per tenant.
	QueueDepth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_queue_depth",
		Help: "Number of jobs in queued state per tenant",
	}, []string{"tenant_id"})

	// WebSocketConnections tracks number of active WebSocket connections.
	WebSocketConnections = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "te_websocket_connections",
		Help: "Number of active WebSocket connections (zero until Phase 8)",
	})

	// TickDrift tracks how far behind wall-clock the wheel tick is (seconds).
	TickDrift = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_tick_drift_seconds",
		Help: "Seconds the wheel tick is behind wall-clock time",
	}, []string{"partition_id"})

	// WheelSize tracks number of entries in the per-partition memory wheel.
	WheelSize = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_wheel_size",
		Help: "Number of entries in the per-partition memory wheel",
	}, []string{"partition_id"})

	// PromotionLatency tracks time taken to promote DB jobs into memory wheel.
	PromotionLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "te_promotion_latency_seconds",
		Help:    "Time taken to promote DB jobs into memory wheel",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
	}, []string{"partition_id"})

	// DispatchRecheckSkipped counts jobs skipped at dispatch time because
	// the schedule was no longer active (paused/cancelled after promotion).
	DispatchRecheckSkipped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_dispatch_recheck_skipped_total",
		Help: "Jobs skipped at dispatch time because schedule was no longer active",
	}, []string{"tenant_id"})

	// Phase 8 metrics: WebSocket dispatch and control plane.

	// HintsDispatched counts total hints dispatched to executors.
	HintsDispatched = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_hints_dispatched_total",
		Help: "Total hints dispatched to executors",
	}, []string{"tenant_id"})

	// HintsAcked counts total hint acks received from executors.
	// Label "state" has values: "accepted", "rejected".
	HintsAcked = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_hints_acked_total",
		Help: "Total hint acks received from executors",
	}, []string{"tenant_id", "state"})

	// ExecutorReconnections counts total executor reconnection events.
	ExecutorReconnections = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_executor_reconnections_total",
		Help: "Total executor reconnection events",
	})

	// ControlCommandsIssued counts total control commands issued by action.
	// Label "action" has values: "pause", "resume", "drain".
	ControlCommandsIssued = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_control_commands_total",
		Help: "Total control commands issued",
	}, []string{"action"})

	// GracePeriodExpirations counts total grace period expirations
	// (executor did not reconnect within the grace window).
	GracePeriodExpirations = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_grace_period_expirations_total",
		Help: "Total grace period expirations (executor did not reconnect)",
	})

	// Phase 9 metrics: DAG runtime resolution.

	// PendingDepsGauge tracks number of jobs in pending_deps state.
	PendingDepsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_pending_deps",
		Help: "Number of jobs in pending_deps state",
	}, []string{"tenant_id"})

	// DepResolutionLatency tracks time taken to resolve a downstream job's dependencies.
	DepResolutionLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "te_dep_resolution_latency_seconds",
		Help:    "Time taken to resolve downstream job dependencies",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5},
	})

	// DepTimeoutTotal counts total dependency timeout events.
	DepTimeoutTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_dep_timeout_total",
		Help: "Total dependency timeout events (pending_deps -> dep_failed by sweep)",
	})

	// DepResolvedTotal counts total successful dependency resolutions by action.
	DepResolvedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_dep_resolved_total",
		Help: "Total successful dependency resolutions",
	}, []string{"action"}) // action: "resolved", "dep_failed", "force_resolved"

	// Phase 10 metrics: Backpressure.

	// BackpressureActive tracks whether backpressure is currently active per tenant (0=normal, 1=active).
	BackpressureActive = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_backpressure_active",
		Help: "Whether backpressure is currently active per tenant (0=normal, 1=active)",
	}, []string{"tenant_id"})

	// BackpressureSuppressions counts total materialization suppression events.
	BackpressureSuppressions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_backpressure_suppressions_total",
		Help: "Total materialization suppression events due to backpressure",
	}, []string{"tenant_id"})

	// BackpressureDuration tracks how long backpressure stays active per activation.
	BackpressureDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "te_backpressure_duration_seconds",
		Help:    "Duration of backpressure activation periods",
		Buckets: []float64{10, 30, 60, 120, 300, 600, 1800, 3600},
	})

	// ExecutorAvailableSlots tracks available job slots per connected executor.
	ExecutorAvailableSlots = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_executor_available_slots",
		Help: "Available job slots per connected executor",
	}, []string{"executor_id"})

	// ExecutorMaxSlots tracks maximum job slots per connected executor.
	ExecutorMaxSlots = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "te_executor_max_slots",
		Help: "Maximum job slots per connected executor",
	}, []string{"executor_id"})

	// Phase 14 metrics: Fencing correctness.

	// FencingStaleWrites counts stale fencing token rejections in the materializer.
	FencingStaleWrites = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_materializer_fencing_stale_writes_total",
		Help: "Materializer writes rejected due to stale fencing token",
	}, []string{"partition_id"})

	// Phase 12 metrics: Data retention.

	// RetentionRowsDeleted counts rows deleted by the retention reaper, labeled by entity type.
	RetentionRowsDeleted = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_retention_rows_deleted_total",
		Help: "Total rows deleted by the retention reaper",
	}, []string{"entity_type"})

	// RetentionPurgeDuration tracks duration of each purge cycle in seconds.
	RetentionPurgeDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "te_retention_purge_duration_seconds",
		Help:    "Duration of retention purge cycles",
		Buckets: []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300},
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
		TickDrift,
		WheelSize,
		PromotionLatency,
		DispatchRecheckSkipped,
		HintsDispatched,
		HintsAcked,
		ExecutorReconnections,
		ControlCommandsIssued,
		GracePeriodExpirations,
		PendingDepsGauge,
		DepResolutionLatency,
		DepTimeoutTotal,
		DepResolvedTotal,
		BackpressureActive,
		BackpressureSuppressions,
		BackpressureDuration,
		ExecutorAvailableSlots,
		ExecutorMaxSlots,
		RetentionRowsDeleted,
		RetentionPurgeDuration,
		FencingStaleWrites,
	)
}
