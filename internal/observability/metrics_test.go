package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestAllowlistRejectsUnknownLabel(t *testing.T) {
	reg := NewRegistry()
	badMetric := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_bad_counter_total",
		Help: "Test counter with disallowed label",
	}, []string{"bad_label"})

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for disallowed label, got none")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("expected string panic, got %T: %v", r, r)
		}
		if msg == "" {
			t.Fatal("panic message was empty")
		}
		t.Logf("got expected panic: %s", msg)
	}()

	reg.MustRegister(badMetric)
}

func TestPrefixRejectsBadName(t *testing.T) {
	reg := NewRegistry()
	badMetric := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bad_counter",
		Help: "Test counter without te_ prefix",
	})

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for bad metric name, got none")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("expected string panic, got %T: %v", r, r)
		}
		if msg == "" {
			t.Fatal("panic message was empty")
		}
		t.Logf("got expected panic: %s", msg)
	}()

	reg.MustRegister(badMetric)
}

func TestValidMetricRegisters(t *testing.T) {
	reg := NewRegistry()
	validMetric := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_test_total",
		Help: "Valid test counter",
	}, []string{"tenant_id"})

	// Should not panic.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic: %v", r)
		}
	}()

	reg.MustRegister(validMetric)
}

func TestRegisterMetricsSucceeds(t *testing.T) {
	// RegisterMetrics uses package-level metric vars. Since prometheus
	// collectors can only be registered once per registry, create a
	// fresh registry. The package-level vars are reusable collectors;
	// they just get registered to the new registry's inner Registry.
	reg := NewRegistry()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic: %v", r)
		}
	}()

	RegisterMetrics(reg)
}

func TestExtractFQName(t *testing.T) {
	c := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_extract_test_total",
		Help: "Test for extractFQName",
	})

	ch := make(chan *prometheus.Desc, 1)
	c.Describe(ch)
	desc := <-ch

	name := extractFQName(desc)
	if name != "te_extract_test_total" {
		t.Fatalf("expected te_extract_test_total, got %q", name)
	}
}

func TestExtractVariableLabels(t *testing.T) {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "te_label_test_total",
		Help: "Test for extractVariableLabels",
	}, []string{"tenant_id", "partition_id"})

	ch := make(chan *prometheus.Desc, 1)
	c.Describe(ch)
	desc := <-ch

	labels := extractVariableLabels(desc)
	if len(labels) != 2 {
		t.Fatalf("expected 2 labels, got %d: %v", len(labels), labels)
	}
	if labels[0] != "tenant_id" {
		t.Errorf("expected first label tenant_id, got %q", labels[0])
	}
	if labels[1] != "partition_id" {
		t.Errorf("expected second label partition_id, got %q", labels[1])
	}
}

func TestExtractVariableLabelsEmpty(t *testing.T) {
	c := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_no_labels_total",
		Help: "Test counter with no variable labels",
	})

	ch := make(chan *prometheus.Desc, 1)
	c.Describe(ch)
	desc := <-ch

	labels := extractVariableLabels(desc)
	if len(labels) != 0 {
		t.Fatalf("expected 0 labels, got %d: %v", len(labels), labels)
	}
}

func TestAllDefinedMetricsUseAllowedLabels(t *testing.T) {
	// Verify all metric definitions use only labels from the allowlist.
	metrics := []struct {
		name      string
		collector prometheus.Collector
	}{
		{"DueLag", DueLag},
		{"JobLatency", JobLatency},
		{"RetryTotal", RetryTotal},
		{"MisfireTotal", MisfireTotal},
		{"LeaseChurnTotal", LeaseChurnTotal},
		{"QueueDepth", QueueDepth},
		{"WebSocketConnections", WebSocketConnections},
		{"TickDrift", TickDrift},
		{"WheelSize", WheelSize},
		{"PromotionLatency", PromotionLatency},
		{"DispatchRecheckSkipped", DispatchRecheckSkipped},
		{"BackpressureActive", BackpressureActive},
		{"BackpressureSuppressions", BackpressureSuppressions},
		{"BackpressureDuration", BackpressureDuration},
		{"ExecutorAvailableSlots", ExecutorAvailableSlots},
		{"ExecutorMaxSlots", ExecutorMaxSlots},
		{"RetentionRowsDeleted", RetentionRowsDeleted},
		{"RetentionPurgeDuration", RetentionPurgeDuration},
	}

	for _, m := range metrics {
		t.Run(m.name, func(t *testing.T) {
			ch := make(chan *prometheus.Desc, 10)
			go func() {
				m.collector.Describe(ch)
				close(ch)
			}()

			for desc := range ch {
				fqName := extractFQName(desc)
				if fqName == "" {
					t.Fatal("could not extract fqName from desc")
				}

				// Verify te_ prefix.
				if fqName[:3] != "te_" {
					t.Errorf("metric %s: name %q does not start with te_", m.name, fqName)
				}

				// Verify all variable labels are in allowlist.
				labels := extractVariableLabels(desc)
				for _, label := range labels {
					if _, ok := AllowedLabels[label]; !ok {
						t.Errorf("metric %s: label %q not in AllowedLabels", m.name, label)
					}
				}
			}
		})
	}
}
