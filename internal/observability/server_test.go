package observability

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func newTestOpsServer(ready *atomic.Bool) *httptest.Server {
	reg := NewRegistry()
	// Register a test counter so /metrics has something to output.
	testCounter := newTestCounter()
	reg.MustRegister(testCounter)

	ops := NewOpsServer(":0", reg, ready)
	return httptest.NewServer(ops.Handler())
}

func TestMetricsEndpoint(t *testing.T) {
	reg := NewRegistry()

	// Register a test counter so we can verify it appears in output.
	testCounter := newTestCounter()
	reg.MustRegister(testCounter)
	testCounter.Inc()

	ready := &atomic.Bool{}
	ops := NewOpsServer(":0", reg, ready)
	ts := httptest.NewServer(ops.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body failed: %v", err)
	}

	bodyStr := string(body)
	if !strings.Contains(bodyStr, "te_test_ops_total") {
		t.Errorf("expected /metrics to contain te_test_ops_total, got:\n%s", bodyStr)
	}
}

func TestHealthzEndpoint(t *testing.T) {
	ready := &atomic.Bool{}
	ts := newTestOpsServer(ready)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var result map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}
	if result["status"] != "alive" {
		t.Errorf("expected status=alive, got %q", result["status"])
	}
}

func TestReadyzWhenReady(t *testing.T) {
	ready := &atomic.Bool{}
	ready.Store(true)
	ts := newTestOpsServer(ready)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var result map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}
	if result["status"] != "ready" {
		t.Errorf("expected status=ready, got %q", result["status"])
	}
}

func TestReadyzWhenNotReady(t *testing.T) {
	ready := &atomic.Bool{} // default false
	ts := newTestOpsServer(ready)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}

	var result map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}
	if result["status"] != "not_ready" {
		t.Errorf("expected status=not_ready, got %q", result["status"])
	}
}

func TestMetricsExcludesGoRuntimeMetrics(t *testing.T) {
	ready := &atomic.Bool{}
	ts := newTestOpsServer(ready)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body failed: %v", err)
	}

	bodyStr := string(body)

	// Custom registry should NOT include Go runtime or process metrics.
	if strings.Contains(bodyStr, "go_goroutines") {
		t.Error("/metrics contains go_goroutines -- default registry leaked")
	}
	if strings.Contains(bodyStr, "process_") {
		t.Error("/metrics contains process_ metrics -- default registry leaked")
	}
}

// newTestCounter creates a simple test counter for ops server tests.
func newTestCounter() prometheus.Counter {
	return prometheus.NewCounter(prometheus.CounterOpts{
		Name: "te_test_ops_total",
		Help: "Test counter for ops server tests",
	})
}
