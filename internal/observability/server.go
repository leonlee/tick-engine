package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// OpsServer serves operational endpoints: /metrics, /healthz, /readyz.
// It runs on a separate port from the API server (default :9090).
type OpsServer struct {
	registry *Registry
	ready    *atomic.Bool
	srv      *http.Server
}

// NewOpsServer creates an ops server bound to the given address.
// The ready flag is shared with the main application to control /readyz responses.
func NewOpsServer(addr string, registry *Registry, ready *atomic.Bool) *OpsServer {
	mux := http.NewServeMux()
	s := &OpsServer{
		registry: registry,
		ready:    ready,
		srv:      &http.Server{Addr: addr, Handler: mux},
	}

	// Use custom registry -- NOT default -- to exclude Go runtime metrics.
	mux.Handle("/metrics", promhttp.HandlerFor(
		registry.Gatherer(),
		promhttp.HandlerOpts{},
	))
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/readyz", s.readyz)

	return s
}

// Handler returns the HTTP handler for testing purposes.
func (s *OpsServer) Handler() http.Handler {
	return s.srv.Handler
}

// ListenAndServe starts the ops server.
func (s *OpsServer) ListenAndServe() error {
	return s.srv.ListenAndServe()
}

// Shutdown gracefully shuts down the ops server.
func (s *OpsServer) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

func (s *OpsServer) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "alive"})
}

func (s *OpsServer) readyz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.ready != nil && s.ready.Load() {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"status": "not_ready"})
	}
}
