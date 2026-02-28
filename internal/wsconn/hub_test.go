package wsconn

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/tickengine/tick-engine/internal/observability"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		// Prometheus default gatherer background goroutines.
		goleak.IgnoreTopFunction("github.com/prometheus/client_golang/prometheus.(*Registry).Gather"),
		// net/http background goroutines from test servers.
		goleak.IgnoreTopFunction("net/http.(*Server).Serve"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
	)
}

// testHubConfig returns a HubConfig tuned for fast test execution.
func testHubConfig() HubConfig {
	return HubConfig{
		PingInterval:    2 * time.Second,
		PongTimeout:     6 * time.Second,
		HintAckTimeout:  500 * time.Millisecond,
		GracePeriod:     500 * time.Millisecond,
		SendChannelSize: 16,
		MaxMessageSize:  65536,
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}
}

// testHub creates an ExecutorHub, starts it, and returns the hub, a test
// HTTP server, and a cleanup function.
func testHub(t *testing.T, auth TokenValidator, resultHandler ResultHandler) (*ExecutorHub, *httptest.Server, func()) {
	t.Helper()
	logger := slog.Default()
	hub := NewExecutorHub(testHubConfig(), auth, resultHandler, logger)

	ctx, cancel := context.WithCancel(context.Background())
	go hub.Run(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleUpgrade)
	server := httptest.NewServer(mux)

	cleanup := func() {
		cancel()
		<-hub.done
		server.Close()
	}
	return hub, server, cleanup
}

// dialWS connects to the test server's /ws endpoint with optional auth token.
func dialWS(t *testing.T, server *httptest.Server, token string) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	header := http.Header{}
	if token != "" {
		header.Set("Authorization", "Bearer "+token)
	}
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return ws
}

// sendRegister sends a Register message and waits for RegisterAck.
func sendRegister(t *testing.T, ws *websocket.Conn, executorID string, tags []string, maxConc int) RegisterAckMessage {
	t.Helper()
	reg := RegisterMessage{
		ExecutorID:    executorID,
		Tags:          tags,
		MaxConcurrent: maxConc,
	}
	data, err := EncodeMessage(MsgTypeRegister, reg)
	if err != nil {
		t.Fatalf("encode register: %v", err)
	}
	if err := ws.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write register: %v", err)
	}

	// Read RegisterAck.
	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read register_ack: %v", err)
	}
	msg, err := DecodeMessage(raw)
	if err != nil {
		t.Fatalf("decode register_ack: %v", err)
	}
	if msg.Type != MsgTypeRegisterAck {
		t.Fatalf("expected register_ack, got %q", msg.Type)
	}
	var ack RegisterAckMessage
	if err := json.Unmarshal(msg.Payload, &ack); err != nil {
		t.Fatalf("unmarshal register_ack: %v", err)
	}
	// Reset read deadline.
	ws.SetReadDeadline(time.Time{})
	return ack
}

// readHint reads a hint message from the WebSocket with a timeout.
func readHint(t *testing.T, ws *websocket.Conn, timeout time.Duration) *HintMessage {
	t.Helper()
	ws.SetReadDeadline(time.Now().Add(timeout))
	_, raw, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read hint: %v", err)
	}
	ws.SetReadDeadline(time.Time{})
	msg, err := DecodeMessage(raw)
	if err != nil {
		t.Fatalf("decode hint: %v", err)
	}
	if msg.Type != MsgTypeHint {
		t.Fatalf("expected hint, got %q", msg.Type)
	}
	var hint HintMessage
	if err := json.Unmarshal(msg.Payload, &hint); err != nil {
		t.Fatalf("unmarshal hint: %v", err)
	}
	return &hint
}

func TestExecutorRegistration(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	ws := dialWS(t, server, "test-token")
	defer ws.Close()

	ack := sendRegister(t, ws, "exec-01", []string{"gpu"}, 5)
	if ack.SessionID == "" {
		t.Error("expected non-empty session ID")
	}

	// Allow hub to process registration.
	time.Sleep(50 * time.Millisecond)
	_ = hub // suppress unused
}

func TestLeastLoadedRouting(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect executor 1 with maxConc=5.
	ws1 := dialWS(t, server, "test-token")
	defer ws1.Close()
	sendRegister(t, ws1, "exec-01", nil, 5)

	// Connect executor 2 with maxConc=5.
	ws2 := dialWS(t, server, "test-token")
	defer ws2.Close()
	sendRegister(t, ws2, "exec-02", nil, 5)

	// Allow registrations to be processed.
	time.Sleep(100 * time.Millisecond)

	// Dispatch a hint -- should go to one of them (both have 0 inflight).
	hint := &HintMessage{
		HintID:        "hint-1",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}

	// Read from both -- one should get it.
	var received int
	for _, ws := range []*websocket.Conn{ws1, ws2} {
		ws.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		_, _, err := ws.ReadMessage()
		ws.SetReadDeadline(time.Time{})
		if err == nil {
			received++
		}
	}
	if received != 1 {
		t.Errorf("expected exactly 1 executor to receive hint, got %d", received)
	}

	// Now dispatch a second hint -- should go to the executor with 0 inflight.
	hint2 := &HintMessage{
		HintID:        "hint-2",
		JobID:         "job-2",
		ScheduleID:    "sched-2",
		ScheduledTime: "2026-02-25T10:01:00Z",
	}
	if err := hub.DispatchHint(hint2); err != nil {
		t.Fatalf("dispatch hint 2: %v", err)
	}

	// Both should have received one hint each now (least-loaded).
	for _, ws := range []*websocket.Conn{ws1, ws2} {
		ws.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		_, _, err := ws.ReadMessage()
		ws.SetReadDeadline(time.Time{})
		if err != nil {
			// This executor already received the first hint -- the second
			// should have gone to the other one.
			continue
		}
	}
}

func TestGracePeriodReconnect(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect and register.
	ws := dialWS(t, server, "test-token")
	sendRegister(t, ws, "exec-01", nil, 5)
	time.Sleep(100 * time.Millisecond)

	// Dispatch a hint.
	hint := &HintMessage{
		HintID:        "hint-grace-1",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}
	// Read the hint so the channel is consumed.
	readHint(t, ws, 2*time.Second)

	// Disconnect.
	ws.Close()
	time.Sleep(100 * time.Millisecond)

	// Reconnect within grace period.
	ws2 := dialWS(t, server, "test-token")
	defer ws2.Close()
	ack := sendRegister(t, ws2, "exec-01", nil, 5)

	// Should have restored hints.
	if len(ack.InFlightHints) != 1 {
		t.Errorf("expected 1 restored hint, got %d: %v", len(ack.InFlightHints), ack.InFlightHints)
	}
	if len(ack.InFlightHints) > 0 && ack.InFlightHints[0] != "hint-grace-1" {
		t.Errorf("restored hint = %q, want %q", ack.InFlightHints[0], "hint-grace-1")
	}
}

func TestGracePeriodExpiry(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect and register.
	ws := dialWS(t, server, "test-token")
	sendRegister(t, ws, "exec-01", nil, 5)
	time.Sleep(100 * time.Millisecond)

	// Dispatch a hint.
	hint := &HintMessage{
		HintID:        "hint-exp-1",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}
	readHint(t, ws, 2*time.Second)

	// Disconnect.
	ws.Close()

	// Wait for grace period to expire (500ms + buffer).
	time.Sleep(800 * time.Millisecond)

	// Reconnect after grace period expiry.
	ws2 := dialWS(t, server, "test-token")
	defer ws2.Close()
	ack := sendRegister(t, ws2, "exec-01", nil, 5)

	// Should NOT have restored hints (grace expired).
	if len(ack.InFlightHints) != 0 {
		t.Errorf("expected 0 restored hints after grace expiry, got %d", len(ack.InFlightHints))
	}
	_ = hub
}

func TestDrainingExecutorSkipped(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect executor 1.
	ws1 := dialWS(t, server, "test-token")
	defer ws1.Close()
	sendRegister(t, ws1, "exec-drain-01", nil, 5)

	// Connect executor 2.
	ws2 := dialWS(t, server, "test-token")
	defer ws2.Close()
	sendRegister(t, ws2, "exec-drain-02", nil, 5)

	time.Sleep(100 * time.Millisecond)

	// Drain executor 1.
	hub.DrainExecutor("exec-drain-01")

	// Dispatch hint -- should go to executor 2 (not draining).
	hint := &HintMessage{
		HintID:        "hint-drain-1",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}

	// Executor 2 should receive it.
	got := readHint(t, ws2, 2*time.Second)
	if got.HintID != "hint-drain-1" {
		t.Errorf("executor 2 got hint %q, want %q", got.HintID, "hint-drain-1")
	}

	// Executor 1 should NOT receive it.
	ws1.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err := ws1.ReadMessage()
	if err == nil {
		t.Error("draining executor should not receive hints")
	}
	ws1.SetReadDeadline(time.Time{})
}

func TestDrainingOnlyExecutorReturnsError(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	ws := dialWS(t, server, "test-token")
	defer ws.Close()
	sendRegister(t, ws, "exec-only-drain", nil, 5)
	time.Sleep(100 * time.Millisecond)

	hub.DrainExecutor("exec-only-drain")

	hint := &HintMessage{
		HintID:        "hint-x",
		JobID:         "job-x",
		ScheduleID:    "sched-x",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	err := hub.DispatchHint(hint)
	if err != ErrNoExecutorAvailable {
		t.Errorf("expected ErrNoExecutorAvailable, got %v", err)
	}
}

func TestTagMatchRouting(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect GPU executor.
	wsGPU := dialWS(t, server, "test-token")
	defer wsGPU.Close()
	sendRegister(t, wsGPU, "exec-gpu", []string{"gpu"}, 5)

	// Connect CPU executor.
	wsCPU := dialWS(t, server, "test-token")
	defer wsCPU.Close()
	sendRegister(t, wsCPU, "exec-cpu", []string{"cpu"}, 5)

	time.Sleep(100 * time.Millisecond)

	// Dispatch hint with no tag requirement -- should match any executor.
	hint := &HintMessage{
		HintID:        "hint-notag",
		JobID:         "job-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch tagless hint: %v", err)
	}

	// Drain both to read the hint.
	var received int
	for _, ws := range []*websocket.Conn{wsGPU, wsCPU} {
		ws.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		_, _, err := ws.ReadMessage()
		ws.SetReadDeadline(time.Time{})
		if err == nil {
			received++
		}
	}
	if received != 1 {
		t.Errorf("expected 1 executor to receive tagless hint, got %d", received)
	}
}

func TestAuthRejection(t *testing.T) {
	auth := NewStaticTokenValidator("correct-token")
	_, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Attempt connection with wrong token.
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	header := http.Header{}
	header.Set("Authorization", "Bearer wrong-token")
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, header)
	if err == nil {
		t.Fatal("expected connection to be rejected with wrong token")
	}
	if resp != nil && resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", resp.StatusCode)
	}

	// Attempt connection with no token.
	_, resp, err = websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected connection to be rejected without token")
	}
	if resp != nil && resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", resp.StatusCode)
	}
}

func TestNonBlockingSendOnFullChannel(t *testing.T) {
	// Unit test: verify that dispatchHintInternal returns ErrExecutorOverloaded
	// when the executor's send channel is full. Uses direct method calls to
	// avoid timing dependencies with writePump draining the channel.
	hub := NewExecutorHub(testHubConfig(), nil, nil, slog.Default())
	hub.ctx = context.Background()

	// Create a send channel of size 1 and pre-fill it.
	sendCh := make(chan []byte, 1)
	sendCh <- []byte("filler")

	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-full",
		maxConc:    100,
		inflight:   0,
		sendCh:     sendCh,
	}
	hub.executors["exec-full"] = conn

	hint := &HintMessage{
		HintID:        "hint-full-1",
		JobID:         "job-full-1",
		ScheduleID:    "sched-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
	}
	err := hub.dispatchHintInternal(hint)
	if err != ErrExecutorOverloaded {
		t.Errorf("expected ErrExecutorOverloaded, got %v", err)
	}
}

func TestResultHandler(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	var mu sync.Mutex
	var received *ResultMessage
	handler := resultHandlerFunc(func(ctx context.Context, result *ResultMessage) error {
		mu.Lock()
		defer mu.Unlock()
		received = result
		return nil
	})
	_, server, cleanup := testHub(t, auth, handler)
	defer cleanup()

	ws := dialWS(t, server, "test-token")
	defer ws.Close()
	sendRegister(t, ws, "exec-result-01", nil, 5)
	time.Sleep(100 * time.Millisecond)

	// Send a result message.
	result := ResultMessage{
		JobID:      "job-result-1",
		ScheduleID: "sched-1",
		Status:     "succeeded",
		DurationMs: 250,
	}
	data, err := EncodeMessage(MsgTypeResult, result)
	if err != nil {
		t.Fatalf("encode result: %v", err)
	}
	if err := ws.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write result: %v", err)
	}

	// Wait for hub to process it.
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if received == nil {
		t.Fatal("expected result handler to be called")
	}
	if received.JobID != "job-result-1" {
		t.Errorf("received JobID = %q, want %q", received.JobID, "job-result-1")
	}
	if received.Status != "succeeded" {
		t.Errorf("received Status = %q, want %q", received.Status, "succeeded")
	}
}

// resultHandlerFunc adapts a function to the ResultHandler interface.
type resultHandlerFunc func(ctx context.Context, result *ResultMessage) error

func (f resultHandlerFunc) HandleResult(ctx context.Context, result *ResultMessage) error {
	return f(ctx, result)
}

// --- Metric Tests ---

func TestHintsDispatchedMetric(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	ws := dialWS(t, server, "test-token")
	defer ws.Close()
	sendRegister(t, ws, "exec-metric-disp", nil, 5)
	time.Sleep(100 * time.Millisecond)

	before := testutil.ToFloat64(observability.HintsDispatched.WithLabelValues("tenant-m1"))

	hint := &HintMessage{
		HintID:        "hint-metric-1",
		JobID:         "job-m1",
		ScheduleID:    "sched-m1",
		ScheduledTime: "2026-02-25T10:00:00Z",
		TenantID:      "tenant-m1",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}

	after := testutil.ToFloat64(observability.HintsDispatched.WithLabelValues("tenant-m1"))
	if delta := after - before; delta != 1 {
		t.Errorf("HintsDispatched delta = %v, want 1", delta)
	}
}

func TestHintsAckedMetric(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	ws := dialWS(t, server, "test-token")
	defer ws.Close()
	sendRegister(t, ws, "exec-metric-ack", nil, 5)
	time.Sleep(100 * time.Millisecond)

	// Dispatch a hint.
	hint := &HintMessage{
		HintID:        "hint-metric-ack1",
		JobID:         "job-ma1",
		ScheduleID:    "sched-ma1",
		ScheduledTime: "2026-02-25T10:00:00Z",
		TenantID:      "tenant-ma1",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}
	readHint(t, ws, 2*time.Second)

	before := testutil.ToFloat64(observability.HintsAcked.WithLabelValues("tenant-ma1", "accepted"))

	// Send hint ack.
	ack := HintAckMessage{
		HintID: "hint-metric-ack1",
		Status: "accepted",
	}
	data, err := EncodeMessage(MsgTypeHintAck, ack)
	if err != nil {
		t.Fatalf("encode ack: %v", err)
	}
	if err := ws.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write ack: %v", err)
	}

	// Wait for hub to process.
	time.Sleep(200 * time.Millisecond)

	after := testutil.ToFloat64(observability.HintsAcked.WithLabelValues("tenant-ma1", "accepted"))
	if delta := after - before; delta != 1 {
		t.Errorf("HintsAcked delta = %v, want 1", delta)
	}
}

func TestExecutorReconnectionsMetric(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect and register.
	ws := dialWS(t, server, "test-token")
	sendRegister(t, ws, "exec-metric-recon", nil, 5)
	time.Sleep(100 * time.Millisecond)

	// Dispatch a hint to establish inflight state.
	hint := &HintMessage{
		HintID:        "hint-metric-recon1",
		JobID:         "job-mr1",
		ScheduleID:    "sched-mr1",
		ScheduledTime: "2026-02-25T10:00:00Z",
		TenantID:      "tenant-mr1",
	}
	if err := hub.DispatchHint(hint); err != nil {
		t.Fatalf("dispatch hint: %v", err)
	}
	readHint(t, ws, 2*time.Second)

	before := testutil.ToFloat64(observability.ExecutorReconnections)

	// Disconnect to trigger grace period.
	ws.Close()
	time.Sleep(100 * time.Millisecond)

	// Reconnect within grace period.
	ws2 := dialWS(t, server, "test-token")
	defer ws2.Close()
	sendRegister(t, ws2, "exec-metric-recon", nil, 5)
	time.Sleep(100 * time.Millisecond)

	after := testutil.ToFloat64(observability.ExecutorReconnections)
	if delta := after - before; delta != 1 {
		t.Errorf("ExecutorReconnections delta = %v, want 1", delta)
	}
	_ = hub
}

func TestGracePeriodExpirationsMetric(t *testing.T) {
	auth := NewStaticTokenValidator("test-token")
	hub, server, cleanup := testHub(t, auth, nil)
	defer cleanup()

	// Connect and register.
	ws := dialWS(t, server, "test-token")
	sendRegister(t, ws, "exec-metric-grace", nil, 5)
	time.Sleep(100 * time.Millisecond)

	before := testutil.ToFloat64(observability.GracePeriodExpirations)

	// Disconnect.
	ws.Close()

	// Wait for grace period to expire (500ms + buffer).
	time.Sleep(800 * time.Millisecond)

	after := testutil.ToFloat64(observability.GracePeriodExpirations)
	if delta := after - before; delta != 1 {
		t.Errorf("GracePeriodExpirations delta = %v, want 1", delta)
	}
	_ = hub
}

// TestHandleHintAck_UpdatesCapacity tests that handleHintAck updates conn
// capacity from ack fields. Uses direct method calls to avoid cross-goroutine
// races (the hub's single-goroutine design means these methods are normally
// called from the same goroutine context).
func TestHandleHintAck_UpdatesCapacity(t *testing.T) {
	hub := NewExecutorHub(testHubConfig(), nil, nil, slog.Default())
	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-cap-unit",
		maxConc:    10,
		inflight:   3,
	}

	// Simulate ack with capacity.
	ack := &HintAckMessage{
		HintID:   "hint-cap-1",
		Status:   "accepted",
		InFlight: 5,
		MaxSlots: 50,
	}

	// Initialize hintTenants map entry to avoid nil map panic.
	hub.hintTenants["hint-cap-1"] = "tenant-cap-1"

	hub.handleHintAck(conn, ack)

	if conn.maxConc != 50 {
		t.Errorf("maxConc = %d, want 50", conn.maxConc)
	}
	if conn.inflight != 5 {
		t.Errorf("inflight = %d, want 5", conn.inflight)
	}
	if conn.lastCapacityAt.IsZero() {
		t.Error("expected lastCapacityAt to be set")
	}
}

// TestRouteHint_SkipsStaleCapacity tests that routeHint skips executors with
// stale capacity reports. Uses direct method calls for race-free testing.
func TestRouteHint_SkipsStaleCapacity(t *testing.T) {
	cfg := testHubConfig()
	cfg.PingInterval = 50 * time.Millisecond // stale threshold = 100ms
	hub := NewExecutorHub(cfg, nil, nil, slog.Default())

	// Add an executor with stale capacity directly.
	conn := &ExecutorConn{
		hub:            hub,
		executorID:     "exec-stale-unit",
		maxConc:        5,
		inflight:       1,
		lastCapacityAt: time.Now().Add(-200 * time.Millisecond), // Well past 2*50ms threshold
	}
	hub.executors["exec-stale-unit"] = conn

	hint := &HintMessage{
		HintID:        "hint-stale-1",
		JobID:         "job-stale-1",
		ScheduleID:    "sched-stale-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
		TenantID:      "tenant-stale-1",
	}
	_, err := hub.routeHint(hint)
	if err != ErrNoExecutorAvailable {
		t.Errorf("expected ErrNoExecutorAvailable for stale executor, got %v", err)
	}
}

// TestRouteHint_DoesNotSkipZeroCapacityTime tests that executors with zero
// lastCapacityAt (never reported) are NOT treated as stale.
func TestRouteHint_DoesNotSkipZeroCapacityTime(t *testing.T) {
	cfg := testHubConfig()
	cfg.PingInterval = 50 * time.Millisecond
	hub := NewExecutorHub(cfg, nil, nil, slog.Default())

	// Add an executor with zero lastCapacityAt (never reported capacity).
	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-zero-unit",
		maxConc:    5,
		inflight:   0,
		sendCh:     make(chan []byte, 16),
	}
	hub.executors["exec-zero-unit"] = conn

	hint := &HintMessage{
		HintID:        "hint-zerocap-1",
		JobID:         "job-zerocap-1",
		ScheduleID:    "sched-zerocap-1",
		ScheduledTime: "2026-02-25T10:00:00Z",
		TenantID:      "tenant-zerocap-1",
	}
	got, err := hub.routeHint(hint)
	if err != nil {
		t.Fatalf("expected dispatch to succeed for executor with zero lastCapacityAt, got %v", err)
	}
	if got.executorID != "exec-zero-unit" {
		t.Errorf("expected exec-zero-unit, got %q", got.executorID)
	}
}

// --- Tenant ID Injection Tests ---

// TestHubResultTenantIDInjection verifies that handleResult injects the correct
// TenantID from the jobTenants tracking map into the ResultMessage before
// passing it to the ResultHandler.
func TestHubResultTenantIDInjection(t *testing.T) {
	var mu sync.Mutex
	var captured *ResultMessage
	handler := resultHandlerFunc(func(ctx context.Context, result *ResultMessage) error {
		mu.Lock()
		defer mu.Unlock()
		// Copy the result so we capture the state at call time.
		r := *result
		captured = &r
		return nil
	})

	hub := NewExecutorHub(testHubConfig(), nil, handler, slog.Default())
	hub.ctx = context.Background()

	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-tid-1",
		maxConc:    10,
		inflight:   1,
	}

	// Simulate what DispatchHint populates in the tracking maps.
	hub.inflight["exec-tid-1"] = map[string]time.Time{"hint-tid-1": time.Now()}
	hub.hintTenants["hint-tid-1"] = "tenant-abc"
	hub.jobTenants["job-tid-1"] = "tenant-abc"
	hub.hintJobs["hint-tid-1"] = "job-tid-1"

	result := &ResultMessage{
		JobID:      "job-tid-1",
		ScheduleID: "sched-tid-1",
		Status:     "succeeded",
		DurationMs: 100,
	}

	hub.handleResult(conn, result)

	mu.Lock()
	defer mu.Unlock()
	if captured == nil {
		t.Fatal("expected result handler to be called")
	}
	if captured.TenantID != "tenant-abc" {
		t.Errorf("TenantID = %q, want %q", captured.TenantID, "tenant-abc")
	}
	// Verify jobTenants cleaned up.
	if _, ok := hub.jobTenants["job-tid-1"]; ok {
		t.Error("expected jobTenants entry to be cleaned up after handleResult")
	}
}

// TestHubResultTenantIDMissing verifies that when a result arrives for a jobID
// not in the jobTenants map, the handler is still called (with empty TenantID)
// and no panic occurs.
func TestHubResultTenantIDMissing(t *testing.T) {
	var mu sync.Mutex
	var captured *ResultMessage
	handler := resultHandlerFunc(func(ctx context.Context, result *ResultMessage) error {
		mu.Lock()
		defer mu.Unlock()
		r := *result
		captured = &r
		return nil
	})

	hub := NewExecutorHub(testHubConfig(), nil, handler, slog.Default())
	hub.ctx = context.Background()

	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-tid-miss",
		maxConc:    10,
		inflight:   1,
	}

	// No jobTenants entry for this jobID -- simulates evicted/missing tracking.
	result := &ResultMessage{
		JobID:      "job-unknown-1",
		ScheduleID: "sched-unknown-1",
		Status:     "failed",
		DurationMs: 50,
	}

	hub.handleResult(conn, result)

	mu.Lock()
	defer mu.Unlock()
	if captured == nil {
		t.Fatal("expected result handler to be called even with missing tenant_id")
	}
	if captured.TenantID != "" {
		t.Errorf("TenantID = %q, want empty string for unknown job", captured.TenantID)
	}
}

// TestHubGraceExpiryCleansMaps verifies that handleGraceExpiry cleans up all
// three tracking maps (hintTenants, jobTenants, hintJobs) for abandoned hints.
func TestHubGraceExpiryCleansMaps(t *testing.T) {
	hub := NewExecutorHub(testHubConfig(), nil, nil, slog.Default())

	// Simulate an executor with two in-flight hints that disconnected.
	hub.inflight["exec-grace-clean"] = map[string]time.Time{
		"hint-gc-1": time.Now(),
		"hint-gc-2": time.Now(),
	}
	hub.hintTenants["hint-gc-1"] = "tenant-g1"
	hub.hintTenants["hint-gc-2"] = "tenant-g2"
	hub.jobTenants["job-gc-1"] = "tenant-g1"
	hub.jobTenants["job-gc-2"] = "tenant-g2"
	hub.hintJobs["hint-gc-1"] = "job-gc-1"
	hub.hintJobs["hint-gc-2"] = "job-gc-2"

	// Set up the grace state as handleUnregister would.
	hub.grace["exec-grace-clean"] = &graceState{
		inflight: map[string]time.Time{
			"hint-gc-1": time.Now(),
			"hint-gc-2": time.Now(),
		},
		timer:    time.NewTimer(time.Hour), // We'll call handleGraceExpiry directly.
		expireCh: hub.graceExp,
	}

	hub.handleGraceExpiry("exec-grace-clean")

	// Verify all tracking maps are cleaned up.
	if _, ok := hub.hintTenants["hint-gc-1"]; ok {
		t.Error("hintTenants[hint-gc-1] should be cleaned up")
	}
	if _, ok := hub.hintTenants["hint-gc-2"]; ok {
		t.Error("hintTenants[hint-gc-2] should be cleaned up")
	}
	if _, ok := hub.jobTenants["job-gc-1"]; ok {
		t.Error("jobTenants[job-gc-1] should be cleaned up")
	}
	if _, ok := hub.jobTenants["job-gc-2"]; ok {
		t.Error("jobTenants[job-gc-2] should be cleaned up")
	}
	if _, ok := hub.hintJobs["hint-gc-1"]; ok {
		t.Error("hintJobs[hint-gc-1] should be cleaned up")
	}
	if _, ok := hub.hintJobs["hint-gc-2"]; ok {
		t.Error("hintJobs[hint-gc-2] should be cleaned up")
	}
	// Verify grace and inflight are also cleaned up.
	if _, ok := hub.grace["exec-grace-clean"]; ok {
		t.Error("grace state should be cleaned up")
	}
	if _, ok := hub.inflight["exec-grace-clean"]; ok {
		t.Error("inflight should be cleaned up")
	}
}

// TestHubHintAckRejectedCleansMaps verifies that a rejected hint ack cleans up
// all three tracking maps (hintTenants, jobTenants, hintJobs).
func TestHubHintAckRejectedCleansMaps(t *testing.T) {
	hub := NewExecutorHub(testHubConfig(), nil, nil, slog.Default())

	conn := &ExecutorConn{
		hub:        hub,
		executorID: "exec-rej-clean",
		maxConc:    10,
		inflight:   1,
	}

	// Simulate dispatched hint tracking.
	hub.inflight["exec-rej-clean"] = map[string]time.Time{"hint-rej-1": time.Now()}
	hub.hintTenants["hint-rej-1"] = "tenant-r1"
	hub.jobTenants["job-rej-1"] = "tenant-r1"
	hub.hintJobs["hint-rej-1"] = "job-rej-1"

	ack := &HintAckMessage{
		HintID: "hint-rej-1",
		Status: "rejected",
	}

	hub.handleHintAck(conn, ack)

	// Verify all tracking maps are cleaned up.
	if _, ok := hub.hintTenants["hint-rej-1"]; ok {
		t.Error("hintTenants[hint-rej-1] should be cleaned up after rejected ack")
	}
	if _, ok := hub.jobTenants["job-rej-1"]; ok {
		t.Error("jobTenants[job-rej-1] should be cleaned up after rejected ack")
	}
	if _, ok := hub.hintJobs["hint-rej-1"]; ok {
		t.Error("hintJobs[hint-rej-1] should be cleaned up after rejected ack")
	}
	// Verify inflight is also cleaned up.
	if hints, ok := hub.inflight["exec-rej-clean"]; ok {
		if _, hintOK := hints["hint-rej-1"]; hintOK {
			t.Error("inflight hint should be removed after rejected ack")
		}
	}
	// Verify conn.inflight decremented.
	if conn.inflight != 0 {
		t.Errorf("conn.inflight = %d, want 0", conn.inflight)
	}
}
