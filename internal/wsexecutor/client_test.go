package wsexecutor

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// mockHintHandler records received hints and returns a configurable result.
type mockHintHandler struct {
	mu       sync.Mutex
	received []*wsconn.HintMessage
	result   HintResult
	delay    time.Duration
	called   chan struct{} // closed on first call if non-nil
}

func (m *mockHintHandler) HandleHint(_ context.Context, hint *wsconn.HintMessage) HintResult {
	m.mu.Lock()
	m.received = append(m.received, hint)
	ch := m.called
	m.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	return m.result
}

func (m *mockHintHandler) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.received)
}

// mockCmdHandler records command calls.
type mockCmdHandler struct {
	mu    sync.Mutex
	calls []*wsconn.ControlCommand
}

func (m *mockCmdHandler) HandleCommand(_ context.Context, cmd *wsconn.ControlCommand) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, cmd)
	return nil
}

func (m *mockCmdHandler) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

// upgrader for test servers.
var testUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// readWSMessage reads and decodes a WSMessage from a connection with a timeout.
func readWSMessage(t *testing.T, conn *websocket.Conn, timeout time.Duration) *wsconn.WSMessage {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(timeout))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read message: %v", err)
	}
	msg, err := wsconn.DecodeMessage(data)
	if err != nil {
		t.Fatalf("decode message: %v", err)
	}
	return msg
}

// sendWSMessage encodes and sends a WSMessage to a connection.
func sendWSMessage(t *testing.T, conn *websocket.Conn, msgType string, payload interface{}) {
	t.Helper()
	data, err := wsconn.EncodeMessage(msgType, payload)
	if err != nil {
		t.Fatalf("encode message: %v", err)
	}
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write message: %v", err)
	}
}

// newTestClient creates an ExecutorClient configured for testing with short timeouts.
func newTestClient(serverURL string, handler HintHandler, cmdHandler CommandHandler) *ExecutorClient {
	cfg := ClientConfig{
		ServerURL:      serverURL,
		ExecutorID:     "test-executor-1",
		Tags:           []string{"gpu", "us-east"},
		MaxConcurrent:  2,
		AuthToken:      "test-token",
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     100 * time.Millisecond,
		PingInterval:   5 * time.Second,
		PongTimeout:    10 * time.Second,
		MaxMessageSize: 65536,
	}
	return NewExecutorClient(cfg, handler, cmdHandler, slog.Default())
}

func TestClientConnectAndRegister(t *testing.T) {
	registered := make(chan wsconn.RegisterMessage, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer ws.Close()

		// Read Register message.
		msg := readWSMessage(t, ws, 5*time.Second)
		if msg.Type != wsconn.MsgTypeRegister {
			t.Errorf("expected register, got %q", msg.Type)
			return
		}
		var reg wsconn.RegisterMessage
		json.Unmarshal(msg.Payload, &reg)
		registered <- reg

		// Send RegisterAck.
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{
			SessionID: "session-001",
		})

		// Keep connection alive until test ends.
		ws.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}
	client := newTestClient(wsURL, handler, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	select {
	case reg := <-registered:
		if reg.ExecutorID != "test-executor-1" {
			t.Errorf("ExecutorID = %q, want %q", reg.ExecutorID, "test-executor-1")
		}
		if len(reg.Tags) != 2 || reg.Tags[0] != "gpu" || reg.Tags[1] != "us-east" {
			t.Errorf("Tags = %v, want [gpu us-east]", reg.Tags)
		}
		if reg.MaxConcurrent != 2 {
			t.Errorf("MaxConcurrent = %d, want %d", reg.MaxConcurrent, 2)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for registration")
	}
}

func TestClientReceiveHintAndReportResult(t *testing.T) {
	resultCh := make(chan wsconn.ResultMessage, 1)
	hintAckCh := make(chan wsconn.HintAckMessage, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		// Read Register.
		readWSMessage(t, ws, 5*time.Second)
		// Send RegisterAck.
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		// Send a hint.
		sendWSMessage(t, ws, wsconn.MsgTypeHint, wsconn.HintMessage{
			HintID:        "hint-001",
			JobID:         "job-001",
			ScheduleID:    "sched-001",
			ScheduledTime: time.Now().Format(time.RFC3339),
		})

		// Read HintAck.
		msg := readWSMessage(t, ws, 5*time.Second)
		if msg.Type == wsconn.MsgTypeHintAck {
			var ack wsconn.HintAckMessage
			json.Unmarshal(msg.Payload, &ack)
			hintAckCh <- ack
		}

		// Read Result.
		for {
			msg = readWSMessage(t, ws, 5*time.Second)
			if msg.Type == wsconn.MsgTypeResult {
				var result wsconn.ResultMessage
				json.Unmarshal(msg.Payload, &result)
				resultCh <- result
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{
		result: HintResult{Status: "succeeded", DurationMs: 42},
	}
	client := newTestClient(wsURL, handler, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	// Verify HintAck.
	select {
	case ack := <-hintAckCh:
		if ack.HintID != "hint-001" {
			t.Errorf("HintAck HintID = %q, want %q", ack.HintID, "hint-001")
		}
		if ack.Status != "accepted" {
			t.Errorf("HintAck Status = %q, want %q", ack.Status, "accepted")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hint ack")
	}

	// Verify Result.
	select {
	case result := <-resultCh:
		if result.JobID != "job-001" {
			t.Errorf("Result JobID = %q, want %q", result.JobID, "job-001")
		}
		if result.Status != "succeeded" {
			t.Errorf("Result Status = %q, want %q", result.Status, "succeeded")
		}
		if result.DurationMs != 42 {
			t.Errorf("Result DurationMs = %d, want %d", result.DurationMs, 42)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for result")
	}
}

func TestClientHintRejectedAtCapacity(t *testing.T) {
	acksCh := make(chan wsconn.HintAckMessage, 4)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		// Register handshake.
		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		// Send 2 hints rapidly (MaxConcurrent=1).
		for i := 0; i < 2; i++ {
			sendWSMessage(t, ws, wsconn.MsgTypeHint, wsconn.HintMessage{
				HintID:        "hint-" + string(rune('A'+i)),
				JobID:         "job-" + string(rune('A'+i)),
				ScheduleID:    "sched-001",
				ScheduledTime: time.Now().Format(time.RFC3339),
			})
		}

		// Read all acks.
		for i := 0; i < 2; i++ {
			msg := readWSMessage(t, ws, 5*time.Second)
			if msg.Type == wsconn.MsgTypeHintAck {
				var ack wsconn.HintAckMessage
				json.Unmarshal(msg.Payload, &ack)
				acksCh <- ack
			}
		}

		// Keep alive for result messages.
		ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{
		result: HintResult{Status: "succeeded"},
		delay:  2 * time.Second, // Hold the semaphore long enough.
	}

	cfg := ClientConfig{
		ServerURL:      wsURL,
		ExecutorID:     "test-executor-1",
		Tags:           []string{},
		MaxConcurrent:  1, // Only 1 concurrent job.
		AuthToken:      "test-token",
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     100 * time.Millisecond,
		PingInterval:   5 * time.Second,
		PongTimeout:    10 * time.Second,
	}
	client := NewExecutorClient(cfg, handler, nil, slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	// Collect 2 acks.
	var acks []wsconn.HintAckMessage
	for i := 0; i < 2; i++ {
		select {
		case ack := <-acksCh:
			acks = append(acks, ack)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for acks")
		}
	}

	// One should be accepted, one rejected.
	accepted := 0
	rejected := 0
	for _, ack := range acks {
		switch ack.Status {
		case "accepted":
			accepted++
		case "rejected":
			rejected++
		}
	}
	if accepted != 1 {
		t.Errorf("accepted = %d, want 1", accepted)
	}
	if rejected != 1 {
		t.Errorf("rejected = %d, want 1", rejected)
	}
}

func TestClientReconnectOnDisconnect(t *testing.T) {
	var connCount atomic.Int32
	registered := make(chan struct{}, 2)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		n := connCount.Add(1)

		// Register handshake.
		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s-" + string(rune('0'+n))})

		registered <- struct{}{}

		if n == 1 {
			// First connection: close immediately to trigger reconnect.
			time.Sleep(50 * time.Millisecond)
			ws.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "test disconnect"))
			return
		}

		// Second connection: keep alive.
		ws.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}
	client := newTestClient(wsURL, handler, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	go client.Run(ctx)

	// Wait for 2 registrations (original + reconnect).
	for i := 0; i < 2; i++ {
		select {
		case <-registered:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for registration %d", i+1)
		}
	}

	if count := connCount.Load(); count < 2 {
		t.Errorf("connection count = %d, want >= 2", count)
	}
}

func TestClientBackoffTiming(t *testing.T) {
	var connAttempts atomic.Int32
	rejectCount := 3 // Reject first 3 attempts.

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := connAttempts.Add(1)
		if int(n) <= rejectCount {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		ws.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}

	cfg := ClientConfig{
		ServerURL:      wsURL,
		ExecutorID:     "test-executor-1",
		MaxConcurrent:  1,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
		PingInterval:   5 * time.Second,
		PongTimeout:    10 * time.Second,
	}
	client := NewExecutorClient(cfg, handler, nil, slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	go client.Run(ctx)

	// Wait until the client has connected successfully.
	for {
		if connAttempts.Load() > int32(rejectCount) {
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("timed out waiting for successful connection")
		}
		time.Sleep(5 * time.Millisecond)
	}

	elapsed := time.Since(start)

	// With 3 rejections and backoffs of ~10ms, ~20ms, ~40ms (plus jitter),
	// total should be at least ~30ms but less than 2s.
	if elapsed < 30*time.Millisecond {
		t.Errorf("backoff too fast: %v", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Errorf("backoff too slow: %v", elapsed)
	}

	attempts := connAttempts.Load()
	if attempts < 4 {
		t.Errorf("attempts = %d, want >= 4 (3 rejections + 1 success)", attempts)
	}
}

func TestClientCommandDedup(t *testing.T) {
	cmdAcks := make(chan wsconn.CommandAckMessage, 4)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		// Send the same command twice.
		cmd := wsconn.ControlCommand{
			CommandID:  "cmd-001",
			Version:    1,
			TTLSeconds: 300,
			Action:     "drain",
			TargetType: "executor",
			TargetID:   "test-executor-1",
			IssuedAt:   time.Now(),
		}
		sendWSMessage(t, ws, wsconn.MsgTypeCommand, cmd)
		time.Sleep(50 * time.Millisecond) // Small delay between sends.
		sendWSMessage(t, ws, wsconn.MsgTypeCommand, cmd)

		// Read 2 acks.
		for i := 0; i < 2; i++ {
			msg := readWSMessage(t, ws, 5*time.Second)
			if msg.Type == wsconn.MsgTypeCommandAck {
				var ack wsconn.CommandAckMessage
				json.Unmarshal(msg.Payload, &ack)
				cmdAcks <- ack
			}
		}

		ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}
	cmdHandler := &mockCmdHandler{}
	client := newTestClient(wsURL, handler, cmdHandler)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	// Both acks should be "accepted".
	for i := 0; i < 2; i++ {
		select {
		case ack := <-cmdAcks:
			if ack.CommandID != "cmd-001" {
				t.Errorf("CommandID = %q, want %q", ack.CommandID, "cmd-001")
			}
			if ack.Status != "accepted" {
				t.Errorf("Status = %q, want %q", ack.Status, "accepted")
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for command ack %d", i+1)
		}
	}

	// Handler should have been called only once due to dedup.
	time.Sleep(100 * time.Millisecond) // Allow processing to complete.
	if count := cmdHandler.count(); count != 1 {
		t.Errorf("handler called %d times, want 1", count)
	}
}

func TestClientCommandTTLExpiry(t *testing.T) {
	cmdAcks := make(chan wsconn.CommandAckMessage, 2)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		// Send an expired command (IssuedAt in the past, TTL already elapsed).
		cmd := wsconn.ControlCommand{
			CommandID:  "cmd-expired",
			Version:    1,
			TTLSeconds: 1,
			Action:     "drain",
			TargetType: "system",
			TargetID:   "",
			IssuedAt:   time.Now().Add(-10 * time.Second), // 10s ago, TTL 1s.
		}
		sendWSMessage(t, ws, wsconn.MsgTypeCommand, cmd)

		msg := readWSMessage(t, ws, 5*time.Second)
		if msg.Type == wsconn.MsgTypeCommandAck {
			var ack wsconn.CommandAckMessage
			json.Unmarshal(msg.Payload, &ack)
			cmdAcks <- ack
		}

		ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}
	cmdHandler := &mockCmdHandler{}
	client := newTestClient(wsURL, handler, cmdHandler)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	select {
	case ack := <-cmdAcks:
		if ack.CommandID != "cmd-expired" {
			t.Errorf("CommandID = %q, want %q", ack.CommandID, "cmd-expired")
		}
		if ack.Status != "expired" {
			t.Errorf("Status = %q, want %q", ack.Status, "expired")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for command ack")
	}

	// Handler should NOT have been called for an expired command.
	time.Sleep(100 * time.Millisecond)
	if count := cmdHandler.count(); count != 0 {
		t.Errorf("handler called %d times for expired command, want 0", count)
	}
}

func TestClientContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		ws.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{result: HintResult{Status: "succeeded"}}
	client := newTestClient(wsURL, handler, nil)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- client.Run(ctx)
	}()

	// Give client time to connect.
	time.Sleep(200 * time.Millisecond)

	// Cancel context.
	cancel()

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Errorf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run() did not return promptly after context cancellation")
	}
}

func TestSendHintAck_IncludesCapacity(t *testing.T) {
	hintAckCh := make(chan wsconn.HintAckMessage, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := testUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()

		// Register handshake.
		readWSMessage(t, ws, 5*time.Second)
		sendWSMessage(t, ws, wsconn.MsgTypeRegisterAck, wsconn.RegisterAckMessage{SessionID: "s1"})

		// Send a hint.
		sendWSMessage(t, ws, wsconn.MsgTypeHint, wsconn.HintMessage{
			HintID:        "hint-cap-001",
			JobID:         "job-cap-001",
			ScheduleID:    "sched-cap-001",
			ScheduledTime: time.Now().Format(time.RFC3339),
		})

		// Read HintAck.
		msg := readWSMessage(t, ws, 5*time.Second)
		if msg.Type == wsconn.MsgTypeHintAck {
			var ack wsconn.HintAckMessage
			json.Unmarshal(msg.Payload, &ack)
			hintAckCh <- ack
		}

		// Keep alive for result messages.
		ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	handler := &mockHintHandler{
		result: HintResult{Status: "succeeded"},
		delay:  50 * time.Millisecond, // Short delay to keep sem occupied during ack
	}

	cfg := ClientConfig{
		ServerURL:      wsURL,
		ExecutorID:     "test-executor-cap",
		Tags:           []string{},
		MaxConcurrent:  10,
		AuthToken:      "test-token",
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     100 * time.Millisecond,
		PingInterval:   5 * time.Second,
		PongTimeout:    10 * time.Second,
	}
	client := NewExecutorClient(cfg, handler, nil, slog.Default())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go client.Run(ctx)

	// Verify HintAck has capacity fields.
	select {
	case ack := <-hintAckCh:
		if ack.HintID != "hint-cap-001" {
			t.Errorf("HintAck HintID = %q, want %q", ack.HintID, "hint-cap-001")
		}
		if ack.Status != "accepted" {
			t.Errorf("HintAck Status = %q, want %q", ack.Status, "accepted")
		}
		if ack.MaxSlots != 10 {
			t.Errorf("HintAck MaxSlots = %d, want %d", ack.MaxSlots, 10)
		}
		// InFlight should be >= 1 (the hint being processed holds a sem slot).
		if ack.InFlight < 1 {
			t.Errorf("HintAck InFlight = %d, want >= 1", ack.InFlight)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hint ack with capacity")
	}
}
