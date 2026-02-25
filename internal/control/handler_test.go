package control

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

func newTestRouter() (chi.Router, *CommandService, *mockHub) {
	hub := &mockHub{}
	svc := NewCommandService(hub, 5*time.Minute, nil)
	h := NewControlHandler(svc, nil)

	r := chi.NewRouter()
	RegisterControlRoutes(r, h)

	return r, svc, hub
}

func TestCreateCommandHTTP(t *testing.T) {
	r, _, hub := newTestRouter()

	body := CreateCommandRequest{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    1,
		TTLSeconds: 60,
	}
	bodyBytes, _ := json.Marshal(body)

	req := httptest.NewRequest(http.MethodPost, "/v1/control/commands", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", w.Code, w.Body.String())
	}

	var resp CreateCommandResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if resp.CommandID == "" {
		t.Error("expected non-empty command_id in response")
	}
	if resp.Status != "accepted" {
		t.Errorf("expected status accepted, got %s", resp.Status)
	}

	// Verify hub received the command.
	if len(hub.dispatchedCommands) != 1 {
		t.Fatalf("expected 1 dispatched command, got %d", len(hub.dispatchedCommands))
	}
}

func TestCreateCommandValidationHTTP(t *testing.T) {
	r, _, _ := newTestRouter()

	body := CreateCommandRequest{
		Action:     "", // Missing required field.
		TargetType: "schedule",
	}
	bodyBytes, _ := json.Marshal(body)

	req := httptest.NewRequest(http.MethodPost, "/v1/control/commands", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", w.Code, w.Body.String())
	}
}

func TestGetCommandStatusHTTP(t *testing.T) {
	r, svc, _ := newTestRouter()

	// First, create a command through the service directly.
	cmd := createTestCommand(t, svc)

	req := httptest.NewRequest(http.MethodGet, "/v1/control/commands/"+cmd.CommandID, nil)
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var status CommandStatus
	if err := json.NewDecoder(w.Body).Decode(&status); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if status.CommandID != cmd.CommandID {
		t.Errorf("expected command_id %s, got %s", cmd.CommandID, status.CommandID)
	}
	if status.Action != "pause" {
		t.Errorf("expected action pause, got %s", status.Action)
	}
	if status.Status != "delivered" {
		t.Errorf("expected status delivered, got %s", status.Status)
	}
}

func TestGetCommandStatusNotFoundHTTP(t *testing.T) {
	r, _, _ := newTestRouter()

	req := httptest.NewRequest(http.MethodGet, "/v1/control/commands/nonexistent-id", nil)
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d: %s", w.Code, w.Body.String())
	}
}

func TestCreateCommandInvalidBodyHTTP(t *testing.T) {
	r, _, _ := newTestRouter()

	req := httptest.NewRequest(http.MethodPost, "/v1/control/commands", bytes.NewReader([]byte("not json")))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", w.Code, w.Body.String())
	}
}

func TestCreateDrainCommandHTTP(t *testing.T) {
	r, _, hub := newTestRouter()

	body := CreateCommandRequest{
		Action:     "drain",
		TargetType: "executor",
		TargetID:   "exec-42",
		Version:    1,
	}
	bodyBytes, _ := json.Marshal(body)

	req := httptest.NewRequest(http.MethodPost, "/v1/control/commands", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", w.Code, w.Body.String())
	}

	// Verify DrainExecutor was called.
	if len(hub.drainedExecutors) != 1 {
		t.Fatalf("expected 1 drained executor, got %d", len(hub.drainedExecutors))
	}
	if hub.drainedExecutors[0] != "exec-42" {
		t.Errorf("expected drained executor exec-42, got %s", hub.drainedExecutors[0])
	}
}

// createTestCommand creates a pause command through the service for use in
// handler tests that need an existing command.
func createTestCommand(t *testing.T, svc *CommandService) *CommandStatus {
	t.Helper()

	cmd := &wsconn.ControlCommand{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    1,
	}

	if err := svc.Accept(t.Context(), cmd); err != nil {
		t.Fatalf("failed to create test command: %v", err)
	}

	status, err := svc.GetStatus(cmd.CommandID)
	if err != nil {
		t.Fatalf("failed to get test command status: %v", err)
	}
	return status
}
