package control

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// mockHub implements CommandHub for testing.
type mockHub struct {
	dispatchedCommands []*wsconn.ControlCommand
	drainedExecutors   []string
	connectedIDs       []string
}

func (m *mockHub) DispatchCommand(cmd *wsconn.ControlCommand) {
	m.dispatchedCommands = append(m.dispatchedCommands, cmd)
}

func (m *mockHub) DrainExecutor(executorID string) {
	m.drainedExecutors = append(m.drainedExecutors, executorID)
}

func (m *mockHub) ConnectedExecutors() []string {
	return m.connectedIDs
}

func newTestService() (*CommandService, *mockHub) {
	hub := &mockHub{}
	svc := NewCommandService(hub, 5*time.Minute, nil)
	return svc, hub
}

func TestAcceptPauseCommand(t *testing.T) {
	svc, hub := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    1,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	if len(hub.dispatchedCommands) != 1 {
		t.Fatalf("expected 1 dispatched command, got %d", len(hub.dispatchedCommands))
	}
	if hub.dispatchedCommands[0].Action != "pause" {
		t.Errorf("expected action pause, got %s", hub.dispatchedCommands[0].Action)
	}

	// Verify status is delivered.
	status, err := svc.GetStatus(cmd.CommandID)
	if err != nil {
		t.Fatalf("GetStatus returned error: %v", err)
	}
	if status.Status != "delivered" {
		t.Errorf("expected status delivered, got %s", status.Status)
	}
}

func TestAcceptResumeCommand(t *testing.T) {
	svc, hub := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "resume",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    1,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	if len(hub.dispatchedCommands) != 1 {
		t.Fatalf("expected 1 dispatched command, got %d", len(hub.dispatchedCommands))
	}
	if hub.dispatchedCommands[0].Action != "resume" {
		t.Errorf("expected action resume, got %s", hub.dispatchedCommands[0].Action)
	}
}

func TestAcceptDrainCommand(t *testing.T) {
	svc, hub := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "drain",
		TargetType: "executor",
		TargetID:   "exec-1",
		Version:    1,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	// DrainExecutor should be called with the target executor ID.
	if len(hub.drainedExecutors) != 1 {
		t.Fatalf("expected 1 drained executor, got %d", len(hub.drainedExecutors))
	}
	if hub.drainedExecutors[0] != "exec-1" {
		t.Errorf("expected drained executor exec-1, got %s", hub.drainedExecutors[0])
	}

	// Command should also be dispatched to executor for client-side awareness.
	if len(hub.dispatchedCommands) != 1 {
		t.Fatalf("expected 1 dispatched command, got %d", len(hub.dispatchedCommands))
	}
}

func TestAcceptDrainAllCommand(t *testing.T) {
	svc, hub := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "drain",
		TargetType: "system",
		TargetID:   "", // Fleet-wide drain.
		Version:    1,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	if len(hub.drainedExecutors) != 1 {
		t.Fatalf("expected 1 DrainExecutor call, got %d", len(hub.drainedExecutors))
	}
	if hub.drainedExecutors[0] != "" {
		t.Errorf("expected empty executor ID for fleet drain, got %q", hub.drainedExecutors[0])
	}
}

func TestAcceptValidation(t *testing.T) {
	svc, _ := newTestService()

	tests := []struct {
		name string
		cmd  *wsconn.ControlCommand
	}{
		{
			name: "missing action",
			cmd:  &wsconn.ControlCommand{Action: "", TargetType: "schedule"},
		},
		{
			name: "invalid action",
			cmd:  &wsconn.ControlCommand{Action: "restart", TargetType: "schedule"},
		},
		{
			name: "invalid target type",
			cmd:  &wsconn.ControlCommand{Action: "pause", TargetType: "cluster"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := svc.Accept(context.Background(), tt.cmd)
			if err == nil {
				t.Fatal("expected validation error, got nil")
			}
		})
	}
}

func TestGetStatus(t *testing.T) {
	svc, _ := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    2,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	status, err := svc.GetStatus(cmd.CommandID)
	if err != nil {
		t.Fatalf("GetStatus returned error: %v", err)
	}

	if status.CommandID != cmd.CommandID {
		t.Errorf("expected command_id %s, got %s", cmd.CommandID, status.CommandID)
	}
	if status.Action != "pause" {
		t.Errorf("expected action pause, got %s", status.Action)
	}
	if status.TargetType != "schedule" {
		t.Errorf("expected target_type schedule, got %s", status.TargetType)
	}
	if status.TargetID != "sched-1" {
		t.Errorf("expected target_id sched-1, got %s", status.TargetID)
	}
}

func TestGetStatusNotFound(t *testing.T) {
	svc, _ := newTestService()

	_, err := svc.GetStatus("nonexistent-id")
	if err != ErrCommandNotFound {
		t.Errorf("expected ErrCommandNotFound, got %v", err)
	}
}

func TestAutoGenerateCommandID(t *testing.T) {
	svc, _ := newTestService()

	cmd := &wsconn.ControlCommand{
		CommandID:  "", // Should be auto-generated.
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	if cmd.CommandID == "" {
		t.Fatal("expected command_id to be auto-generated, got empty string")
	}

	// Verify ULID format (26 chars).
	if len(cmd.CommandID) != 26 {
		t.Errorf("expected ULID (26 chars), got %q (%d chars)", cmd.CommandID, len(cmd.CommandID))
	}
}

func TestDefaultTTL(t *testing.T) {
	svc, _ := newTestService()

	cmd := &wsconn.ControlCommand{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		TTLSeconds: 0, // Should get default TTL.
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	// Default TTL is 5 minutes = 300 seconds.
	if cmd.TTLSeconds != 300 {
		t.Errorf("expected TTLSeconds 300 (default), got %d", cmd.TTLSeconds)
	}
}

func TestCommandIdempotency(t *testing.T) {
	svc, _ := newTestService()

	cmd := &wsconn.ControlCommand{
		CommandID:  "cmd-123",
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-1",
		Version:    3,
		TTLSeconds: 60,
	}

	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	// Verify command_id and version are preserved for idempotent delivery.
	if cmd.CommandID != "cmd-123" {
		t.Errorf("expected command_id cmd-123, got %s", cmd.CommandID)
	}
	if cmd.Version != 3 {
		t.Errorf("expected version 3, got %d", cmd.Version)
	}
	if cmd.TTLSeconds != 60 {
		t.Errorf("expected TTLSeconds 60, got %d", cmd.TTLSeconds)
	}
	if cmd.IssuedAt.IsZero() {
		t.Error("expected IssuedAt to be set")
	}

	// Verify all CTRL-03 fields are present on the status.
	status, err := svc.GetStatus(cmd.CommandID)
	if err != nil {
		t.Fatalf("GetStatus returned error: %v", err)
	}
	if status.CommandID == "" {
		t.Error("CommandStatus missing command_id")
	}
	if status.Status == "" {
		t.Error("CommandStatus missing status")
	}
}

func TestControlCommandsIssuedMetric(t *testing.T) {
	svc, _ := newTestService()

	before := testutil.ToFloat64(observability.ControlCommandsIssued.WithLabelValues("pause"))

	cmd := &wsconn.ControlCommand{
		Action:     "pause",
		TargetType: "schedule",
		TargetID:   "sched-metric-1",
		Version:    1,
	}
	if err := svc.Accept(context.Background(), cmd); err != nil {
		t.Fatalf("Accept returned error: %v", err)
	}

	after := testutil.ToFloat64(observability.ControlCommandsIssued.WithLabelValues("pause"))
	if delta := after - before; delta != 1 {
		t.Errorf("ControlCommandsIssued('pause') delta = %v, want 1", delta)
	}
}

func TestListRecent(t *testing.T) {
	svc, _ := newTestService()

	// Accept 3 commands.
	for _, action := range []string{"pause", "resume", "drain"} {
		cmd := &wsconn.ControlCommand{
			Action:     action,
			TargetType: "system",
		}
		if err := svc.Accept(context.Background(), cmd); err != nil {
			t.Fatalf("Accept returned error: %v", err)
		}
	}

	// List all.
	all := svc.ListRecent(0)
	if len(all) != 3 {
		t.Errorf("expected 3 commands, got %d", len(all))
	}

	// List limited.
	limited := svc.ListRecent(2)
	if len(limited) != 2 {
		t.Errorf("expected 2 commands, got %d", len(limited))
	}
}
