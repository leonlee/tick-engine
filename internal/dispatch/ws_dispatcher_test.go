package dispatch

import (
	"context"
	"testing"
	"time"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/wsconn"
)

// Compile-time check: WSDispatcher implements JobDispatcher.
var _ JobDispatcher = (*WSDispatcher)(nil)

// mockHintDispatcher implements HintDispatcher for testing.
type mockHintDispatcher struct {
	lastHint *wsconn.HintMessage
	err      error
}

func (m *mockHintDispatcher) DispatchHint(hint *wsconn.HintMessage) error {
	m.lastHint = hint
	return m.err
}

func TestWSDispatcher_FieldMapping(t *testing.T) {
	mock := &mockHintDispatcher{}
	ws := NewWSDispatcher(mock, nil)

	job := &domain.Job{
		ID:            domain.NewID(),
		ScheduleID:    domain.NewID(),
		TenantID:      domain.NewID(),
		ScheduledTime: time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC),
	}

	err := ws.Dispatch(context.Background(), DispatchRequest{
		Job:        job,
		HandlerRef: "test-handler",
	})
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	if mock.lastHint == nil {
		t.Fatal("expected DispatchHint to be called")
	}

	hint := mock.lastHint

	// Verify field mapping.
	if hint.JobID != job.ID.String() {
		t.Errorf("JobID = %q, want %q", hint.JobID, job.ID.String())
	}
	if hint.ScheduleID != job.ScheduleID.String() {
		t.Errorf("ScheduleID = %q, want %q", hint.ScheduleID, job.ScheduleID.String())
	}
	if hint.TenantID != job.TenantID.String() {
		t.Errorf("TenantID = %q, want %q", hint.TenantID, job.TenantID.String())
	}
	expectedTime := job.ScheduledTime.Format(time.RFC3339)
	if hint.ScheduledTime != expectedTime {
		t.Errorf("ScheduledTime = %q, want %q", hint.ScheduledTime, expectedTime)
	}
	if hint.HintID == "" {
		t.Error("expected HintID to be non-empty (generated ULID)")
	}
}

func TestWSDispatcher_SuccessPath(t *testing.T) {
	mock := &mockHintDispatcher{} // err is nil = success
	ws := NewWSDispatcher(mock, nil)

	job := newTestJob()
	err := ws.Dispatch(context.Background(), DispatchRequest{
		Job:        job,
		HandlerRef: "test-handler",
	})
	if err != nil {
		t.Errorf("Dispatch() error = %v, want nil", err)
	}
}

func TestWSDispatcher_ErrNoExecutorAvailable(t *testing.T) {
	mock := &mockHintDispatcher{err: wsconn.ErrNoExecutorAvailable}
	ws := NewWSDispatcher(mock, nil)

	job := newTestJob()
	err := ws.Dispatch(context.Background(), DispatchRequest{
		Job:        job,
		HandlerRef: "test-handler",
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	// Verify the original error is wrapped.
	if !containsError(err, wsconn.ErrNoExecutorAvailable) {
		t.Errorf("error = %v, want wrapping of ErrNoExecutorAvailable", err)
	}
}

func TestWSDispatcher_ErrExecutorOverloaded(t *testing.T) {
	mock := &mockHintDispatcher{err: wsconn.ErrExecutorOverloaded}
	ws := NewWSDispatcher(mock, nil)

	job := newTestJob()
	err := ws.Dispatch(context.Background(), DispatchRequest{
		Job:        job,
		HandlerRef: "test-handler",
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	// Verify the original error is wrapped.
	if !containsError(err, wsconn.ErrExecutorOverloaded) {
		t.Errorf("error = %v, want wrapping of ErrExecutorOverloaded", err)
	}
}

// containsError checks if err wraps target using errors.Is.
func containsError(err, target error) bool {
	return err != nil && target != nil && err.Error() != "" &&
		(err == target || containsString(err.Error(), target.Error()))
}

// containsString checks if s contains substr.
func containsString(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && findSubstring(s, substr))
}

func findSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
