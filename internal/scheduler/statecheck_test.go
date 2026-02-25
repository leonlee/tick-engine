package scheduler

import (
	"context"
	"errors"
	"testing"
)

// mockScheduleStateChecker implements ScheduleStateChecker for testing.
type mockScheduleStateChecker struct {
	isScheduleActiveFn func(ctx context.Context, scheduleID string) (bool, error)
}

func (m *mockScheduleStateChecker) IsScheduleActive(ctx context.Context, scheduleID string) (bool, error) {
	if m.isScheduleActiveFn != nil {
		return m.isScheduleActiveFn(ctx, scheduleID)
	}
	return true, nil
}

// mockJobSkipper implements JobSkipper for testing.
type mockJobSkipper struct {
	skipJobFn func(ctx context.Context, jobID, scheduleID string) error
}

func (m *mockJobSkipper) SkipJob(ctx context.Context, jobID, scheduleID string) error {
	if m.skipJobFn != nil {
		return m.skipJobFn(ctx, jobID, scheduleID)
	}
	return nil
}

// TestStateCheck_InterfacesSatisfied verifies that the mock implementations
// satisfy the ScheduleStateChecker and JobSkipper interfaces at compile time.
func TestStateCheck_InterfacesSatisfied(t *testing.T) {
	var _ ScheduleStateChecker = &mockScheduleStateChecker{}
	var _ JobSkipper = &mockJobSkipper{}
}

// TestStateCheck_IsScheduleActive_Active verifies active returns true.
func TestStateCheck_IsScheduleActive_Active(t *testing.T) {
	checker := &mockScheduleStateChecker{
		isScheduleActiveFn: func(_ context.Context, _ string) (bool, error) {
			return true, nil
		},
	}
	active, err := checker.IsScheduleActive(context.Background(), "sched-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !active {
		t.Error("expected active to be true")
	}
}

// TestStateCheck_IsScheduleActive_Inactive verifies inactive returns false.
func TestStateCheck_IsScheduleActive_Inactive(t *testing.T) {
	checker := &mockScheduleStateChecker{
		isScheduleActiveFn: func(_ context.Context, _ string) (bool, error) {
			return false, nil
		},
	}
	active, err := checker.IsScheduleActive(context.Background(), "sched-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if active {
		t.Error("expected active to be false")
	}
}

// TestStateCheck_IsScheduleActive_Error verifies error propagation.
func TestStateCheck_IsScheduleActive_Error(t *testing.T) {
	expectedErr := errors.New("db connection failed")
	checker := &mockScheduleStateChecker{
		isScheduleActiveFn: func(_ context.Context, _ string) (bool, error) {
			return false, expectedErr
		},
	}
	_, err := checker.IsScheduleActive(context.Background(), "sched-1")
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, expectedErr) {
		t.Errorf("expected error %v, got %v", expectedErr, err)
	}
}

// TestStateCheck_SkipJob_Success verifies skip completes without error.
func TestStateCheck_SkipJob_Success(t *testing.T) {
	skipper := &mockJobSkipper{
		skipJobFn: func(_ context.Context, _, _ string) error {
			return nil
		},
	}
	err := skipper.SkipJob(context.Background(), "job-1", "sched-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestStateCheck_SkipJob_Error verifies error propagation.
func TestStateCheck_SkipJob_Error(t *testing.T) {
	expectedErr := errors.New("update failed")
	skipper := &mockJobSkipper{
		skipJobFn: func(_ context.Context, _, _ string) error {
			return expectedErr
		},
	}
	err := skipper.SkipJob(context.Background(), "job-1", "sched-1")
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, expectedErr) {
		t.Errorf("expected error %v, got %v", expectedErr, err)
	}
}
