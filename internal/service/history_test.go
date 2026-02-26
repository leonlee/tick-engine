package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// --- Mock implementations for HistoryService tests ---

// mockHistoryRepo implements repository.HistoryRepository for testing.
type mockHistoryRepo struct {
	listJobsFn   func(ctx context.Context, tenantID string, filters repository.JobHistoryFilters) (*repository.JobHistoryResult, error)
	getJobByIDFn func(ctx context.Context, tenantID, jobID, scheduleID string) (*domain.Job, error)
}

func (m *mockHistoryRepo) ListJobs(ctx context.Context, tenantID string, filters repository.JobHistoryFilters) (*repository.JobHistoryResult, error) {
	if m.listJobsFn != nil {
		return m.listJobsFn(ctx, tenantID, filters)
	}
	return &repository.JobHistoryResult{}, nil
}

func (m *mockHistoryRepo) GetJobByID(ctx context.Context, tenantID, jobID, scheduleID string) (*domain.Job, error) {
	if m.getJobByIDFn != nil {
		return m.getJobByIDFn(ctx, tenantID, jobID, scheduleID)
	}
	return nil, repository.ErrNotFound
}

// mockRunRepoForHistory implements repository.RunRepository for testing.
// Only ListByJobID is needed; other methods panic with "not implemented".
type mockRunRepoForHistory struct {
	listByJobIDFn func(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error)
}

func (m *mockRunRepoForHistory) ListByJobID(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error) {
	if m.listByJobIDFn != nil {
		return m.listByJobIDFn(ctx, jobID, scheduleID)
	}
	return nil, nil
}

func (m *mockRunRepoForHistory) InsertRun(ctx context.Context, tx pgx.Tx, run *domain.Run) error {
	panic("not implemented")
}

func (m *mockRunRepoForHistory) CompleteRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, resultCode *string) error {
	panic("not implemented")
}

func (m *mockRunRepoForHistory) FailRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, errMsg string, resultCode *string, retryAt *time.Time) error {
	panic("not implemented")
}

// --- Tests ---

func TestListJobHistory_Success(t *testing.T) {
	tenantID := domain.NewID()
	job := &domain.Job{
		ID:       domain.NewID(),
		TenantID: tenantID,
		State:    domain.JobStateSucceeded,
	}
	expectedResult := &repository.JobHistoryResult{
		Jobs:       []*domain.Job{job},
		NextCursor: "abc123",
		HasMore:    true,
	}

	historyRepo := &mockHistoryRepo{
		listJobsFn: func(_ context.Context, tid string, _ repository.JobHistoryFilters) (*repository.JobHistoryResult, error) {
			if tid != tenantID.String() {
				t.Errorf("ListJobs tenantID = %q, want %q", tid, tenantID.String())
			}
			return expectedResult, nil
		},
	}

	svc := NewHistoryService(historyRepo, &mockRunRepoForHistory{}, nil)
	result, err := svc.ListJobHistory(context.Background(), tenantID.String(), repository.JobHistoryFilters{Limit: 20})
	if err != nil {
		t.Fatalf("ListJobHistory() error = %v", err)
	}
	if len(result.Jobs) != 1 {
		t.Errorf("ListJobHistory() returned %d jobs, want 1", len(result.Jobs))
	}
	if !result.HasMore {
		t.Error("ListJobHistory() HasMore = false, want true")
	}
	if result.NextCursor != "abc123" {
		t.Errorf("ListJobHistory() NextCursor = %q, want %q", result.NextCursor, "abc123")
	}
}

func TestListJobHistory_Error(t *testing.T) {
	repoErr := errors.New("database connection failed")
	historyRepo := &mockHistoryRepo{
		listJobsFn: func(_ context.Context, _ string, _ repository.JobHistoryFilters) (*repository.JobHistoryResult, error) {
			return nil, repoErr
		},
	}

	svc := NewHistoryService(historyRepo, &mockRunRepoForHistory{}, nil)
	_, err := svc.ListJobHistory(context.Background(), "tenant-1", repository.JobHistoryFilters{})
	if err == nil {
		t.Fatal("ListJobHistory() expected error, got nil")
	}
	if !errors.Is(err, repoErr) {
		t.Errorf("ListJobHistory() error should wrap repoErr, got: %v", err)
	}
}

func TestGetJobDetail_Success(t *testing.T) {
	tenantID := domain.NewID()
	scheduleID := domain.NewID()
	jobID := domain.NewID()

	job := &domain.Job{
		ID:         jobID,
		TenantID:   tenantID,
		ScheduleID: scheduleID,
		State:      domain.JobStateFailed,
	}

	runs := []*domain.Run{
		{
			ID:      domain.NewID(),
			JobID:   jobID,
			Attempt: 1,
			State:   domain.State("completed"),
		},
		{
			ID:      domain.NewID(),
			JobID:   jobID,
			Attempt: 2,
			State:   domain.State("aborted"),
		},
	}

	historyRepo := &mockHistoryRepo{
		getJobByIDFn: func(_ context.Context, tid, jid, sid string) (*domain.Job, error) {
			if tid != tenantID.String() || jid != jobID.String() || sid != scheduleID.String() {
				t.Errorf("GetJobByID called with wrong args: tenant=%s job=%s schedule=%s", tid, jid, sid)
			}
			return job, nil
		},
	}

	runRepo := &mockRunRepoForHistory{
		listByJobIDFn: func(_ context.Context, jid, sid string) ([]*domain.Run, error) {
			if jid != jobID.String() || sid != scheduleID.String() {
				t.Errorf("ListByJobID called with wrong args: job=%s schedule=%s", jid, sid)
			}
			return runs, nil
		},
	}

	svc := NewHistoryService(historyRepo, runRepo, nil)
	detail, err := svc.GetJobDetail(context.Background(), tenantID.String(), jobID.String(), scheduleID.String())
	if err != nil {
		t.Fatalf("GetJobDetail() error = %v", err)
	}
	if detail.Job == nil {
		t.Fatal("GetJobDetail() returned nil job")
	}
	if detail.Job.ID != jobID {
		t.Errorf("GetJobDetail() job.ID = %v, want %v", detail.Job.ID, jobID)
	}
	if len(detail.Runs) != 2 {
		t.Errorf("GetJobDetail() returned %d runs, want 2", len(detail.Runs))
	}
}

func TestGetJobDetail_JobNotFound(t *testing.T) {
	historyRepo := &mockHistoryRepo{
		getJobByIDFn: func(_ context.Context, _, _, _ string) (*domain.Job, error) {
			return nil, repository.ErrNotFound
		},
	}

	svc := NewHistoryService(historyRepo, &mockRunRepoForHistory{}, nil)
	_, err := svc.GetJobDetail(context.Background(), "tenant-1", "job-1", "schedule-1")
	if err == nil {
		t.Fatal("GetJobDetail() expected error, got nil")
	}

	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("GetJobDetail() expected NotFoundError, got %T: %v", err, err)
	}
	if notFoundErr.Entity != "job" {
		t.Errorf("NotFoundError.Entity = %q, want %q", notFoundErr.Entity, "job")
	}
	if notFoundErr.ID != "job-1" {
		t.Errorf("NotFoundError.ID = %q, want %q", notFoundErr.ID, "job-1")
	}
}

func TestGetJobDetail_RunsError(t *testing.T) {
	jobID := domain.NewID()
	job := &domain.Job{
		ID:    jobID,
		State: domain.JobStateRunning,
	}

	historyRepo := &mockHistoryRepo{
		getJobByIDFn: func(_ context.Context, _, _, _ string) (*domain.Job, error) {
			return job, nil
		},
	}

	runsErr := errors.New("runs query timeout")
	runRepo := &mockRunRepoForHistory{
		listByJobIDFn: func(_ context.Context, _, _ string) ([]*domain.Run, error) {
			return nil, runsErr
		},
	}

	svc := NewHistoryService(historyRepo, runRepo, nil)
	_, err := svc.GetJobDetail(context.Background(), "tenant-1", jobID.String(), "schedule-1")
	if err == nil {
		t.Fatal("GetJobDetail() expected error, got nil")
	}
	if !errors.Is(err, runsErr) {
		t.Errorf("GetJobDetail() error should wrap runsErr, got: %v", err)
	}
}
