package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// --- Mock implementations for DeadLetterService tests ---

// mockDeadLetterRepo implements repository.DeadLetterRepository for testing.
type mockDeadLetterRepo struct {
	getByIDFn      func(ctx context.Context, deadLetterID, tenantID string) (*domain.DeadLetter, error)
	listForTenantFn func(ctx context.Context, tenantID string, filters repository.DeadLetterFilters) ([]*domain.DeadLetter, int, error)
	replayInTxFn   func(ctx context.Context, tx pgx.Tx, deadLetterID, tenantID string, newJob *domain.Job) error
	insertInTxFn   func(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error
	deleteExpiredFn func(ctx context.Context, before time.Time) (int64, error)
}

func (m *mockDeadLetterRepo) GetByID(ctx context.Context, deadLetterID, tenantID string) (*domain.DeadLetter, error) {
	if m.getByIDFn != nil {
		return m.getByIDFn(ctx, deadLetterID, tenantID)
	}
	return nil, repository.ErrNotFound
}

func (m *mockDeadLetterRepo) ListForTenant(ctx context.Context, tenantID string, filters repository.DeadLetterFilters) ([]*domain.DeadLetter, int, error) {
	if m.listForTenantFn != nil {
		return m.listForTenantFn(ctx, tenantID, filters)
	}
	return nil, 0, nil
}

func (m *mockDeadLetterRepo) ReplayInTx(ctx context.Context, tx pgx.Tx, deadLetterID, tenantID string, newJob *domain.Job) error {
	if m.replayInTxFn != nil {
		return m.replayInTxFn(ctx, tx, deadLetterID, tenantID, newJob)
	}
	return nil
}

func (m *mockDeadLetterRepo) InsertInTx(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error {
	if m.insertInTxFn != nil {
		return m.insertInTxFn(ctx, tx, dl)
	}
	return nil
}

func (m *mockDeadLetterRepo) DeleteExpired(ctx context.Context, before time.Time) (int64, error) {
	if m.deleteExpiredFn != nil {
		return m.deleteExpiredFn(ctx, before)
	}
	return 0, nil
}

// mockJobRepo implements repository.JobRepository for testing.
// Only the methods needed by DeadLetterService are implemented; all others are no-op stubs.
type mockJobRepo struct{}

func (m *mockJobRepo) InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error) {
	return true, nil
}
func (m *mockJobRepo) ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error) {
	return nil, nil
}
func (m *mockJobRepo) UpdateHeartbeat(ctx context.Context, jobID, scheduleID string) error {
	return nil
}
func (m *mockJobRepo) CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	return nil
}
func (m *mockJobRepo) FailJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	return nil
}
func (m *mockJobRepo) RetryJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time) error {
	return nil
}
func (m *mockJobRepo) TimeoutJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	return nil
}
func (m *mockJobRepo) DeadLetterJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	return nil
}
func (m *mockJobRepo) CountRunningForTenant(ctx context.Context, tenantID string) (int, error) {
	return 0, nil
}
func (m *mockJobRepo) FindStaleRunningJobs(ctx context.Context, partitionIDs []int, heartbeatThreshold time.Time) ([]*domain.Job, error) {
	return nil, nil
}

// mockTxBeginner implements TxBeginner for testing.
type mockTxBeginner struct{}

func (m *mockTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	return &mockTx{}, nil
}

// --- Tests ---

func strPtr(s string) *string { return &s }

func TestDeadLetterService_ReplaySetsHandlerRef(t *testing.T) {
	tenantID := domain.NewID()
	scheduleID := domain.NewID()
	jobID := domain.NewID()
	deadLetterID := domain.NewID()

	dl := &domain.DeadLetter{
		ID:           deadLetterID,
		TenantID:     tenantID,
		JobID:        jobID,
		ScheduleID:   scheduleID,
		FinalError:   strPtr("timeout exceeded"),
		FinalState:   "timed_out",
		AttemptCount: 3,
		Metadata:     json.RawMessage(`{}`),
		CreatedAt:    time.Now().UTC(),
	}

	def := &domain.ScheduleDefinition{
		ID:              scheduleID,
		TenantID:        tenantID,
		HandlerRef:      "replay-handler",
		PayloadTemplate: json.RawMessage(`{"key":"value"}`),
		TimeoutMs:       30000,
		PartitionID:     1,
	}

	var capturedJob *domain.Job

	deadLetterRepo := &mockDeadLetterRepo{
		getByIDFn: func(_ context.Context, dlID, tID string) (*domain.DeadLetter, error) {
			return dl, nil
		},
		replayInTxFn: func(_ context.Context, _ pgx.Tx, _, _ string, newJob *domain.Job) error {
			capturedJob = newJob
			return nil
		},
	}

	scheduleRepo := &mockScheduleRepo{
		getByIDFn: func(_ context.Context, _ ulid.ULID, _ ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
			return def, &domain.ScheduleState{}, nil
		},
	}

	svc := NewDeadLetterService(
		deadLetterRepo,
		&mockJobRepo{},
		scheduleRepo,
		&mockTxBeginner{},
		nil,
	)

	result, err := svc.Replay(context.Background(), deadLetterID.String(), tenantID.String())
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if result == nil {
		t.Fatal("Replay() returned nil job")
	}
	if result.HandlerRef != "replay-handler" {
		t.Errorf("Replay() job.HandlerRef = %q, want %q", result.HandlerRef, "replay-handler")
	}

	// Also verify the job passed to ReplayInTx has HandlerRef set.
	if capturedJob == nil {
		t.Fatal("expected ReplayInTx to be called with newJob")
	}
	if capturedJob.HandlerRef != "replay-handler" {
		t.Errorf("ReplayInTx newJob.HandlerRef = %q, want %q", capturedJob.HandlerRef, "replay-handler")
	}
}

func TestDeadLetterService_BulkReplaySetsHandlerRef(t *testing.T) {
	tenantID := domain.NewID()
	scheduleID := domain.NewID()
	jobID := domain.NewID()
	deadLetterID := domain.NewID()

	dl := &domain.DeadLetter{
		ID:           deadLetterID,
		TenantID:     tenantID,
		JobID:        jobID,
		ScheduleID:   scheduleID,
		FinalError:   strPtr("max retries"),
		FinalState:   "failed",
		AttemptCount: 5,
		Metadata:     json.RawMessage(`{}`),
		CreatedAt:    time.Now().UTC(),
	}

	def := &domain.ScheduleDefinition{
		ID:              scheduleID,
		TenantID:        tenantID,
		HandlerRef:      "bulk-replay-handler",
		PayloadTemplate: json.RawMessage(`{"bulk":true}`),
		TimeoutMs:       60000,
		PartitionID:     2,
	}

	var capturedJobs []*domain.Job

	deadLetterRepo := &mockDeadLetterRepo{
		listForTenantFn: func(_ context.Context, _ string, _ repository.DeadLetterFilters) ([]*domain.DeadLetter, int, error) {
			return []*domain.DeadLetter{dl}, 1, nil
		},
		replayInTxFn: func(_ context.Context, _ pgx.Tx, _, _ string, newJob *domain.Job) error {
			capturedJobs = append(capturedJobs, newJob)
			return nil
		},
	}

	scheduleRepo := &mockScheduleRepo{
		getByIDFn: func(_ context.Context, _ ulid.ULID, _ ulid.ULID) (*domain.ScheduleDefinition, *domain.ScheduleState, error) {
			return def, &domain.ScheduleState{}, nil
		},
	}

	svc := NewDeadLetterService(
		deadLetterRepo,
		&mockJobRepo{},
		scheduleRepo,
		&mockTxBeginner{},
		nil,
	)

	count, err := svc.BulkReplay(context.Background(), tenantID.String(), BulkReplayFilters{Limit: 10})
	if err != nil {
		t.Fatalf("BulkReplay() error = %v", err)
	}
	if count != 1 {
		t.Fatalf("BulkReplay() count = %d, want 1", count)
	}

	if len(capturedJobs) != 1 {
		t.Fatalf("expected 1 job passed to ReplayInTx, got %d", len(capturedJobs))
	}
	if capturedJobs[0].HandlerRef != "bulk-replay-handler" {
		t.Errorf("BulkReplay newJob.HandlerRef = %q, want %q", capturedJobs[0].HandlerRef, "bulk-replay-handler")
	}
}
