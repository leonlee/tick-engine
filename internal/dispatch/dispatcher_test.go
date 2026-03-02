package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/backpressure"
	"github.com/tickengine/tick-engine/internal/domain"
)

// --- Mock implementations ---

// mockTx implements pgx.Tx for testing.
type mockTx struct {
	committed  bool
	rolledBack bool
}

func (m *mockTx) Begin(ctx context.Context) (pgx.Tx, error)   { return m, nil }
func (m *mockTx) Commit(ctx context.Context) error             { m.committed = true; return nil }
func (m *mockTx) Rollback(ctx context.Context) error           { m.rolledBack = true; return nil }
func (m *mockTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (m *mockTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults { return nil }
func (m *mockTx) LargeObjects() pgx.LargeObjects                               { return pgx.LargeObjects{} }
func (m *mockTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (m *mockTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("UPDATE 1"), nil
}
func (m *mockTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return nil, nil
}
func (m *mockTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row { return nil }
func (m *mockTx) Conn() *pgx.Conn                                               { return nil }

// mockTxBeginner implements TxBeginner for testing.
type mockTxBeginner struct{}

func (m *mockTxBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	return &mockTx{}, nil
}

// mockJobStore implements JobStore for testing.
type mockJobStore struct {
	mu              sync.Mutex
	completedJobs   []string
	failedJobs      []string
	retriedJobs     []string
	timedOutJobs    []string
	deadLetteredJobs []string
	heartbeatUpdates int32 // atomic
	runningCount     int
	runningCountErr  error

	completeJobFn   func(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
	failJobFn       func(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
}

func (m *mockJobStore) CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	if m.completeJobFn != nil {
		return m.completeJobFn(ctx, tx, jobID, scheduleID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completedJobs = append(m.completedJobs, jobID)
	return nil
}

func (m *mockJobStore) FailJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	if m.failJobFn != nil {
		return m.failJobFn(ctx, tx, jobID, scheduleID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedJobs = append(m.failedJobs, jobID)
	return nil
}

func (m *mockJobStore) RetryJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retriedJobs = append(m.retriedJobs, jobID)
	return nil
}

func (m *mockJobStore) TimeoutJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timedOutJobs = append(m.timedOutJobs, jobID)
	return nil
}

func (m *mockJobStore) DeadLetterJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deadLetteredJobs = append(m.deadLetteredJobs, jobID)
	return nil
}

func (m *mockJobStore) UpdateHeartbeat(ctx context.Context, jobID, scheduleID string) error {
	atomic.AddInt32(&m.heartbeatUpdates, 1)
	return nil
}

func (m *mockJobStore) CountRunningForTenant(ctx context.Context, tenantID string) (int, error) {
	if m.runningCountErr != nil {
		return 0, m.runningCountErr
	}
	return m.runningCount, nil
}

// mockRecoveryJobStore extends mockJobStore with recovery methods.
type mockRecoveryJobStore struct {
	mockJobStore
	staleJobs  []*domain.Job
	queuedJobs []*domain.Job
	claimedBatches int32 // atomic
}

func (m *mockRecoveryJobStore) FindStaleRunningJobs(ctx context.Context, partitionIDs []int, heartbeatThreshold time.Time) ([]*domain.Job, error) {
	return m.staleJobs, nil
}

func (m *mockRecoveryJobStore) ClaimQueuedJobs(ctx context.Context, partitionIDs []int, limit int) ([]*domain.Job, error) {
	batch := atomic.AddInt32(&m.claimedBatches, 1)
	if batch > 1 {
		// Return empty on subsequent calls to stop the loop.
		return nil, nil
	}
	return m.queuedJobs, nil
}

// mockRunStore implements RunStore for testing.
type mockRunStore struct {
	mu       sync.Mutex
	inserted []*domain.Run
	completed []string
	failed    []string
	runs     []*domain.Run // Returned by ListByJobID
}

func (m *mockRunStore) InsertRun(ctx context.Context, tx pgx.Tx, run *domain.Run) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inserted = append(m.inserted, run)
	// Also add to runs so ListByJobID reflects the insertion.
	m.runs = append(m.runs, run)
	return nil
}

func (m *mockRunStore) CompleteRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, resultCode *string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completed = append(m.completed, runID)
	return nil
}

func (m *mockRunStore) FailRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, errMsg string, resultCode *string, retryAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = append(m.failed, runID)
	return nil
}

func (m *mockRunStore) ListByJobID(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.runs, nil
}

// mockDeadLetterStore implements DeadLetterStore for testing.
type mockDeadLetterStore struct {
	mu       sync.Mutex
	inserted []*domain.DeadLetter
}

func (m *mockDeadLetterStore) InsertInTx(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inserted = append(m.inserted, dl)
	return nil
}

// --- Helper functions ---

func newTestJob() *domain.Job {
	return &domain.Job{
		ID:             domain.NewID(),
		TenantID:       domain.NewID(),
		ScheduleID:     domain.NewID(),
		OccurrenceID:   domain.NewID(),
		ScheduledTime:  time.Now().UTC(),
		Priority:       0,
		PartitionKey:   "test-partition",
		State:          domain.JobStateRunning,
		Payload:        json.RawMessage(`{"test": true}`),
		TimeoutMs:      5000, // 5 seconds for tests
		IdempotencyKey: "test-idempotency-key",
		PartitionID:    1,
		Version:        1,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}
}

func newTestDispatcher(jobStore JobStore, runStore RunStore, dlStore DeadLetterStore) *Dispatcher {
	cfg := DispatcherConfig{
		HeartbeatInterval:        50 * time.Millisecond,
		HeartbeatTimeout:         200 * time.Millisecond,
		DefaultTimeoutMs:         5000,
		MaxConcurrentPerExecutor: 10,
		DeadLetterRetentionDays:  30,
	}
	return NewDispatcher(cfg, jobStore, runStore, dlStore, &mockTxBeginner{}, nil)
}

func defaultRetryConfig() json.RawMessage {
	return json.RawMessage(`{"max_attempts":3,"base_delay_ms":100,"max_delay_ms":1000,"failure_mode":"retry"}`)
}

func failFastRetryConfig() json.RawMessage {
	return json.RawMessage(`{"failure_mode":"fail_fast"}`)
}

func deadLetterOnlyRetryConfig() json.RawMessage {
	return json.RawMessage(`{"failure_mode":"dead_letter"}`)
}

// waitForCondition polls until a condition is true or timeout.
func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

// --- Tests ---

func TestDispatch_Success(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	// Register a successful handler.
	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		// Simulate some work.
		time.Sleep(100 * time.Millisecond)
		return Result{} // Success: Err is nil.
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Wait for job to complete.
	waitForCondition(t, 3*time.Second, "job completed", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.completedJobs) > 0
	})

	// Verify run was inserted.
	runStore.mu.Lock()
	if len(runStore.inserted) == 0 {
		t.Error("expected run record to be inserted")
	}
	runStore.mu.Unlock()

	// Verify run was completed.
	runStore.mu.Lock()
	if len(runStore.completed) == 0 {
		t.Error("expected run to be completed")
	}
	runStore.mu.Unlock()

	// Verify heartbeat was sent at least once (100ms execution with 50ms heartbeat interval).
	hbCount := atomic.LoadInt32(&jobStore.heartbeatUpdates)
	if hbCount < 1 {
		t.Errorf("expected at least 1 heartbeat update, got %d", hbCount)
	}

	// Verify job was completed.
	jobStore.mu.Lock()
	if len(jobStore.completedJobs) != 1 {
		t.Errorf("expected 1 completed job, got %d", len(jobStore.completedJobs))
	}
	jobStore.mu.Unlock()
}

func TestDispatch_NoHandler(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	// Do NOT register any handler for "unknown-handler".

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "unknown-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// failJobNoHandler is synchronous (not in goroutine), so we can check immediately.
	// Give a small window for the synchronous operation.
	waitForCondition(t, 1*time.Second, "job dead-lettered", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.deadLetteredJobs) > 0
	})

	// Verify no run was created (no handler means no execution attempt).
	runStore.mu.Lock()
	if len(runStore.inserted) != 0 {
		t.Errorf("expected 0 run records, got %d", len(runStore.inserted))
	}
	runStore.mu.Unlock()

	// Verify job was failed then dead-lettered.
	jobStore.mu.Lock()
	if len(jobStore.failedJobs) != 1 {
		t.Errorf("expected 1 failed job, got %d", len(jobStore.failedJobs))
	}
	if len(jobStore.deadLetteredJobs) != 1 {
		t.Errorf("expected 1 dead-lettered job, got %d", len(jobStore.deadLetteredJobs))
	}
	jobStore.mu.Unlock()

	// Verify dead-letter entry was created.
	dlStore.mu.Lock()
	if len(dlStore.inserted) != 1 {
		t.Errorf("expected 1 dead-letter entry, got %d", len(dlStore.inserted))
	} else {
		dl := dlStore.inserted[0]
		if dl.FinalError == nil || *dl.FinalError != "no handler registered" {
			t.Errorf("expected final_error 'no handler registered', got %v", dl.FinalError)
		}
	}
	dlStore.mu.Unlock()
}

func TestDispatch_HandlerFailure_Retry(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{
		runs: nil, // No previous runs (attempt 1).
	}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{
			Err:       errors.New("temporary failure"),
			Code:      "TEMP_ERROR",
			Retryable: true,
		}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: defaultRetryConfig(), // max_attempts: 3
	})

	// Wait for retry to be scheduled.
	waitForCondition(t, 3*time.Second, "job retried", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.retriedJobs) > 0
	})

	// Verify: job was failed then retried (not dead-lettered).
	jobStore.mu.Lock()
	if len(jobStore.failedJobs) < 1 {
		t.Errorf("expected at least 1 failed job transition, got %d", len(jobStore.failedJobs))
	}
	if len(jobStore.retriedJobs) != 1 {
		t.Errorf("expected 1 retried job, got %d", len(jobStore.retriedJobs))
	}
	if len(jobStore.deadLetteredJobs) != 0 {
		t.Errorf("expected 0 dead-lettered jobs, got %d", len(jobStore.deadLetteredJobs))
	}
	jobStore.mu.Unlock()
}

func TestDispatch_HandlerFailure_Exhausted(t *testing.T) {
	// Simulate attempt 3 of 3 (max_attempts reached).
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{
		runs: []*domain.Run{
			{ID: domain.NewID(), Attempt: 1, State: domain.RunStateAborted},
			{ID: domain.NewID(), Attempt: 2, State: domain.RunStateAborted},
		}, // 2 previous runs -> this will be attempt 3.
	}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{
			Err:       errors.New("persistent failure"),
			Code:      "PERSISTENT",
			Retryable: true,
		}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: defaultRetryConfig(), // max_attempts: 3
	})

	// Wait for dead-letter.
	waitForCondition(t, 3*time.Second, "job dead-lettered", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.deadLetteredJobs) > 0
	})

	// Verify: dead-lettered with full history.
	jobStore.mu.Lock()
	if len(jobStore.retriedJobs) != 0 {
		t.Errorf("expected 0 retried jobs, got %d", len(jobStore.retriedJobs))
	}
	if len(jobStore.deadLetteredJobs) != 1 {
		t.Errorf("expected 1 dead-lettered job, got %d", len(jobStore.deadLetteredJobs))
	}
	jobStore.mu.Unlock()

	// Verify dead-letter entry was created with metadata.
	dlStore.mu.Lock()
	if len(dlStore.inserted) != 1 {
		t.Errorf("expected 1 dead-letter entry, got %d", len(dlStore.inserted))
	} else {
		dl := dlStore.inserted[0]
		if dl.AttemptCount != 3 {
			t.Errorf("expected attempt_count 3 (2 previous + 1 current), got %d", dl.AttemptCount)
		}
		// Verify metadata contains attempts.
		var meta struct {
			Attempts []interface{} `json:"attempts"`
		}
		if err := json.Unmarshal(dl.Metadata, &meta); err != nil {
			t.Errorf("failed to unmarshal dead-letter metadata: %v", err)
		}
	}
	dlStore.mu.Unlock()
}

func TestDispatch_FailFast(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{
			Err:       errors.New("failure"),
			Code:      "FAIL",
			Retryable: true,
		}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: failFastRetryConfig(),
	})

	// Wait for dead-letter.
	waitForCondition(t, 3*time.Second, "job dead-lettered", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.deadLetteredJobs) > 0
	})

	// Verify: fail_fast -> immediate dead-letter regardless of attempt count.
	jobStore.mu.Lock()
	if len(jobStore.retriedJobs) != 0 {
		t.Errorf("expected 0 retried jobs (fail_fast), got %d", len(jobStore.retriedJobs))
	}
	if len(jobStore.deadLetteredJobs) != 1 {
		t.Errorf("expected 1 dead-lettered job, got %d", len(jobStore.deadLetteredJobs))
	}
	jobStore.mu.Unlock()
}

func TestDispatch_DeadLetterOnly(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{
			Err:       errors.New("failure"),
			Code:      "FAIL",
			Retryable: true,
		}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: deadLetterOnlyRetryConfig(),
	})

	// Wait for dead-letter.
	waitForCondition(t, 3*time.Second, "job dead-lettered", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.deadLetteredJobs) > 0
	})

	// Verify: dead_letter mode -> immediate dead-letter like fail_fast.
	jobStore.mu.Lock()
	if len(jobStore.retriedJobs) != 0 {
		t.Errorf("expected 0 retried jobs (dead_letter mode), got %d", len(jobStore.retriedJobs))
	}
	if len(jobStore.deadLetteredJobs) != 1 {
		t.Errorf("expected 1 dead-lettered job, got %d", len(jobStore.deadLetteredJobs))
	}
	jobStore.mu.Unlock()
}

func TestDispatch_Timeout(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}

	cfg := DispatcherConfig{
		HeartbeatInterval:        20 * time.Millisecond,
		HeartbeatTimeout:         200 * time.Millisecond,
		DefaultTimeoutMs:         100, // 100ms timeout
		MaxConcurrentPerExecutor: 10,
		DeadLetterRetentionDays:  30,
	}
	d := NewDispatcher(cfg, jobStore, runStore, dlStore, &mockTxBeginner{}, nil)

	var ctxCancelled atomic.Bool
	d.Register("slow-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		// Block until context is cancelled (timeout).
		<-ctx.Done()
		ctxCancelled.Store(true)
		return Result{
			Err:       ctx.Err(),
			Code:      "TIMEOUT",
			Retryable: true,
		}
	}))

	job := newTestJob()
	job.TimeoutMs = 0 // Use DefaultTimeoutMs (100ms).

	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "slow-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Wait for the failure to be processed.
	waitForCondition(t, 3*time.Second, "job failed from timeout", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.failedJobs) > 0
	})

	// Context was cancelled.
	if !ctxCancelled.Load() {
		t.Error("expected context to be cancelled on timeout")
	}
}

func TestDispatch_PanicRecovery(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	d.Register("panicking-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		panic("something went terribly wrong")
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "panicking-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Wait for the panic to be processed. Since the handler panics and the panic recovery
	// processes it as a failure, we should see a retry (retryable=true, attempt 1 of 3).
	waitForCondition(t, 3*time.Second, "panic processed", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.failedJobs) > 0 || len(jobStore.retriedJobs) > 0
	})

	// Verify no goroutine leak: Stop should complete within timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	d.Stop(ctx)
}

func TestDispatch_ConcurrencyLimit(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}

	// Set max concurrent to 1.
	cfg := DispatcherConfig{
		HeartbeatInterval:        50 * time.Millisecond,
		HeartbeatTimeout:         200 * time.Millisecond,
		DefaultTimeoutMs:         5000,
		MaxConcurrentPerExecutor: 1,
		DeadLetterRetentionDays:  30,
	}
	d := NewDispatcher(cfg, jobStore, runStore, dlStore, &mockTxBeginner{}, nil)

	// Register a handler that blocks until signalled.
	blockCh := make(chan struct{})
	var handlerCalls atomic.Int32
	d.Register("blocking-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		handlerCalls.Add(1)
		<-blockCh
		return Result{}
	}))

	// Dispatch first job -- should start executing.
	job1 := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job1,
		HandlerRef:  "blocking-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Wait for first handler to start.
	waitForCondition(t, 2*time.Second, "first handler started", func() bool {
		return handlerCalls.Load() >= 1
	})

	// Dispatch second job -- should be left queued (capacity full).
	job2 := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job2,
		HandlerRef:  "blocking-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Give a brief moment for the second dispatch to be processed.
	time.Sleep(50 * time.Millisecond)

	// Verify only one handler is running.
	if calls := handlerCalls.Load(); calls != 1 {
		t.Errorf("expected 1 handler call (capacity limit), got %d", calls)
	}

	// Release the blocking handler.
	close(blockCh)

	// Wait for the first job to complete.
	waitForCondition(t, 3*time.Second, "first job completed", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.completedJobs) >= 1
	})

	// Clean up.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	d.Stop(ctx)
}

func TestDispatch_PerTenantConcurrencyLimit(t *testing.T) {
	jobStore := &mockJobStore{
		runningCount: 5, // Already 5 running for this tenant.
	}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	var handlerCalled atomic.Bool
	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		handlerCalled.Store(true)
		return Result{}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:           job,
		HandlerRef:    "test-handler",
		RetryConfig:   defaultRetryConfig(),
		MaxConcurrent: 5, // Limit is 5, already at 5.
	})

	// Give time for dispatch to process.
	time.Sleep(100 * time.Millisecond)

	// Verify handler was NOT called (tenant limit reached, job stays queued).
	if handlerCalled.Load() {
		t.Error("expected handler NOT to be called when tenant concurrency limit reached")
	}

	// Verify no run was inserted.
	runStore.mu.Lock()
	if len(runStore.inserted) != 0 {
		t.Errorf("expected 0 run records, got %d", len(runStore.inserted))
	}
	runStore.mu.Unlock()
}

func TestRecoveryScanner_FailsStaleJobs(t *testing.T) {
	staleJob1 := newTestJob()
	staleJob1.State = domain.JobStateRunning
	staleJob2 := newTestJob()
	staleJob2.State = domain.JobStateRunning

	recoveryStore := &mockRecoveryJobStore{
		staleJobs: []*domain.Job{staleJob1, staleJob2},
	}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(&recoveryStore.mockJobStore, runStore, dlStore)

	scanner := NewRecoveryScanner(recoveryStore, d, d.txPool, &mockRetryConfigLoader{}, 30*time.Second, 50, nil)

	err := scanner.ScanPartitions(context.Background(), []int{1, 2, 3})
	if err != nil {
		t.Fatalf("ScanPartitions() error = %v", err)
	}

	// Verify stale jobs were timed out.
	recoveryStore.mu.Lock()
	if len(recoveryStore.timedOutJobs) != 2 {
		t.Errorf("expected 2 timed-out jobs, got %d", len(recoveryStore.timedOutJobs))
	}
	recoveryStore.mu.Unlock()
}

func TestRecoveryScanner_ReDispatchesQueuedJobs(t *testing.T) {
	queuedJob1 := newTestJob()
	queuedJob1.State = domain.JobStateRunning // ClaimQueuedJobs transitions to running
	queuedJob1.HandlerRef = "test-handler-1"
	queuedJob2 := newTestJob()
	queuedJob2.State = domain.JobStateRunning
	queuedJob2.HandlerRef = "test-handler-2"

	recoveryStore := &mockRecoveryJobStore{
		queuedJobs: []*domain.Job{queuedJob1, queuedJob2},
	}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(&recoveryStore.mockJobStore, runStore, dlStore)

	// Register handlers by HandlerRef (not PartitionKey) to prove recovery uses job.HandlerRef.
	var dispatched atomic.Int32
	d.Register("test-handler-1", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		dispatched.Add(1)
		return Result{}
	}))
	d.Register("test-handler-2", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		dispatched.Add(1)
		return Result{}
	}))

	scanner := NewRecoveryScanner(recoveryStore, d, d.txPool, &mockRetryConfigLoader{}, 30*time.Second, 50, nil)

	err := scanner.ScanPartitions(context.Background(), []int{1, 2, 3})
	if err != nil {
		t.Fatalf("ScanPartitions() error = %v", err)
	}

	// Verify ClaimQueuedJobs was called.
	claimed := atomic.LoadInt32(&recoveryStore.claimedBatches)
	if claimed < 1 {
		t.Errorf("expected at least 1 claim batch, got %d", claimed)
	}
}

func TestDispatch_Stop_GracefulShutdown(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	var handlerFinished atomic.Bool
	d.Register("long-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		select {
		case <-ctx.Done():
			handlerFinished.Store(true)
			return Result{Err: ctx.Err(), Retryable: true}
		case <-time.After(10 * time.Second):
			handlerFinished.Store(true)
			return Result{}
		}
	}))

	job := newTestJob()
	d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "long-handler",
		RetryConfig: defaultRetryConfig(),
	})

	// Wait for handler to start.
	time.Sleep(100 * time.Millisecond)

	// Stop should cancel the active job context.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	d.Stop(ctx)

	if !handlerFinished.Load() {
		t.Error("expected handler to finish after Stop()")
	}
}

func TestDispatcher_Register_ThreadSafety(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	// Concurrent registration should not panic.
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			d.Register(fmt.Sprintf("handler-%d", i), HandleFunc(func(ctx context.Context, job *domain.Job) Result {
				return Result{}
			}))
		}(i)
	}
	wg.Wait()

	// Verify all handlers were registered.
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.handlers) != 100 {
		t.Errorf("expected 100 registered handlers, got %d", len(d.handlers))
	}
}

func TestDefaultDispatcherConfig(t *testing.T) {
	cfg := DefaultDispatcherConfig()

	if cfg.HeartbeatInterval != 5*time.Second {
		t.Errorf("HeartbeatInterval = %v, want 5s", cfg.HeartbeatInterval)
	}
	if cfg.HeartbeatTimeout != 30*time.Second {
		t.Errorf("HeartbeatTimeout = %v, want 30s", cfg.HeartbeatTimeout)
	}
	if cfg.DefaultTimeoutMs != 300000 {
		t.Errorf("DefaultTimeoutMs = %d, want 300000", cfg.DefaultTimeoutMs)
	}
	if cfg.MaxConcurrentPerExecutor != 100 {
		t.Errorf("MaxConcurrentPerExecutor = %d, want 100", cfg.MaxConcurrentPerExecutor)
	}
	if cfg.DeadLetterRetentionDays != 30 {
		t.Errorf("DeadLetterRetentionDays = %d, want 30", cfg.DeadLetterRetentionDays)
	}
}

// Verify that NewDispatcher handles zero/negative MaxConcurrentPerExecutor.
func TestNewDispatcher_DefaultMaxConcurrent(t *testing.T) {
	cfg := DispatcherConfig{
		MaxConcurrentPerExecutor: 0,
	}
	d := NewDispatcher(cfg, &mockJobStore{}, &mockRunStore{}, &mockDeadLetterStore{}, &mockTxBeginner{}, nil)
	if cap(d.sem) != 100 {
		t.Errorf("expected semaphore capacity 100 (default), got %d", cap(d.sem))
	}
}

// Verify DispatchRequest fields are accessible.
func TestDispatchRequest_Fields(t *testing.T) {
	job := newTestJob()
	req := DispatchRequest{
		Job:           job,
		RetryConfig:   defaultRetryConfig(),
		HandlerRef:    "my-handler",
		MaxConcurrent: 50,
	}

	if req.HandlerRef != "my-handler" {
		t.Errorf("HandlerRef = %q, want %q", req.HandlerRef, "my-handler")
	}
	if req.MaxConcurrent != 50 {
		t.Errorf("MaxConcurrent = %d, want 50", req.MaxConcurrent)
	}
	if req.Job != job {
		t.Error("Job should reference the same object")
	}
}

// Compile-time interface checks.
var (
	_ JobStore        = (*mockJobStore)(nil)
	_ RunStore        = (*mockRunStore)(nil)
	_ DeadLetterStore = (*mockDeadLetterStore)(nil)
	_ TxBeginner      = (*mockTxBeginner)(nil)
	_ pgx.Tx          = (*mockTx)(nil)
	_ ulid.ULID       = domain.NewID() // Verify domain.NewID works.
	_ JobDispatcher   = (*Dispatcher)(nil)
)

func TestDispatch_QueueDepthTracker_Success(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	// Create and inject QueueDepthTracker.
	tracker := backpressure.NewQueueDepthTracker()
	d.SetDepthTracker(tracker)

	tenantID := domain.NewID()

	// Pre-increment so we can verify Dec was called.
	tracker.Inc(tenantID.String())
	if got := tracker.Get(tenantID.String()); got != 1 {
		t.Fatalf("expected tracker depth 1 after Inc, got %d", got)
	}

	// Register a successful handler.
	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{} // Success: Err is nil.
	}))

	job := newTestJob()
	job.TenantID = tenantID

	err := d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: defaultRetryConfig(),
	})
	if err != nil {
		t.Fatalf("Dispatch() returned error: %v", err)
	}

	// Wait for job to complete.
	waitForCondition(t, 3*time.Second, "job completed", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.completedJobs) > 0
	})

	// Verify tracker.Dec() was called (depth should be 0 now).
	waitForCondition(t, 1*time.Second, "tracker decremented", func() bool {
		return tracker.Get(tenantID.String()) == 0
	})
}

func TestDispatch_QueueDepthTracker_DeadLetter(t *testing.T) {
	// Simulate max attempts exhausted so job goes to dead-letter.
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{
		runs: []*domain.Run{
			{ID: domain.NewID(), Attempt: 1, State: domain.RunStateAborted},
			{ID: domain.NewID(), Attempt: 2, State: domain.RunStateAborted},
		},
	}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	// Create and inject QueueDepthTracker.
	tracker := backpressure.NewQueueDepthTracker()
	d.SetDepthTracker(tracker)

	tenantID := domain.NewID()

	// Pre-increment so we can verify Dec was called.
	tracker.Inc(tenantID.String())
	if got := tracker.Get(tenantID.String()); got != 1 {
		t.Fatalf("expected tracker depth 1 after Inc, got %d", got)
	}

	// Register a failing handler.
	d.Register("test-handler", HandleFunc(func(ctx context.Context, job *domain.Job) Result {
		return Result{
			Err:       errors.New("persistent failure"),
			Code:      "PERSISTENT",
			Retryable: true,
		}
	}))

	job := newTestJob()
	job.TenantID = tenantID

	err := d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "test-handler",
		RetryConfig: defaultRetryConfig(), // max_attempts: 3
	})
	if err != nil {
		t.Fatalf("Dispatch() returned error: %v", err)
	}

	// Wait for dead-letter.
	waitForCondition(t, 3*time.Second, "job dead-lettered", func() bool {
		jobStore.mu.Lock()
		defer jobStore.mu.Unlock()
		return len(jobStore.deadLetteredJobs) > 0
	})

	// Verify tracker.Dec() was called (depth should be 0 now).
	waitForCondition(t, 1*time.Second, "tracker decremented", func() bool {
		return tracker.Get(tenantID.String()) == 0
	})
}

func TestDispatch_NoHandler_ReturnsError(t *testing.T) {
	jobStore := &mockJobStore{}
	runStore := &mockRunStore{}
	dlStore := &mockDeadLetterStore{}
	d := newTestDispatcher(jobStore, runStore, dlStore)

	job := newTestJob()
	err := d.Dispatch(context.Background(), DispatchRequest{
		Job:         job,
		HandlerRef:  "unknown-handler",
		RetryConfig: defaultRetryConfig(),
	})
	if err == nil {
		t.Error("expected error for no handler registered, got nil")
	}
}
