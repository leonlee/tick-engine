package dag

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// mockSweepStore implements SweepStore for testing.
type mockSweepStore struct {
	mu   sync.Mutex
	jobs []repository.PendingDepsJob
}

func (m *mockSweepStore) FindPendingDepsJobsPastDeadline(ctx context.Context, depTimeoutDefaultMs int64) ([]repository.PendingDepsJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Return and clear to simulate single-pass behavior.
	jobs := make([]repository.PendingDepsJob, len(m.jobs))
	copy(jobs, m.jobs)
	return jobs, nil
}

// mockCompletionHook tracks calls to OnJobCompleted.
type mockCompletionHook struct {
	mu    sync.Mutex
	calls []completionCall
}

type completionCall struct {
	jobID      string
	scheduleID string
	tenantID   string
	finalState domain.State
}

func (m *mockCompletionHook) OnJobCompleted(ctx context.Context, jobID, scheduleID, tenantID string, finalState domain.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, completionCall{
		jobID:      jobID,
		scheduleID: scheduleID,
		tenantID:   tenantID,
		finalState: finalState,
	})
	return nil
}

func TestSweep_FindsAndTransitionsExpiredJobs(t *testing.T) {
	sweepStore := &mockSweepStore{
		jobs: []repository.PendingDepsJob{
			{JobID: "job-1", ScheduleID: "sched-1", TenantID: "tenant-1"},
			{JobID: "job-2", ScheduleID: "sched-2", TenantID: "tenant-1"},
		},
	}
	jobUpdater := &mockJobUpdater{}
	hook := &mockCompletionHook{}

	sweep := NewDepTimeoutSweep(
		sweepStore, jobUpdater, &mockTxBeginner{},
		1800000, // 30 min in ms
		10*time.Second,
		0, // shutdownTimeout: use default (30s)
		hook,
		slog.Default(),
	)

	expired, err := sweep.sweep(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if expired != 2 {
		t.Errorf("expected 2 expired, got %d", expired)
	}

	// Verify both jobs were transitioned pending_deps -> dep_failed.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 2 {
		t.Fatalf("expected 2 transitions, got %d", len(jobUpdater.transitions))
	}
	for _, tr := range jobUpdater.transitions {
		if tr.from != domain.JobStatePendingDeps {
			t.Errorf("expected from=pending_deps, got %s", tr.from)
		}
		if tr.to != domain.JobStateDepFailed {
			t.Errorf("expected to=dep_failed, got %s", tr.to)
		}
	}

	// Verify metadata was set with timeout reason.
	if len(jobUpdater.metadataSet) != 2 {
		t.Fatalf("expected 2 metadata entries, got %d", len(jobUpdater.metadataSet))
	}
	var meta map[string]interface{}
	if err := json.Unmarshal(jobUpdater.metadataSet[0].metadata, &meta); err != nil {
		t.Fatalf("failed to unmarshal metadata: %v", err)
	}
	if meta["reason"] != "dep_timeout" {
		t.Errorf("expected reason=dep_timeout, got %v", meta["reason"])
	}
}

func TestSweep_SkipsJobWhoseStateChanged(t *testing.T) {
	// Simulate a race: the job is found by the query but the resolver
	// transitions it between query and lock. The TransitionJobInTx call
	// returns an error because the state is no longer pending_deps.
	sweepStore := &mockSweepStore{
		jobs: []repository.PendingDepsJob{
			{JobID: "job-1", ScheduleID: "sched-1", TenantID: "tenant-1"},
		},
	}
	jobUpdater := &mockJobUpdater{
		transitionFn: func(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, from, to domain.State) (string, error) {
			return "", &domain.ErrInvalidTransition{EntityType: "job", From: from, To: to}
		},
	}

	sweep := NewDepTimeoutSweep(
		sweepStore, jobUpdater, &mockTxBeginner{},
		1800000, 10*time.Second, 0, nil, slog.Default(),
	)

	expired, err := sweep.sweep(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Job could not be transitioned, so expired count should be 0.
	if expired != 0 {
		t.Errorf("expected 0 expired (race with resolver), got %d", expired)
	}
}

func TestSweep_CascadesDepFailedViaCompletionHook(t *testing.T) {
	sweepStore := &mockSweepStore{
		jobs: []repository.PendingDepsJob{
			{JobID: "job-1", ScheduleID: "sched-1", TenantID: "tenant-1"},
		},
	}
	jobUpdater := &mockJobUpdater{}
	hook := &mockCompletionHook{}

	sweep := NewDepTimeoutSweep(
		sweepStore, jobUpdater, &mockTxBeginner{},
		1800000, 10*time.Second, 0, hook, slog.Default(),
	)

	_, err := sweep.sweep(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify completion hook was called with dep_failed.
	hook.mu.Lock()
	defer hook.mu.Unlock()
	if len(hook.calls) != 1 {
		t.Fatalf("expected 1 hook call, got %d", len(hook.calls))
	}
	call := hook.calls[0]
	if call.jobID != "job-1" {
		t.Errorf("expected job-1, got %s", call.jobID)
	}
	if call.finalState != domain.JobStateDepFailed {
		t.Errorf("expected dep_failed, got %s", call.finalState)
	}
	if call.tenantID != "tenant-1" {
		t.Errorf("expected tenant-1, got %s", call.tenantID)
	}
}

func TestSweep_EmptyResult(t *testing.T) {
	sweepStore := &mockSweepStore{
		jobs: nil, // No expired jobs.
	}
	jobUpdater := &mockJobUpdater{}

	sweep := NewDepTimeoutSweep(
		sweepStore, jobUpdater, &mockTxBeginner{},
		1800000, 10*time.Second, 0, nil, slog.Default(),
	)

	expired, err := sweep.sweep(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if expired != 0 {
		t.Errorf("expected 0 expired, got %d", expired)
	}

	// No transitions should have happened.
	jobUpdater.mu.Lock()
	defer jobUpdater.mu.Unlock()
	if len(jobUpdater.transitions) != 0 {
		t.Errorf("expected 0 transitions, got %d", len(jobUpdater.transitions))
	}
}

func TestSweep_DefaultInterval(t *testing.T) {
	sweep := NewDepTimeoutSweep(
		&mockSweepStore{}, &mockJobUpdater{}, &mockTxBeginner{},
		1800000, 0, 0, nil, nil,
	)
	if sweep.sweepInterval != 10*time.Second {
		t.Errorf("expected default sweepInterval=10s, got %s", sweep.sweepInterval)
	}
}

func TestSweep_RunContextCancellation(t *testing.T) {
	sweepStore := &mockSweepStore{}
	sweep := NewDepTimeoutSweep(
		sweepStore, &mockJobUpdater{}, &mockTxBeginner{},
		1800000, 50*time.Millisecond, 0, nil, slog.Default(),
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		sweep.Run(ctx)
		close(done)
	}()

	// Let it run for a short time, then cancel.
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// OK: Run exited after context cancellation.
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after context cancellation")
	}
}
