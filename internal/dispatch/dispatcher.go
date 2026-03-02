// Package dispatch provides the job execution engine including handler routing,
// retry policies, timeout management, and dead-letter processing.
package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/oklog/ulid/v2"

	"github.com/tickengine/tick-engine/internal/backpressure"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
)

// JobDispatcher is the unified dispatch abstraction. Both in-process and
// WebSocket dispatch paths implement this interface. Callers (time wheel,
// recovery scanner) dispatch through it without knowing the transport.
type JobDispatcher interface {
	Dispatch(ctx context.Context, req DispatchRequest) error
}

// JobStore abstracts job repository operations for the Dispatcher.
type JobStore interface {
	CompleteJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
	FailJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
	RetryJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string, retryAt time.Time) error
	TimeoutJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
	DeadLetterJob(ctx context.Context, tx pgx.Tx, jobID, scheduleID string) error
	UpdateHeartbeat(ctx context.Context, jobID, scheduleID string) error
	CountRunningForTenant(ctx context.Context, tenantID string) (int, error)
}

// RunStore abstracts run repository operations.
type RunStore interface {
	InsertRun(ctx context.Context, tx pgx.Tx, run *domain.Run) error
	CompleteRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, resultCode *string) error
	FailRun(ctx context.Context, tx pgx.Tx, runID, scheduleID string, errMsg string, resultCode *string, retryAt *time.Time) error
	ListByJobID(ctx context.Context, jobID, scheduleID string) ([]*domain.Run, error)
}

// DeadLetterStore abstracts dead-letter repository operations.
type DeadLetterStore interface {
	InsertInTx(ctx context.Context, tx pgx.Tx, dl *domain.DeadLetter) error
}

// TxBeginner abstracts transaction creation.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// DispatcherConfig configures the Dispatcher service.
type DispatcherConfig struct {
	HeartbeatInterval        time.Duration // Default: 5s
	HeartbeatTimeout         time.Duration // Default: 30s (6 missed heartbeats before timeout)
	DefaultTimeoutMs         int64         // Default: 300000 (5 min) if schedule doesn't specify
	MaxConcurrentPerExecutor int           // Default: 100 -- goroutine limit
	DeadLetterRetentionDays  int           // Default: 30
}

// DefaultDispatcherConfig returns a DispatcherConfig with sensible defaults.
func DefaultDispatcherConfig() DispatcherConfig {
	return DispatcherConfig{
		HeartbeatInterval:        5 * time.Second,
		HeartbeatTimeout:         30 * time.Second,
		DefaultTimeoutMs:         300000,
		MaxConcurrentPerExecutor: 100,
		DeadLetterRetentionDays:  30,
	}
}

// DispatchRequest wraps a job with additional context needed by the Dispatcher
// that is not stored on the domain.Job itself.
type DispatchRequest struct {
	Job             *domain.Job
	RetryConfig     json.RawMessage // From ScheduleDefinition.RetryConfig
	HandlerRef      string          // From ScheduleDefinition.HandlerRef
	MaxConcurrent   int             // Per-tenant concurrency limit (0 = no limit)
}

// activeJob tracks a running job's cancel function and metadata for graceful shutdown.
type activeJob struct {
	cancel    context.CancelFunc
	startTime time.Time
}

// Dispatcher routes jobs to registered handlers and manages the full execution
// lifecycle: handler routing, automatic heartbeats, timeout enforcement via context
// cancellation, retry engine integration, dead-letter processing, and per-executor
// capacity limiting.
type Dispatcher struct {
	cfg            DispatcherConfig
	jobStore       JobStore
	runStore       RunStore
	deadLetterStore DeadLetterStore
	txPool         TxBeginner
	logger         *slog.Logger

	mu       sync.RWMutex
	handlers map[string]Handler

	sem        chan struct{} // Per-executor capacity semaphore
	activeJobs sync.Map     // jobID string -> *activeJob
	wg         sync.WaitGroup

	// completionHook is called after a job reaches a terminal state.
	// Used by DAG resolver to propagate completion to downstream dependents.
	// Nil-safe: if nil, no hook is called (backward compatible).
	completionHook CompletionHook

	// depthTracker tracks per-tenant queue depth via atomic counters and syncs
	// the Prometheus gauge. When non-nil, handleSuccess and handleDeadLetter
	// call Dec() through the tracker instead of direct gauge manipulation.
	// Nil = backward-compatible fallback to direct observability.QueueDepth.
	depthTracker *backpressure.QueueDepthTracker
}

// CompletionHook is called after a job transitions to a terminal state.
// Implementations should be safe for concurrent use.
type CompletionHook interface {
	OnJobCompleted(ctx context.Context, jobID, scheduleID, tenantID string, finalState domain.State) error
}

// Compile-time interface check: Dispatcher implements JobDispatcher.
var _ JobDispatcher = (*Dispatcher)(nil)

// SetCompletionHook configures the DAG completion hook.
func (d *Dispatcher) SetCompletionHook(hook CompletionHook) {
	d.completionHook = hook
}

// SetDepthTracker configures the QueueDepthTracker for consolidated queue
// depth tracking. When set, handleSuccess and handleDeadLetter use the
// tracker instead of direct Prometheus gauge calls.
func (d *Dispatcher) SetDepthTracker(tracker *backpressure.QueueDepthTracker) {
	d.depthTracker = tracker
}

// NewDispatcher creates a new Dispatcher with the given configuration and dependencies.
func NewDispatcher(
	cfg DispatcherConfig,
	jobStore JobStore,
	runStore RunStore,
	deadLetterStore DeadLetterStore,
	txPool TxBeginner,
	logger *slog.Logger,
) *Dispatcher {
	if logger == nil {
		logger = slog.Default()
	}
	maxConc := cfg.MaxConcurrentPerExecutor
	if maxConc <= 0 {
		maxConc = 100
	}
	return &Dispatcher{
		cfg:             cfg,
		jobStore:        jobStore,
		runStore:        runStore,
		deadLetterStore: deadLetterStore,
		txPool:          txPool,
		logger:          logger,
		handlers:        make(map[string]Handler),
		sem:             make(chan struct{}, maxConc),
	}
}

// Register registers a handler for the given handlerRef. Thread-safe.
func (d *Dispatcher) Register(handlerRef string, h Handler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.handlers[handlerRef] = h
}

// Dispatch dispatches a job for execution. Non-blocking: returns immediately,
// execution runs in a goroutine.
//
// If no handler is registered for the job's handlerRef, the job is failed
// immediately with "no handler registered".
//
// If the per-executor capacity is full, the job is left in queued state
// for later pickup via recovery scan.
//
// If per-tenant concurrency limit is exceeded, the job is left queued.
func (d *Dispatcher) Dispatch(ctx context.Context, req DispatchRequest) error {
	job := req.Job
	handlerRef := req.HandlerRef
	jobID := job.ID.String()

	// Look up handler by handlerRef.
	d.mu.RLock()
	handler, ok := d.handlers[handlerRef]
	d.mu.RUnlock()

	if !ok {
		// No handler registered: fail job immediately per CONTEXT.md.
		d.logger.Error("no handler registered for job",
			"job_id", jobID,
			"handler_ref", handlerRef,
		)
		d.failJobNoHandler(ctx, job)
		return fmt.Errorf("no handler registered for %q", handlerRef)
	}

	// Check per-tenant concurrency limit if configured.
	if req.MaxConcurrent > 0 {
		count, err := d.jobStore.CountRunningForTenant(ctx, job.TenantID.String())
		if err != nil {
			d.logger.Error("failed to count running jobs for tenant",
				"job_id", jobID,
				"tenant_id", job.TenantID.String(),
				"error", err,
			)
			// On error, leave job queued for later pickup.
			return nil
		}
		if count >= req.MaxConcurrent {
			d.logger.Info("tenant concurrency limit reached, leaving job queued",
				"job_id", jobID,
				"tenant_id", job.TenantID.String(),
				"running", count,
				"limit", req.MaxConcurrent,
			)
			return nil
		}
	}

	// Try to acquire per-executor semaphore (non-blocking).
	select {
	case d.sem <- struct{}{}:
		// Acquired slot.
	default:
		// Capacity full: leave job in queued state for later pickup.
		d.logger.Warn("executor capacity full, leaving job queued",
			"job_id", jobID,
			"handler_ref", handlerRef,
		)
		return nil
	}

	// Track the goroutine.
	d.wg.Add(1)

	// Parse retry policy before spawning goroutine.
	policy := ParseRetryPolicy(req.RetryConfig)

	scheduleID := job.ScheduleID.String()
	go d.executeJob(ctx, job, handler, policy, scheduleID, handlerRef)
	return nil
}

// executeJob is the core execution flow, running in a goroutine.
func (d *Dispatcher) executeJob(ctx context.Context, job *domain.Job, handler Handler, policy RetryPolicy, scheduleID string, handlerRef string) {
	jobID := job.ID.String()
	startTime := time.Now()

	// Enrich context with correlation fields for structured logging.
	ctx = observability.WithCorrelation(ctx,
		slog.String("tenant_id", job.TenantID.String()),
		slog.String("schedule_id", job.ScheduleID.String()),
		slog.String("job_id", jobID),
		slog.String("component", "dispatcher"),
		slog.Int("partition_id", job.PartitionID),
	)

	defer d.wg.Done()
	defer func() { <-d.sem }() // Release semaphore slot.
	defer d.activeJobs.Delete(jobID)

	// Panic recovery: catch handler panics and convert to failed result.
	var result Result
	panicked := true
	defer func() {
		if panicked {
			r := recover()
			panicMsg := "handler panic"
			if r != nil {
				panicMsg = fmt.Sprintf("handler panic: %v", r)
			}
			result = Result{
				Err:       fmt.Errorf("%s", panicMsg),
				Code:      "PANIC",
				Retryable: true,
			}
			d.logger.Error("handler panicked",
				"job_id", jobID,
				"panic", panicMsg,
			)
			d.processResult(ctx, job, result, policy, nil)
		}
	}()

	// Begin transaction for run record insertion.
	tx, err := d.txPool.Begin(ctx)
	if err != nil {
		d.logger.Error("failed to begin transaction for job execution",
			"job_id", jobID,
			"error", err,
		)
		panicked = false
		return
	}

	// Determine attempt number from existing runs.
	runs, err := d.runStore.ListByJobID(ctx, jobID, scheduleID)
	if err != nil {
		d.logger.Error("failed to list runs for job",
			"job_id", jobID,
			"error", err,
		)
		_ = tx.Rollback(ctx)
		panicked = false
		return
	}
	attempt := len(runs) + 1

	// Create run record.
	runID := domain.NewID()
	now := time.Now().UTC()
	run := &domain.Run{
		ID:         runID,
		JobID:      job.ID,
		ScheduleID: job.ScheduleID,
		TenantID:   job.TenantID,
		Attempt:    attempt,
		State:      domain.RunStateStarted,
		StartedAt:  now,
		Version:    1,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	if err := d.runStore.InsertRun(ctx, tx, run); err != nil {
		d.logger.Error("failed to insert run record",
			"job_id", jobID,
			"run_id", runID.String(),
			"error", err,
		)
		_ = tx.Rollback(ctx)
		panicked = false
		return
	}

	// Commit the run insertion so it is visible to other queries.
	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit run insertion",
			"job_id", jobID,
			"error", err,
		)
		panicked = false
		return
	}

	// Add run_id to correlation context now that it is available.
	ctx = observability.WithCorrelation(ctx, slog.String("run_id", runID.String()))
	logger := observability.LogFromContext(ctx)

	// Determine timeout.
	timeoutMs := job.TimeoutMs
	if timeoutMs <= 0 {
		timeoutMs = d.cfg.DefaultTimeoutMs
	}
	timeout := time.Duration(timeoutMs) * time.Millisecond

	// Create context with timeout for the handler.
	jobCtx, cancel := context.WithTimeout(ctx, timeout)

	// Track in activeJobs for graceful shutdown.
	d.activeJobs.Store(jobID, &activeJob{
		cancel:    cancel,
		startTime: now,
	})

	// Create JobContext with extend channel.
	extendCh := make(chan time.Duration, 1)
	jCtx := NewJobContext(jobCtx, extendCh)

	// Start heartbeat goroutine.
	heartbeatDone := make(chan struct{})
	go d.heartbeatLoop(ctx, jobCtx, job, extendCh, cancel, heartbeatDone)

	// Execute the handler.
	result = handler.Execute(jCtx, job)
	panicked = false

	// Record job execution latency.
	duration := time.Since(startTime).Seconds()
	observability.JobLatency.WithLabelValues(job.TenantID.String(), handlerRef).Observe(duration)
	logger.Debug("job execution completed", "duration_s", duration, "handler_ref", handlerRef)

	// Stop heartbeat goroutine.
	cancel()
	<-heartbeatDone

	// Process the result.
	d.processResult(ctx, job, result, policy, &runID)
}

// heartbeatLoop sends periodic heartbeat updates while the handler runs.
// It also handles ExtendTimeout requests from the handler.
func (d *Dispatcher) heartbeatLoop(
	outerCtx context.Context,
	jobCtx context.Context,
	job *domain.Job,
	extendCh chan time.Duration,
	cancel context.CancelFunc,
	done chan struct{},
) {
	defer close(done)

	ticker := time.NewTicker(d.cfg.HeartbeatInterval)
	defer ticker.Stop()

	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	// Track deadline for extension support.
	// When we receive an extend request, we compute the new absolute deadline
	// from now + extension, and use a timer to detect when it would expire.
	// Note: we cannot actually extend context.WithTimeout, but we restart
	// the cancel timer approach. For simplicity in Phase 5, ExtendTimeout
	// just resets the heartbeat-based detection. The context deadline is the
	// hard wall-clock limit; extend requests are a hint that the handler is
	// still making progress.

	for {
		select {
		case <-ticker.C:
			// Best-effort heartbeat update.
			if err := d.jobStore.UpdateHeartbeat(outerCtx, jobID, scheduleID); err != nil {
				d.logger.Warn("heartbeat update failed",
					"job_id", jobID,
					"error", err,
				)
			}
		case ext := <-extendCh:
			// Handler requested more time. Log it as informational.
			// In Phase 5 with in-process handlers, the context.WithTimeout
			// is the authoritative deadline. ExtendTimeout is logged for
			// observability and will be fully supported in Phase 7.
			d.logger.Info("handler requested timeout extension",
				"job_id", jobID,
				"extension", ext,
			)
		case <-jobCtx.Done():
			return
		}
	}
}

// processResult handles the outcome of a handler execution.
func (d *Dispatcher) processResult(ctx context.Context, job *domain.Job, result Result, policy RetryPolicy, runID *ulid.ULID) {
	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	if result.Err == nil {
		// Success path.
		d.handleSuccess(ctx, job, runID)
		return
	}

	// Failure path.
	d.logger.Warn("handler returned error",
		"job_id", jobID,
		"error", result.Err,
		"code", result.Code,
		"retryable", result.Retryable,
	)

	// Determine attempt count.
	runs, err := d.runStore.ListByJobID(ctx, jobID, scheduleID)
	if err != nil {
		d.logger.Error("failed to list runs for retry decision",
			"job_id", jobID,
			"error", err,
		)
		return
	}
	attempt := len(runs)

	// Evaluate retry policy.
	shouldRetry, deadLetterReason := ShouldRetry(policy, attempt, job.CreatedAt, time.Now().UTC(), result)

	if shouldRetry {
		d.handleRetry(ctx, job, result, policy, attempt, runID)
	} else {
		d.handleDeadLetter(ctx, job, result, runs, deadLetterReason, runID)
	}
}

// handleSuccess completes a job and its run.
func (d *Dispatcher) handleSuccess(ctx context.Context, job *domain.Job, runID *ulid.ULID) {
	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	tx, err := d.txPool.Begin(ctx)
	if err != nil {
		d.logger.Error("failed to begin success transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Complete the run.
	if runID != nil {
		if err := d.runStore.CompleteRun(ctx, tx, runID.String(), scheduleID, nil); err != nil {
			d.logger.Error("failed to complete run",
				"job_id", jobID,
				"run_id", runID.String(),
				"error", err,
			)
			return
		}
	}

	// Complete the job.
	if err := d.jobStore.CompleteJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to complete job",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit success transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Decrement queue depth on job completion.
	if d.depthTracker != nil {
		d.depthTracker.Dec(job.TenantID.String())
	} else {
		observability.QueueDepth.WithLabelValues(job.TenantID.String()).Dec()
	}

	// Notify DAG resolver of successful completion.
	if d.completionHook != nil {
		if err := d.completionHook.OnJobCompleted(ctx, jobID, scheduleID, job.TenantID.String(), domain.JobStateSucceeded); err != nil {
			d.logger.Error("completion hook failed",
				"job_id", jobID,
				"error", err,
			)
			// Non-fatal: job already committed as succeeded.
			// Downstream resolution will be picked up by timeout sweep as fallback.
		}
	}

	d.logger.Info("job completed successfully",
		"job_id", jobID,
	)
}

// handleRetry transitions a failed job back to queued for retry.
func (d *Dispatcher) handleRetry(ctx context.Context, job *domain.Job, result Result, policy RetryPolicy, attempt int, runID *ulid.ULID) {
	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	// Compute retry delay.
	baseDelay := time.Duration(policy.BaseDelayMs) * time.Millisecond
	maxDelay := time.Duration(policy.MaxDelayMs) * time.Millisecond
	delay := ComputeRetryDelay(attempt-1, baseDelay, maxDelay)
	retryAt := time.Now().UTC().Add(delay)

	tx, err := d.txPool.Begin(ctx)
	if err != nil {
		d.logger.Error("failed to begin retry transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Fail the run with retry info.
	if runID != nil {
		errMsg := result.Err.Error()
		if err := d.runStore.FailRun(ctx, tx, runID.String(), scheduleID, errMsg, &result.Code, &retryAt); err != nil {
			d.logger.Error("failed to fail run for retry",
				"job_id", jobID,
				"error", err,
			)
			return
		}
	}

	// Fail the job (running -> failed).
	if err := d.jobStore.FailJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to transition job to failed for retry",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Retry the job (failed -> queued with retry_at).
	if err := d.jobStore.RetryJob(ctx, tx, jobID, scheduleID, retryAt); err != nil {
		d.logger.Error("failed to retry job",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit retry transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Increment retry counter.
	observability.RetryTotal.WithLabelValues(job.TenantID.String()).Inc()

	d.logger.Info("job scheduled for retry",
		"job_id", jobID,
		"attempt", attempt,
		"retry_at", retryAt,
		"delay", delay,
	)
}

// handleDeadLetter transitions a failed job to dead_lettered with full execution history.
func (d *Dispatcher) handleDeadLetter(ctx context.Context, job *domain.Job, result Result, runs []*domain.Run, reason string, runID *ulid.ULID) {
	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	tx, err := d.txPool.Begin(ctx)
	if err != nil {
		d.logger.Error("failed to begin dead-letter transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Fail the current run.
	if runID != nil {
		errMsg := result.Err.Error()
		if err := d.runStore.FailRun(ctx, tx, runID.String(), scheduleID, errMsg, &result.Code, nil); err != nil {
			d.logger.Error("failed to fail run for dead-letter",
				"job_id", jobID,
				"error", err,
			)
			return
		}
	}

	// Fail the job (running -> failed).
	if err := d.jobStore.FailJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to transition job to failed for dead-letter",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Dead-letter the job (failed -> dead_lettered).
	if err := d.jobStore.DeadLetterJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to dead-letter job",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Build dead-letter metadata from all runs (including this one).
	metadata := d.buildDeadLetterMetadata(runs, result)

	// Create dead-letter entry.
	finalError := result.Err.Error()
	dl := &domain.DeadLetter{
		ID:           domain.NewID(),
		TenantID:     job.TenantID,
		JobID:        job.ID,
		ScheduleID:   job.ScheduleID,
		FinalError:   &finalError,
		FinalState:   string(domain.JobStateFailed),
		AttemptCount: len(runs),
		Metadata:     metadata,
		CreatedAt:    time.Now().UTC(),
	}

	if err := d.deadLetterStore.InsertInTx(ctx, tx, dl); err != nil {
		d.logger.Error("failed to insert dead-letter entry",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit dead-letter transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Decrement queue depth on dead-letter (terminal state).
	if d.depthTracker != nil {
		d.depthTracker.Dec(job.TenantID.String())
	} else {
		observability.QueueDepth.WithLabelValues(job.TenantID.String()).Dec()
	}

	// Notify DAG resolver of dead-letter completion.
	if d.completionHook != nil {
		if err := d.completionHook.OnJobCompleted(ctx, jobID, scheduleID, job.TenantID.String(), domain.JobStateDeadLettered); err != nil {
			d.logger.Error("completion hook failed on dead-letter",
				"job_id", jobID,
				"error", err,
			)
		}
	}

	d.logger.Warn("job dead-lettered",
		"job_id", jobID,
		"reason", reason,
		"attempts", len(runs),
	)
}

// buildDeadLetterMetadata builds the metadata JSON from all run attempts.
// Per CONTEXT.md: "Full history captured -- original job payload, all run attempts
// with individual errors, timestamps, executor info, retry policy applied."
func (d *Dispatcher) buildDeadLetterMetadata(runs []*domain.Run, currentResult Result) json.RawMessage {
	type runAttempt struct {
		RunID     string  `json:"run_id"`
		Attempt   int     `json:"attempt"`
		State     string  `json:"state"`
		StartedAt string  `json:"started_at"`
		EndedAt   *string `json:"ended_at,omitempty"`
		Error     *string `json:"error,omitempty"`
		Code      *string `json:"result_code,omitempty"`
	}

	attempts := make([]runAttempt, 0, len(runs)+1)
	for _, run := range runs {
		ra := runAttempt{
			RunID:     run.ID.String(),
			Attempt:   run.Attempt,
			State:     string(run.State),
			StartedAt: run.StartedAt.Format(time.RFC3339),
		}
		if run.EndedAt != nil {
			s := run.EndedAt.Format(time.RFC3339)
			ra.EndedAt = &s
		}
		if run.Error != nil {
			ra.Error = run.Error
		}
		if run.ResultCode != nil {
			ra.Code = run.ResultCode
		}
		attempts = append(attempts, ra)
	}

	// Add the current (final) result as the latest attempt entry if it isn't
	// already captured in runs (it may not be, since we fail the run in the
	// same transaction).
	if currentResult.Err != nil {
		errStr := currentResult.Err.Error()
		finalAttempt := runAttempt{
			Attempt:   len(runs) + 1,
			State:     "aborted",
			StartedAt: time.Now().UTC().Format(time.RFC3339),
			Error:     &errStr,
		}
		if currentResult.Code != "" {
			finalAttempt.Code = &currentResult.Code
		}
		// Only add if not duplicating the last run.
		if len(runs) == 0 || runs[len(runs)-1].Attempt != finalAttempt.Attempt {
			attempts = append(attempts, finalAttempt)
		}
	}

	type deadLetterMeta struct {
		Attempts []runAttempt `json:"attempts"`
	}

	data, err := json.Marshal(deadLetterMeta{Attempts: attempts})
	if err != nil {
		d.logger.Error("failed to marshal dead-letter metadata", "error", err)
		return json.RawMessage(`{"error":"failed to marshal metadata"}`)
	}
	return data
}

// failJobNoHandler fails a job that has no registered handler.
// This handles the "no executor available = immediate failure" requirement.
func (d *Dispatcher) failJobNoHandler(ctx context.Context, job *domain.Job) {
	jobID := job.ID.String()
	scheduleID := job.ScheduleID.String()

	tx, err := d.txPool.Begin(ctx)
	if err != nil {
		d.logger.Error("failed to begin no-handler failure transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Fail the job.
	if err := d.jobStore.FailJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to fail job with no handler",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Dead-letter immediately since there is no handler to retry with.
	if err := d.jobStore.DeadLetterJob(ctx, tx, jobID, scheduleID); err != nil {
		d.logger.Error("failed to dead-letter job with no handler",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	// Create dead-letter entry.
	finalError := "no handler registered"
	dl := &domain.DeadLetter{
		ID:           domain.NewID(),
		TenantID:     job.TenantID,
		JobID:        job.ID,
		ScheduleID:   job.ScheduleID,
		FinalError:   &finalError,
		FinalState:   string(domain.JobStateFailed),
		AttemptCount: 0,
		Metadata:     json.RawMessage(`{"reason":"no handler registered"}`),
		CreatedAt:    time.Now().UTC(),
	}

	if err := d.deadLetterStore.InsertInTx(ctx, tx, dl); err != nil {
		d.logger.Error("failed to insert dead-letter entry for no-handler",
			"job_id", jobID,
			"error", err,
		)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit no-handler failure transaction",
			"job_id", jobID,
			"error", err,
		)
		return
	}
}

// Stop gracefully shuts down the Dispatcher. Cancels all active job contexts
// and waits for in-flight goroutines to complete within the context deadline.
func (d *Dispatcher) Stop(ctx context.Context) {
	// Cancel all active job contexts.
	d.activeJobs.Range(func(key, value interface{}) bool {
		if aj, ok := value.(*activeJob); ok {
			aj.cancel()
		}
		return true
	})

	// Wait for all goroutines with context deadline.
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		d.logger.Info("dispatcher stopped gracefully")
	case <-ctx.Done():
		d.logger.Warn("dispatcher stop timed out, some jobs may not have finished")
	}
}
