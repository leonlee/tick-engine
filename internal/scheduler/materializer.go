package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tickengine/tick-engine/internal/backpressure"
	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/observability"
	"github.com/tickengine/tick-engine/internal/partition"
	"github.com/tickengine/tick-engine/internal/repository"
)

// PartitionOwner provides partition ownership info to the materializer.
type PartitionOwner interface {
	OwnedPartitions() []partition.OwnedPartition
	FencingToken(partitionID int) (int64, bool)
	OnStaleToken(partitionID int)
}

// ScheduleQuerier queries due schedules for materialization.
type ScheduleQuerier interface {
	QueryDueSchedules(ctx context.Context, partitionID int, now time.Time, batchSize int) ([]*repository.DueSchedule, error)
}

// OccurrenceWriter inserts occurrences and advances checkpoints.
// All write methods accept a fencingToken parameter for SQL-level fencing
// against partition_leases, preventing stale-node split-brain writes.
type OccurrenceWriter interface {
	InsertInTx(ctx context.Context, tx pgx.Tx, occ *domain.Occurrence, fencingToken int64) (bool, error)
	AdvanceCheckpointInTx(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int,
		lastFireTime time.Time, nextFireTime *time.Time, materializedAt time.Time, fencingToken int64) error
}

// JobWriter inserts jobs for materialized occurrences.
type JobWriter interface {
	InsertInTx(ctx context.Context, tx pgx.Tx, job *domain.Job) (bool, error)
}

// TxBeginner abstracts transaction creation for testability.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// JobDispatcher is called after job creation to hand off to the execution engine.
// Per CONTEXT.md: "Direct handoff from materializer."
// The Dispatch call is non-blocking; the Dispatcher runs execution in a goroutine.
// HandlerRef and RetryConfig are passed from the ScheduleDefinition so the
// Dispatcher has them without needing a schedule lookup.
type JobDispatcher interface {
	Dispatch(ctx context.Context, job *domain.Job, handlerRef string, retryConfig json.RawMessage)
}

// PromoterNotifier notifies the wheel system that new jobs have been created
// for the given partitions. Called by the materializer after committing jobs
// to DB. The wheel's promoter loads new jobs into the memory wheel for dispatch.
type PromoterNotifier interface {
	NotifyPromotion(partitionIDs []int)
}

// MaterializerConfig configures the materializer service.
type MaterializerConfig struct {
	TickSize         time.Duration // From SchedulerConfig.TickSize (default 1s)
	BatchSize        int           // From SchedulerConfig.BatchSize (default 100)
	DefaultGraceMs   int64         // From SchedulerConfig.MisfireGraceMs (default 60000)
	MaxCatchupWindow time.Duration // Default 24h -- max window for catch-up scanning
}

// Materializer is the core runtime service that transforms schedule
// definitions into jobs. It runs a ticker-driven loop processing all
// partitions owned by this node, materializing occurrences, and creating
// jobs with at-least-once delivery semantics.
type Materializer struct {
	cfg          MaterializerConfig
	owner        PartitionOwner
	querier      ScheduleQuerier
	occWriter    OccurrenceWriter
	jobWriter    JobWriter
	txPool       TxBeginner
	dispatcher   JobDispatcher                  // Optional: nil-safe for backward compatibility in tests
	notifier     PromoterNotifier               // Optional: nil-safe. Phase 7+: jobs flow through wheel.
	bpChecker    backpressure.QueueDepthChecker  // Optional: nil = no backpressure
	depthTracker *backpressure.QueueDepthTracker // Optional: nil = use direct gauge (backward compat)
	logger       *slog.Logger
	stopCh       chan struct{}
	doneCh       chan struct{}
}

// NewMaterializer creates a new Materializer service.
// The dispatcher parameter is optional: if nil, jobs are created but not dispatched
// (preserving backward compatibility for tests).
// The notifier parameter is optional: if non-nil, the materializer notifies the
// wheel system after job creation instead of dispatching directly (Phase 7+).
// The bpChecker parameter is optional: if non-nil, the materializer checks
// backpressure before creating jobs and suppresses materialization when active.
// The depthTracker parameter is optional: if non-nil, QueueDepth updates are
// routed through the tracker instead of the direct Prometheus gauge.
func NewMaterializer(
	cfg MaterializerConfig,
	owner PartitionOwner,
	querier ScheduleQuerier,
	occWriter OccurrenceWriter,
	jobWriter JobWriter,
	txPool TxBeginner,
	dispatcher JobDispatcher,
	notifier PromoterNotifier,
	bpChecker backpressure.QueueDepthChecker,
	depthTracker *backpressure.QueueDepthTracker,
	logger *slog.Logger,
) *Materializer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Materializer{
		cfg:          cfg,
		owner:        owner,
		querier:      querier,
		occWriter:    occWriter,
		jobWriter:    jobWriter,
		txPool:       txPool,
		dispatcher:   dispatcher,
		notifier:     notifier,
		bpChecker:    bpChecker,
		depthTracker: depthTracker,
		logger:       logger,
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
}

// Run starts the ticker-driven materialization loop. It blocks until
// the context is cancelled or Stop is called.
func (m *Materializer) Run(ctx context.Context) error {
	defer close(m.doneCh)

	ticker := time.NewTicker(m.cfg.TickSize)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.stopCh:
			return nil
		case <-ticker.C:
			m.tick(ctx)
		}
	}
}

// Stop signals the materializer to stop and waits for the loop to exit.
func (m *Materializer) Stop() {
	close(m.stopCh)
	<-m.doneCh
}

// tick processes all owned partitions for this tick cycle.
func (m *Materializer) tick(ctx context.Context) {
	// Capture now once for consistency within this tick.
	now := time.Now().UTC()

	partitions := m.owner.OwnedPartitions()
	for _, p := range partitions {
		if err := m.processPartition(ctx, p.PartitionID, now); err != nil {
			m.logger.Error("partition processing error",
				"partition_id", p.PartitionID,
				"error", err,
			)
		}
	}
}

// processPartition queries and processes due schedules for a partition.
func (m *Materializer) processPartition(ctx context.Context, partitionID int, now time.Time) error {
	// Check fencing token: if not owned, skip.
	fencingToken, ok := m.owner.FencingToken(partitionID)
	if !ok {
		return nil
	}

	schedules, err := m.querier.QueryDueSchedules(ctx, partitionID, now, m.cfg.BatchSize)
	if err != nil {
		return fmt.Errorf("query due schedules for partition %d: %w", partitionID, err)
	}

	for _, due := range schedules {
		if err := m.processSchedule(ctx, due.Definition, due.State, now, fencingToken); err != nil {
			m.logger.Error("schedule processing error",
				"schedule_id", due.Definition.ID.String(),
				"partition_id", partitionID,
				"error", err,
			)
			// Continue to next schedule.
		}
	}

	return nil
}

// processSchedule computes occurrences, applies misfire policy, and
// creates occurrence+job records atomically in a single transaction.
// The fencingToken is passed through to all write operations for SQL-level
// fencing against partition_leases.
func (m *Materializer) processSchedule(
	ctx context.Context,
	def *domain.ScheduleDefinition,
	state *domain.ScheduleState,
	now time.Time,
	fencingToken int64,
) error {
	// Enrich context with correlation fields for structured logging.
	ctx = observability.WithCorrelation(ctx,
		slog.String("tenant_id", def.TenantID.String()),
		slog.String("schedule_id", def.ID.String()),
		slog.String("component", "materializer"),
		slog.Int("partition_id", def.PartitionID),
	)
	logger := observability.LogFromContext(ctx)

	// Compute occurrences between last checkpoint and now.
	occurrences := ComputeOccurrences(def, state, now, m.cfg.MaxCatchupWindow)
	if len(occurrences) == 0 {
		return nil
	}

	// Backpressure check: suppress materialization if tenant or global ceiling exceeded.
	if m.bpChecker != nil {
		suppressed, depth := m.bpChecker.ShouldSuppress(def.TenantID.String())
		if suppressed {
			logger.Info("materialization suppressed by backpressure",
				"queue_depth", depth,
			)
			observability.BackpressureSuppressions.WithLabelValues(def.TenantID.String()).Inc()
			return nil // Skip this schedule; next tick re-evaluates
		}
	}

	// Determine grace window: per-schedule or global default.
	graceMs := m.cfg.DefaultGraceMs
	if def.GraceWindowMs != nil {
		graceMs = *def.GraceWindowMs
	}

	// Build allMissedTimes slice for misfire policy.
	allMissedTimes := make([]time.Time, len(occurrences))
	for i, occ := range occurrences {
		allMissedTimes[i] = occ.ScheduledTime
	}

	// Record DueLag for each occurrence and apply misfire policy.
	decisions := make([]MisfireDecision, len(occurrences))
	for i, occ := range occurrences {
		lag := time.Since(occ.ScheduledTime).Seconds()
		observability.DueLag.WithLabelValues(def.TenantID.String(), fmt.Sprintf("%d", def.PartitionID)).Set(lag)
		decisions[i] = ApplyMisfirePolicy(def.MisfirePolicy, graceMs, occ.ScheduledTime, now, allMissedTimes, i)
	}

	// Begin a single transaction for this schedule.
	tx, err := m.txPool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		// Rollback is no-op if already committed.
		_ = tx.Rollback(ctx)
	}()

	var lastFireTime time.Time
	var createdJobs []*domain.Job // Track jobs for post-commit dispatch
	for i, decision := range decisions {
		occ := m.buildOccurrence(def, decision, occurrences[i])

		// Insert occurrence (idempotent via dedupe_key, fenced via partition_leases).
		inserted, err := m.occWriter.InsertInTx(ctx, tx, occ, fencingToken)
		if err != nil {
			if errors.Is(err, partition.ErrStaleFencingToken) {
				m.handleStaleFencingToken(logger, err, def.PartitionID, fencingToken, "occurrence insert")
				return nil
			}
			return fmt.Errorf("insert occurrence: %w", err)
		}

		if !inserted {
			// Duplicate occurrence (already exists). Skip.
			m.logMisfireDecision(logger, decision)
			continue
		}

		// Record misfire metric if a misfire was detected (skip action).
		if decision.Action == ActionSkip {
			observability.MisfireTotal.WithLabelValues(def.TenantID.String(), decision.Policy, "skip").Inc()
		}

		// If action is fire, create a job.
		if decision.Action == ActionFire {
			job := m.buildJob(def, occ)
			if _, err := m.jobWriter.InsertInTx(ctx, tx, job); err != nil {
				return fmt.Errorf("insert job: %w", err)
			}
			createdJobs = append(createdJobs, job)
			if m.depthTracker != nil {
				m.depthTracker.Inc(def.TenantID.String())
			} else {
				observability.QueueDepth.WithLabelValues(def.TenantID.String()).Inc()
			}
		}

		// Log misfire decision.
		m.logMisfireDecision(logger, decision)

		lastFireTime = decision.ScheduledTime
	}

	// If no occurrences were processed (all empty decisions), use the last
	// scheduled time.
	if lastFireTime.IsZero() && len(decisions) > 0 {
		lastFireTime = decisions[len(decisions)-1].ScheduledTime
	}

	// Compute next_fire_time for the checkpoint.
	nextFireTime := m.computeNextFireTime(def, state, now)

	// Handle one-time schedule completion.
	if def.Type == "one_time" {
		nextFireTime = nil
		// Archive the schedule within the transaction (fenced).
		if err := m.archiveScheduleInTx(ctx, tx, def.ID.String(), def.PartitionID, fencingToken); err != nil {
			if errors.Is(err, partition.ErrStaleFencingToken) {
				m.handleStaleFencingToken(logger, err, def.PartitionID, fencingToken, "archive one-time schedule")
				return nil
			}
			return fmt.Errorf("archive one-time schedule: %w", err)
		}
	}

	// Handle ends_at: if next_fire_time is past end time, archive.
	if def.EndAt != nil && nextFireTime != nil && nextFireTime.After(*def.EndAt) {
		nextFireTime = nil
		if err := m.archiveScheduleInTx(ctx, tx, def.ID.String(), def.PartitionID, fencingToken); err != nil {
			if errors.Is(err, partition.ErrStaleFencingToken) {
				m.handleStaleFencingToken(logger, err, def.PartitionID, fencingToken, "archive ended schedule")
				return nil
			}
			return fmt.Errorf("archive ended schedule: %w", err)
		}
	}

	// Handle ends_at: if end time is already passed and no next fire time, archive.
	if def.EndAt != nil && nextFireTime == nil && def.Type != "one_time" {
		if err := m.archiveScheduleInTx(ctx, tx, def.ID.String(), def.PartitionID, fencingToken); err != nil {
			if errors.Is(err, partition.ErrStaleFencingToken) {
				m.handleStaleFencingToken(logger, err, def.PartitionID, fencingToken, "archive ended schedule (no next fire)")
				return nil
			}
			return fmt.Errorf("archive ended schedule: %w", err)
		}
	}

	// Advance checkpoint (fenced via JOIN on partition_leases).
	if err := m.occWriter.AdvanceCheckpointInTx(ctx, tx, def.ID.String(), def.PartitionID,
		lastFireTime, nextFireTime, now, fencingToken); err != nil {
		if errors.Is(err, partition.ErrStaleFencingToken) {
			m.handleStaleFencingToken(logger, err, def.PartitionID, fencingToken, "checkpoint advance")
			return nil
		}
		return fmt.Errorf("advance checkpoint: %w", err)
	}

	// Commit transaction.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	// AFTER commit: notify promoter OR dispatch directly (backward compat).
	if m.notifier != nil {
		// Phase 7: Jobs flow through wheel for dispatch.
		// Materializer creates jobs in DB; promoter loads them into wheel.
		m.notifier.NotifyPromotion([]int{def.PartitionID})
	} else if m.dispatcher != nil {
		// Pre-Phase 7 path: direct handoff from materializer.
		for _, job := range createdJobs {
			m.dispatcher.Dispatch(ctx, job, def.HandlerRef, def.RetryConfig)
		}
	}

	return nil
}

// buildOccurrence creates a domain.Occurrence from a misfire decision.
func (m *Materializer) buildOccurrence(
	def *domain.ScheduleDefinition,
	decision MisfireDecision,
	result OccurrenceResult,
) *domain.Occurrence {
	occState := m.occurrenceStateFromDecision(decision)

	return &domain.Occurrence{
		ID:            domain.NewID(),
		ScheduleID:    def.ID,
		TenantID:      def.TenantID,
		ScheduledTime: result.ScheduledTime,
		Generation:    1,
		State:         occState,
		DedupeKey:     repository.DedupeKey(def.ID, decision.ScheduledTime),
		PartitionID:   def.PartitionID,
		Version:       1,
		CreatedAt:     time.Now().UTC(),
	}
}

// occurrenceStateFromDecision maps a misfire decision to the occurrence state.
func (m *Materializer) occurrenceStateFromDecision(decision MisfireDecision) domain.State {
	if decision.Action == ActionFire {
		switch decision.Policy {
		case "catch_up":
			return domain.OccurrenceStateCaughtUp
		default:
			return domain.OccurrenceStateFired
		}
	}

	// ActionSkip
	switch decision.Policy {
	case "clamp":
		return domain.OccurrenceStateClamped
	default:
		return domain.OccurrenceStateSkippedMisfire
	}
}

// buildJob creates a domain.Job for a fired occurrence.
func (m *Materializer) buildJob(def *domain.ScheduleDefinition, occ *domain.Occurrence) *domain.Job {
	return &domain.Job{
		ID:             domain.NewID(),
		TenantID:       def.TenantID,
		ScheduleID:     def.ID,
		OccurrenceID:   occ.ID,
		ScheduledTime:  occ.ScheduledTime,
		Priority:       0,
		PartitionKey:   fmt.Sprintf("schedule:%s", def.ID.String()),
		HandlerRef:     def.HandlerRef,
		State:          domain.JobStateQueued,
		Payload:        def.PayloadTemplate,
		TimeoutMs:      def.TimeoutMs,
		IdempotencyKey: repository.JobIdempotencyKey(def.ID, occ.ID),
		PartitionID:    def.PartitionID,
		Version:        1,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}
}

// computeNextFireTime computes the next fire time after now for checkpoint advancement.
func (m *Materializer) computeNextFireTime(
	def *domain.ScheduleDefinition,
	state *domain.ScheduleState,
	now time.Time,
) *time.Time {
	// Use a temporary state with now as last fire time to compute next.
	tempState := &domain.ScheduleState{
		ScheduleID:  state.ScheduleID,
		TenantID:    state.TenantID,
		PartitionID: state.PartitionID,
		State:       state.State,
		Version:     state.Version,
	}
	tempState.LastFireTime = &now

	nextOccs := ComputeOccurrences(def, tempState, now.Add(m.cfg.MaxCatchupWindow), m.cfg.MaxCatchupWindow)
	if len(nextOccs) > 0 {
		t := nextOccs[0].ScheduledTime
		return &t
	}

	return nil
}

// archiveScheduleInTx transitions a schedule to archived state within a transaction.
// Uses a JOIN against partition_leases for SQL-level fencing.
// Returns partition.ErrStaleFencingToken if the token is stale.
func (m *Materializer) archiveScheduleInTx(ctx context.Context, tx pgx.Tx, scheduleID string, partitionID int, fencingToken int64) error {
	tag, err := tx.Exec(ctx, `
		UPDATE schedule_states ss
		SET state = 'archived', next_fire_time = NULL, updated_at = NOW()
		FROM partition_leases pl
		WHERE ss.schedule_id = $1 AND ss.partition_id = $2
		  AND pl.partition_id = $2 AND pl.fencing_token = $3`,
		scheduleID, partitionID, fencingToken,
	)
	if err != nil {
		return fmt.Errorf("archive schedule state: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var currentToken int64
		tokenErr := tx.QueryRow(ctx,
			`SELECT fencing_token FROM partition_leases WHERE partition_id = $1`,
			partitionID,
		).Scan(&currentToken)
		if tokenErr != nil {
			return partition.ErrStaleFencingToken
		}
		return &repository.StaleFencingTokenError{CurrentToken: currentToken}
	}
	return nil
}

// handleStaleFencingToken logs a WARN with both token values, emits metric, and notifies owner.
func (m *Materializer) handleStaleFencingToken(logger *slog.Logger, err error, partitionID int, fencingToken int64, context string) {
	var currentTokenStr string
	var staleErr *repository.StaleFencingTokenError
	if errors.As(err, &staleErr) {
		currentTokenStr = fmt.Sprintf("%d", staleErr.CurrentToken)
	} else {
		currentTokenStr = "unknown"
	}
	logger.Warn("stale fencing token detected, skipping partition",
		"partition_id", partitionID,
		"stale_token", fencingToken,
		"current_token", currentTokenStr,
		"context", context,
	)
	observability.FencingStaleWrites.WithLabelValues(fmt.Sprintf("%d", partitionID)).Inc()
	m.owner.OnStaleToken(partitionID)
}

// logMisfireDecision logs a structured misfire decision per CONTEXT.md requirement.
// Uses the context-enriched logger which already carries tenant_id, schedule_id, etc.
func (m *Materializer) logMisfireDecision(logger *slog.Logger, decision MisfireDecision) {
	action := "fire"
	if decision.Action == ActionSkip {
		action = "skip"
	}

	if decision.Action == ActionSkip {
		logger.Warn("misfire decision",
			"scheduled_time", decision.ScheduledTime,
			"policy_applied", decision.Policy,
			"action_taken", action,
		)
	} else {
		logger.Debug("misfire decision",
			"scheduled_time", decision.ScheduledTime,
			"policy_applied", decision.Policy,
			"action_taken", action,
		)
	}
}
