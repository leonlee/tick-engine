package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// TxBeginner abstracts transaction creation for testability.
type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// DeadLetterService orchestrates dead-letter query, replay, and bulk replay operations
// with tenant isolation. Follows the ScheduleService pattern.
type DeadLetterService struct {
	deadLetterRepo repository.DeadLetterRepository
	jobRepo        repository.JobRepository
	scheduleRepo   repository.ScheduleRepository
	pool           TxBeginner
	logger         *slog.Logger
}

// NewDeadLetterService creates a new DeadLetterService with all required dependencies.
func NewDeadLetterService(
	deadLetterRepo repository.DeadLetterRepository,
	jobRepo repository.JobRepository,
	scheduleRepo repository.ScheduleRepository,
	pool TxBeginner,
	logger *slog.Logger,
) *DeadLetterService {
	if logger == nil {
		logger = slog.Default()
	}
	return &DeadLetterService{
		deadLetterRepo: deadLetterRepo,
		jobRepo:        jobRepo,
		scheduleRepo:   scheduleRepo,
		pool:           pool,
		logger:         logger,
	}
}

// GetByID retrieves a single dead-letter entry by ID, scoped to tenant for isolation.
func (s *DeadLetterService) GetByID(ctx context.Context, deadLetterID, tenantID string) (*domain.DeadLetter, error) {
	dl, err := s.deadLetterRepo.GetByID(ctx, deadLetterID, tenantID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "dead-letter", ID: deadLetterID}
		}
		return nil, fmt.Errorf("get dead-letter: %w", err)
	}
	return dl, nil
}

// List retrieves dead-letter entries for a tenant with optional filters and pagination.
func (s *DeadLetterService) List(ctx context.Context, tenantID string, filters repository.DeadLetterFilters) ([]*domain.DeadLetter, int, error) {
	entries, total, err := s.deadLetterRepo.ListForTenant(ctx, tenantID, filters)
	if err != nil {
		return nil, 0, fmt.Errorf("list dead-letters: %w", err)
	}
	return entries, total, nil
}

// Replay replays a single dead-letter entry by creating a new job with a fresh
// idempotency key. Per CONTEXT.md: "New idempotency key on replay."
func (s *DeadLetterService) Replay(ctx context.Context, deadLetterID, tenantID string) (*domain.Job, error) {
	// 1. Fetch the dead-letter entry (verify tenant ownership).
	dl, err := s.deadLetterRepo.GetByID(ctx, deadLetterID, tenantID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "dead-letter", ID: deadLetterID}
		}
		return nil, fmt.Errorf("get dead-letter for replay: %w", err)
	}

	// 2. Fetch the original schedule definition for handler_ref, timeout, retry config, partition_id.
	def, _, err := s.scheduleRepo.GetByID(ctx, dl.TenantID, dl.ScheduleID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "schedule", ID: dl.ScheduleID.String()}
		}
		return nil, fmt.Errorf("get schedule for replay: %w", err)
	}

	// 3. Create a new Job with fresh ULID and fresh idempotency key.
	now := time.Now().UTC()
	newJobID := domain.NewID()
	newJob := &domain.Job{
		ID:             newJobID,
		TenantID:       dl.TenantID,
		ScheduleID:     dl.ScheduleID,
		OccurrenceID:   dl.JobID, // Reference original job as occurrence source
		ScheduledTime:  now,
		Priority:       0,
		PartitionKey:   fmt.Sprintf("schedule:%s", dl.ScheduleID.String()),
		HandlerRef:     def.HandlerRef,
		State:          domain.JobStateQueued,
		Payload:        def.PayloadTemplate,
		TimeoutMs:      def.TimeoutMs,
		IdempotencyKey: fmt.Sprintf("replay:%s:%s", deadLetterID, newJobID.String()),
		PartitionID:    def.PartitionID,
		Version:        1,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	// 4. Begin transaction: insert job + update dead-letter record.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin replay transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := s.deadLetterRepo.ReplayInTx(ctx, tx, deadLetterID, tenantID, newJob); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "dead-letter", ID: deadLetterID}
		}
		return nil, fmt.Errorf("replay dead-letter: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit replay transaction: %w", err)
	}

	s.logger.Info("dead-letter replayed",
		"dead_letter_id", deadLetterID,
		"new_job_id", newJobID.String(),
	)

	return newJob, nil
}

// BulkReplayFilters defines filters for bulk replay operations.
type BulkReplayFilters struct {
	ScheduleID *string
	Since      *time.Time
	Until      *time.Time
	Limit      int // max 1000 per batch
}

// BulkReplay replays multiple dead-letter entries matching filters.
// Per CONTEXT.md: "Both individual and bulk replay."
// Returns count of replayed entries.
func (s *DeadLetterService) BulkReplay(ctx context.Context, tenantID string, filters BulkReplayFilters) (int, error) {
	// Validate and bound the limit.
	limit := filters.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	// 1. Fetch matching dead-letter entries.
	dlFilters := repository.DeadLetterFilters{
		ScheduleID: filters.ScheduleID,
		Since:      filters.Since,
		Until:      filters.Until,
		Limit:      limit,
		Offset:     0,
	}

	entries, _, err := s.deadLetterRepo.ListForTenant(ctx, tenantID, dlFilters)
	if err != nil {
		return 0, fmt.Errorf("list dead-letters for bulk replay: %w", err)
	}

	if len(entries) == 0 {
		return 0, nil
	}

	// 2. Replay each entry in its own transaction.
	replayed := 0
	for _, dl := range entries {
		// Fetch schedule definition for this entry.
		def, _, err := s.scheduleRepo.GetByID(ctx, dl.TenantID, dl.ScheduleID)
		if err != nil {
			s.logger.Warn("skipping bulk replay: schedule not found",
				"dead_letter_id", dl.ID.String(),
				"schedule_id", dl.ScheduleID.String(),
				"error", err,
			)
			continue
		}

		// Create new job.
		now := time.Now().UTC()
		newJobID := domain.NewID()
		newJob := &domain.Job{
			ID:             newJobID,
			TenantID:       dl.TenantID,
			ScheduleID:     dl.ScheduleID,
			OccurrenceID:   dl.JobID,
			ScheduledTime:  now,
			Priority:       0,
			PartitionKey:   fmt.Sprintf("schedule:%s", dl.ScheduleID.String()),
			HandlerRef:     def.HandlerRef,
			State:          domain.JobStateQueued,
			Payload:        def.PayloadTemplate,
			TimeoutMs:      def.TimeoutMs,
			IdempotencyKey: fmt.Sprintf("replay:%s:%s", dl.ID.String(), newJobID.String()),
			PartitionID:    def.PartitionID,
			Version:        1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			s.logger.Error("failed to begin bulk replay transaction",
				"dead_letter_id", dl.ID.String(),
				"error", err,
			)
			continue
		}

		if err := s.deadLetterRepo.ReplayInTx(ctx, tx, dl.ID.String(), tenantID, newJob); err != nil {
			_ = tx.Rollback(ctx)
			s.logger.Warn("failed to replay dead-letter in bulk",
				"dead_letter_id", dl.ID.String(),
				"error", err,
			)
			continue
		}

		if err := tx.Commit(ctx); err != nil {
			s.logger.Error("failed to commit bulk replay transaction",
				"dead_letter_id", dl.ID.String(),
				"error", err,
			)
			continue
		}

		replayed++
	}

	s.logger.Info("bulk replay complete",
		"tenant_id", tenantID,
		"total_matched", len(entries),
		"replayed", replayed,
	)

	return replayed, nil
}
