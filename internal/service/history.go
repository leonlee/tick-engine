package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/tickengine/tick-engine/internal/domain"
	"github.com/tickengine/tick-engine/internal/repository"
)

// JobDetailResponse contains a job with its full run history.
// Used by HIST-02 to provide a composite view for debugging.
type JobDetailResponse struct {
	Job  *domain.Job   `json:"job"`
	Runs []*domain.Run `json:"runs"`
}

// HistoryService orchestrates job history queries with tenant isolation.
// Follows the DeadLetterService pattern.
type HistoryService struct {
	historyRepo repository.HistoryRepository
	runRepo     repository.RunRepository
	logger      *slog.Logger
}

// NewHistoryService creates a new HistoryService with all required dependencies.
func NewHistoryService(
	historyRepo repository.HistoryRepository,
	runRepo repository.RunRepository,
	logger *slog.Logger,
) *HistoryService {
	if logger == nil {
		logger = slog.Default()
	}
	return &HistoryService{
		historyRepo: historyRepo,
		runRepo:     runRepo,
		logger:      logger,
	}
}

// ListJobHistory returns paginated job history matching the provided filters.
// Delegates to the repository layer; filters are validated at handler/repository level.
func (s *HistoryService) ListJobHistory(ctx context.Context, tenantID string, filters repository.JobHistoryFilters) (*repository.JobHistoryResult, error) {
	result, err := s.historyRepo.ListJobs(ctx, tenantID, filters)
	if err != nil {
		return nil, fmt.Errorf("list job history: %w", err)
	}
	return result, nil
}

// GetJobDetail returns a job with its full run history in a composite response.
// Step 1: Fetch job (with tenant isolation), Step 2: Fetch all runs for that job.
func (s *HistoryService) GetJobDetail(ctx context.Context, tenantID, jobID, scheduleID string) (*JobDetailResponse, error) {
	// Fetch job via repository.
	job, err := s.historyRepo.GetJobByID(ctx, tenantID, jobID, scheduleID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, &NotFoundError{Entity: "job", ID: jobID}
		}
		return nil, fmt.Errorf("get job: %w", err)
	}

	// Fetch all runs for this job.
	runs, err := s.runRepo.ListByJobID(ctx, jobID, scheduleID)
	if err != nil {
		return nil, fmt.Errorf("list runs for job: %w", err)
	}

	return &JobDetailResponse{Job: job, Runs: runs}, nil
}
