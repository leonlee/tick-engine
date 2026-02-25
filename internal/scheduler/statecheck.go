package scheduler

import "context"

// ScheduleStateChecker verifies a schedule is still in active state before
// dispatch. Per CONTEXT.md: mandatory per-job dispatch-time re-check (not
// batched) to catch paused/cancelled schedules that were already promoted
// into the wheel.
//
// Implemented by repository.PromotionRepository.
type ScheduleStateChecker interface {
	IsScheduleActive(ctx context.Context, scheduleID string) (bool, error)
}

// JobSkipper transitions a queued job to 'skipped' state in the database.
// Per CONTEXT.md: "Promoted jobs from paused/cancelled schedules marked as
// 'skipped' in DB (queryable, not silently dropped)."
//
// Implemented by repository.PromotionRepository.
type JobSkipper interface {
	SkipJob(ctx context.Context, jobID, scheduleID string) error
}
