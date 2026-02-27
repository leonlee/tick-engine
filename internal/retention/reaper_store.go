// Package retention implements data retention purge operations for
// the tick-engine scheduler. The ReaperStore interface abstracts batched
// DELETE queries that the Reaper lifecycle (Plan 02) consumes.
package retention

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ReaperStore abstracts the database operations needed by the Reaper.
type ReaperStore interface {
	PurgeTerminalRuns(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	PurgeTerminalJobs(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	PurgeDeadLetters(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	PurgeAuditLog(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	PurgeOrphanedDependencies(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// PgReaperStore implements ReaperStore using PostgreSQL batched DELETEs.
type PgReaperStore struct {
	pool *pgxpool.Pool
}

// NewPgReaperStore creates a new PgReaperStore backed by the given connection pool.
func NewPgReaperStore(pool *pgxpool.Pool) *PgReaperStore {
	return &PgReaperStore{pool: pool}
}

// PurgeTerminalRuns deletes runs whose parent job is in a terminal state
// and older than cutoff. Runs must be purged before jobs to respect the
// FK constraint (runs -> jobs).
func (s *PgReaperStore) PurgeTerminalRuns(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM runs WHERE (run_id, schedule_id) IN (
			SELECT r.run_id, r.schedule_id FROM runs r
			INNER JOIN jobs j ON r.job_id = j.job_id AND r.schedule_id = j.schedule_id
			WHERE j.state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
			AND j.updated_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// PurgeTerminalJobs deletes terminal-state jobs older than cutoff.
func (s *PgReaperStore) PurgeTerminalJobs(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM jobs WHERE (job_id, schedule_id) IN (
			SELECT job_id, schedule_id FROM jobs
			WHERE state IN ('succeeded','failed','cancelled','timed_out','dead_lettered','skipped','dep_failed')
			AND updated_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// PurgeDeadLetters deletes dead_letters older than cutoff.
func (s *PgReaperStore) PurgeDeadLetters(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM dead_letters WHERE dead_letter_id IN (
			SELECT dead_letter_id FROM dead_letters
			WHERE created_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// PurgeAuditLog deletes audit_log entries older than cutoff.
func (s *PgReaperStore) PurgeAuditLog(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM audit_log WHERE audit_id IN (
			SELECT audit_id FROM audit_log
			WHERE created_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// PurgeOrphanedDependencies deletes job_dependencies older than cutoff.
// No FK to jobs, so TTL-based purge is safe.
func (s *PgReaperStore) PurgeOrphanedDependencies(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM job_dependencies WHERE id IN (
			SELECT id FROM job_dependencies
			WHERE created_at < $1
			LIMIT $2
		)`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
