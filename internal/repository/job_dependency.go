package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// JobDependencyRepository manages dependency edges between jobs.
type JobDependencyRepository interface {
	// InsertEdgesInTx creates dependency edges within a transaction.
	// Called during job creation (materializer) when a schedule has depends_on.
	InsertEdgesInTx(ctx context.Context, tx pgx.Tx, edges []DependencyEdge) error

	// FindDownstreamEdges finds all downstream edges for a given upstream job.
	// Used by the completion hook to discover which downstream jobs to evaluate.
	FindDownstreamEdges(ctx context.Context, upstreamJobID, upstreamScheduleID string) ([]DependencyEdge, error)

	// FindEdgesForDownstream finds all edges for a given downstream job.
	// Used by the resolver to evaluate gate conditions.
	FindEdgesForDownstream(ctx context.Context, downstreamJobID, downstreamScheduleID string) ([]DependencyEdge, error)

	// MarkEdgeResolvedInTx marks a specific edge as resolved with the upstream's terminal status.
	// Called within the resolution transaction.
	MarkEdgeResolvedInTx(ctx context.Context, tx pgx.Tx, edgeID int64, upstreamStatus string) error

	// FindPendingDepsJobsPastDeadline finds jobs in pending_deps state that have exceeded
	// their timeout. Used by the timeout sweep.
	// depTimeoutDefaultMs is the fallback timeout in milliseconds when dep_timeout_ms is NULL.
	FindPendingDepsJobsPastDeadline(ctx context.Context, depTimeoutDefaultMs int64) ([]PendingDepsJob, error)
}

// DependencyEdge represents one upstream->downstream dependency edge.
type DependencyEdge struct {
	ID                   int64
	DownstreamJobID      string
	DownstreamScheduleID string
	UpstreamJobID        string
	UpstreamScheduleID   string
	GateMode             string  // "all", "any", "threshold"
	ThresholdCount       *int    // Only for gate_mode="threshold"
	Resolved             bool
	UpstreamStatus       *string // nil until resolved
	CreatedAt            time.Time
}

// PendingDepsJob is a job in pending_deps state found by the timeout sweep.
type PendingDepsJob struct {
	JobID      string
	ScheduleID string
	TenantID   string
}

// PgJobDependencyRepository implements JobDependencyRepository using pgx.
type PgJobDependencyRepository struct {
	pool *pgxpool.Pool
}

// NewPgJobDependencyRepository creates a new pgx-based job dependency repository.
func NewPgJobDependencyRepository(pool *pgxpool.Pool) *PgJobDependencyRepository {
	return &PgJobDependencyRepository{pool: pool}
}

// validateGateMode checks that gate_mode is one of the valid values.
func validateGateMode(mode string) error {
	switch mode {
	case "all", "any", "threshold":
		return nil
	default:
		return fmt.Errorf("invalid gate_mode %q: must be one of [all, any, threshold]", mode)
	}
}

// validateEdge validates a single dependency edge before insertion.
func validateEdge(edge DependencyEdge) error {
	if err := validateGateMode(edge.GateMode); err != nil {
		return err
	}
	if edge.GateMode == "threshold" {
		if edge.ThresholdCount == nil || *edge.ThresholdCount <= 0 {
			return fmt.Errorf("threshold_count must be > 0 for gate_mode=threshold")
		}
	}
	return nil
}

// InsertEdgesInTx creates dependency edges within a transaction.
func (r *PgJobDependencyRepository) InsertEdgesInTx(ctx context.Context, tx pgx.Tx, edges []DependencyEdge) error {
	for _, edge := range edges {
		if err := validateEdge(edge); err != nil {
			return fmt.Errorf("validate edge: %w", err)
		}
	}

	for _, edge := range edges {
		_, err := tx.Exec(ctx, `
			INSERT INTO job_dependencies (
				downstream_job_id, downstream_schedule_id,
				upstream_job_id, upstream_schedule_id,
				gate_mode, threshold_count
			) VALUES ($1, $2, $3, $4, $5, $6)`,
			edge.DownstreamJobID, edge.DownstreamScheduleID,
			edge.UpstreamJobID, edge.UpstreamScheduleID,
			edge.GateMode, edge.ThresholdCount,
		)
		if err != nil {
			return fmt.Errorf("insert dependency edge: %w", err)
		}
	}

	return nil
}

// FindDownstreamEdges finds all downstream edges for a given upstream job.
func (r *PgJobDependencyRepository) FindDownstreamEdges(ctx context.Context, upstreamJobID, upstreamScheduleID string) ([]DependencyEdge, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, downstream_job_id, downstream_schedule_id,
		       upstream_job_id, upstream_schedule_id,
		       gate_mode, threshold_count, resolved, upstream_status, created_at
		FROM job_dependencies
		WHERE upstream_job_id = $1 AND upstream_schedule_id = $2`,
		upstreamJobID, upstreamScheduleID,
	)
	if err != nil {
		return nil, fmt.Errorf("find downstream edges: %w", err)
	}
	defer rows.Close()

	return scanDependencyEdges(rows)
}

// FindEdgesForDownstream finds all edges for a given downstream job.
func (r *PgJobDependencyRepository) FindEdgesForDownstream(ctx context.Context, downstreamJobID, downstreamScheduleID string) ([]DependencyEdge, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, downstream_job_id, downstream_schedule_id,
		       upstream_job_id, upstream_schedule_id,
		       gate_mode, threshold_count, resolved, upstream_status, created_at
		FROM job_dependencies
		WHERE downstream_job_id = $1 AND downstream_schedule_id = $2`,
		downstreamJobID, downstreamScheduleID,
	)
	if err != nil {
		return nil, fmt.Errorf("find edges for downstream: %w", err)
	}
	defer rows.Close()

	return scanDependencyEdges(rows)
}

// MarkEdgeResolvedInTx marks a specific edge as resolved with the upstream's terminal status.
func (r *PgJobDependencyRepository) MarkEdgeResolvedInTx(ctx context.Context, tx pgx.Tx, edgeID int64, upstreamStatus string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE job_dependencies
		SET resolved = TRUE, upstream_status = $1
		WHERE id = $2`,
		upstreamStatus, edgeID,
	)
	if err != nil {
		return fmt.Errorf("mark edge resolved: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("mark edge resolved: no edge found with id=%d", edgeID)
	}
	return nil
}

// FindPendingDepsJobsPastDeadline finds jobs in pending_deps state that have exceeded
// their timeout deadline. depTimeoutDefaultMs is the fallback when dep_timeout_ms is NULL.
func (r *PgJobDependencyRepository) FindPendingDepsJobsPastDeadline(ctx context.Context, depTimeoutDefaultMs int64) ([]PendingDepsJob, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT j.job_id, j.schedule_id, j.tenant_id
		FROM jobs j
		WHERE j.state = 'pending_deps'
		  AND j.created_at + (COALESCE(j.dep_timeout_ms, $1) * INTERVAL '1 millisecond') < NOW()`,
		depTimeoutDefaultMs,
	)
	if err != nil {
		return nil, fmt.Errorf("find pending deps jobs past deadline: %w", err)
	}
	defer rows.Close()

	var jobs []PendingDepsJob
	for rows.Next() {
		var pdj PendingDepsJob
		if err := rows.Scan(&pdj.JobID, &pdj.ScheduleID, &pdj.TenantID); err != nil {
			return nil, fmt.Errorf("scan pending deps job: %w", err)
		}
		jobs = append(jobs, pdj)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending deps jobs: %w", err)
	}

	return jobs, nil
}

// scanDependencyEdge scans a single DependencyEdge from query results.
func scanDependencyEdge(rows pgx.Rows) (DependencyEdge, error) {
	var edge DependencyEdge
	err := rows.Scan(
		&edge.ID,
		&edge.DownstreamJobID, &edge.DownstreamScheduleID,
		&edge.UpstreamJobID, &edge.UpstreamScheduleID,
		&edge.GateMode, &edge.ThresholdCount,
		&edge.Resolved, &edge.UpstreamStatus,
		&edge.CreatedAt,
	)
	return edge, err
}

// scanDependencyEdges scans all rows into a slice of DependencyEdge.
func scanDependencyEdges(rows pgx.Rows) ([]DependencyEdge, error) {
	var edges []DependencyEdge
	for rows.Next() {
		edge, err := scanDependencyEdge(rows)
		if err != nil {
			return nil, fmt.Errorf("scan dependency edge: %w", err)
		}
		edges = append(edges, edge)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dependency edges: %w", err)
	}
	return edges, nil
}

// Ensure PgJobDependencyRepository implements JobDependencyRepository at compile time.
var _ JobDependencyRepository = (*PgJobDependencyRepository)(nil)
