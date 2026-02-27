package partition

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tickengine/tick-engine/internal/domain"
)

// RenewResult contains the result of a successful lease renewal for a partition.
type RenewResult struct {
	PartitionID  int
	FencingToken int64
	ExpiresAt    time.Time
}

// LeaseStore provides PostgreSQL-backed lease operations for partition ownership.
// It uses a dedicated connection pool for lease operations to prevent starvation
// by heavy query traffic on the general pool.
type LeaseStore struct {
	pool *pgxpool.Pool
}

// NewLeaseStore creates a new LeaseStore using the given connection pool.
// The pool should be the dedicated lease pool, not the general pool.
func NewLeaseStore(pool *pgxpool.Pool) *LeaseStore {
	return &LeaseStore{pool: pool}
}

// Acquire atomically acquires a partition lease via CAS. Returns the fencing token
// on success or ErrLeaseHeldByOther if the partition is held by another node.
//
// Behavior:
//   - Unowned partition: acquires with fencingToken=1
//   - Already owned by same holder: re-acquires, increments fencingToken
//   - Owned by another holder (not expired): returns ErrLeaseHeldByOther
//   - Owned by another holder (expired): takes over, increments fencingToken
//
// All time comparisons use PostgreSQL NOW(), never Go's time.Now().
func (s *LeaseStore) Acquire(ctx context.Context, partitionID int, holderID string, ttl time.Duration) (int64, error) {
	leaseID := domain.NewID().String()
	resourceID := fmt.Sprintf("partition-%d", partitionID)

	var fencingToken int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO leases (lease_id, resource_type, resource_id, holder, state, fencing_token, expires_at, renewed_at)
		VALUES ($1, 'partition', $2, $3, 'acquired', 1, NOW() + $4::interval, NOW())
		ON CONFLICT (resource_type, resource_id) DO UPDATE
		SET holder = EXCLUDED.holder,
		    state = 'acquired',
		    fencing_token = leases.fencing_token + 1,
		    expires_at = NOW() + $4::interval,
		    renewed_at = NOW(),
		    updated_at = NOW()
		WHERE leases.expires_at < NOW()
		   OR leases.holder = EXCLUDED.holder
		RETURNING fencing_token
	`, leaseID, resourceID, holderID, formatInterval(ttl)).Scan(&fencingToken)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrLeaseHeldByOther
		}
		return 0, fmt.Errorf("acquire lease for partition %d: %w", partitionID, err)
	}
	return fencingToken, nil
}

// AcquireNamed atomically acquires a named resource lease via CAS.
// Unlike Acquire (which hardcodes resource_type='partition'), this accepts
// arbitrary resource_type and resource_id for non-partition leases (e.g., "reaper").
// Returns the fencing token on success or ErrLeaseHeldByOther if held by another node.
func (s *LeaseStore) AcquireNamed(ctx context.Context, resourceType, resourceID, holderID string, ttl time.Duration) (int64, error) {
	leaseID := domain.NewID().String()

	var fencingToken int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO leases (lease_id, resource_type, resource_id, holder, state, fencing_token, expires_at, renewed_at)
		VALUES ($1, $2, $3, $4, 'acquired', 1, NOW() + $5::interval, NOW())
		ON CONFLICT (resource_type, resource_id) DO UPDATE
		SET holder = EXCLUDED.holder,
		    state = 'acquired',
		    fencing_token = leases.fencing_token + 1,
		    expires_at = NOW() + $5::interval,
		    renewed_at = NOW(),
		    updated_at = NOW()
		WHERE leases.expires_at < NOW()
		   OR leases.holder = EXCLUDED.holder
		RETURNING fencing_token
	`, leaseID, resourceType, resourceID, holderID, formatInterval(ttl)).Scan(&fencingToken)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrLeaseHeldByOther
		}
		return 0, fmt.Errorf("acquire named lease %s/%s: %w", resourceType, resourceID, err)
	}
	return fencingToken, nil
}

// RenewAll extends all non-expired leases owned by holderID in a single query.
// Returns the set of successfully renewed partitions. Expired leases are silently
// dropped from the result.
//
// Uses the dedicated lease connection pool (MUST NOT use general pool).
func (s *LeaseStore) RenewAll(ctx context.Context, holderID string, ttl time.Duration) ([]RenewResult, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE leases
		SET expires_at = NOW() + $2::interval,
		    renewed_at = NOW(),
		    state = 'active',
		    updated_at = NOW()
		WHERE holder = $1
		  AND state IN ('acquired', 'active')
		  AND expires_at > NOW()
		RETURNING resource_id, fencing_token, expires_at
	`, holderID, formatInterval(ttl))
	if err != nil {
		return nil, fmt.Errorf("renew leases for %s: %w", holderID, err)
	}
	defer rows.Close()

	var results []RenewResult
	for rows.Next() {
		var resourceID string
		var r RenewResult
		if err := rows.Scan(&resourceID, &r.FencingToken, &r.ExpiresAt); err != nil {
			return nil, fmt.Errorf("scan renew result: %w", err)
		}
		r.PartitionID = parsePartitionID(resourceID)
		results = append(results, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate renew results: %w", err)
	}
	return results, nil
}

// Release voluntarily releases a single partition lease. Sets the lease state to
// released and moves expires_at to the past so another node can acquire immediately.
// Only releases if the holder matches.
func (s *LeaseStore) Release(ctx context.Context, partitionID int, holderID string) error {
	resourceID := fmt.Sprintf("partition-%d", partitionID)
	_, err := s.pool.Exec(ctx, `
		UPDATE leases
		SET state = 'released',
		    expires_at = NOW() - INTERVAL '1 second',
		    updated_at = NOW()
		WHERE resource_type = 'partition'
		  AND resource_id = $1
		  AND holder = $2
	`, resourceID, holderID)
	if err != nil {
		return fmt.Errorf("release lease for partition %d: %w", partitionID, err)
	}
	return nil
}

// ReleaseAll releases all leases owned by holderID. Used during graceful shutdown
// (SIGTERM) to make partitions immediately available to other nodes.
func (s *LeaseStore) ReleaseAll(ctx context.Context, holderID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE leases
		SET state = 'released',
		    expires_at = NOW() - INTERVAL '1 second',
		    updated_at = NOW()
		WHERE holder = $1
		  AND state IN ('acquired', 'active')
	`, holderID)
	if err != nil {
		return fmt.Errorf("release all leases for %s: %w", holderID, err)
	}
	return nil
}

// formatInterval converts a Go time.Duration to a PostgreSQL interval string.
// For example, 30*time.Second becomes "30 seconds".
func formatInterval(d time.Duration) string {
	secs := int(d.Seconds())
	return fmt.Sprintf("%d seconds", secs)
}

// parsePartitionID extracts the integer partition ID from a resource_id string
// like "partition-42". Returns 0 if parsing fails.
func parsePartitionID(resourceID string) int {
	const prefix = "partition-"
	if !strings.HasPrefix(resourceID, prefix) {
		return 0
	}
	n, err := strconv.Atoi(resourceID[len(prefix):])
	if err != nil {
		return 0
	}
	return n
}
