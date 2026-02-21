package partition

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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
func (s *LeaseStore) Acquire(ctx context.Context, partitionID int, holderID string, ttl time.Duration) (int64, error) {
	panic("not implemented")
}

// RenewAll extends all non-expired leases owned by holderID in a single query.
// Returns the set of successfully renewed partitions. Expired leases are silently
// dropped from the result.
func (s *LeaseStore) RenewAll(ctx context.Context, holderID string, ttl time.Duration) ([]RenewResult, error) {
	panic("not implemented")
}

// Release voluntarily releases a single partition lease. Sets the lease state to
// released and moves expires_at to the past so another node can acquire immediately.
// Only releases if the holder matches.
func (s *LeaseStore) Release(ctx context.Context, partitionID int, holderID string) error {
	panic("not implemented")
}

// ReleaseAll releases all leases owned by holderID. Used during graceful shutdown
// (SIGTERM) to make partitions immediately available to other nodes.
func (s *LeaseStore) ReleaseAll(ctx context.Context, holderID string) error {
	panic("not implemented")
}
