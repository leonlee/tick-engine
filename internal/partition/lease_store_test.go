package partition

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// testLeasePool returns a *pgxpool.Pool for integration tests.
// It reads DATABASE_URL from environment. Tests are skipped in short mode
// or when the env var is not set.
func testLeasePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	dsn := "postgres://postgres:postgres@localhost:5432/tick_test?sslmode=disable"
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Skipf("skipping integration test: cannot connect to PostgreSQL: %v", err)
	}

	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Skipf("skipping integration test: cannot ping PostgreSQL: %v", err)
	}

	// Ensure the leases table exists.
	_, err = pool.Exec(context.Background(), `
		CREATE TABLE IF NOT EXISTS leases (
			lease_id       TEXT         NOT NULL PRIMARY KEY,
			resource_type  TEXT         NOT NULL,
			resource_id    TEXT         NOT NULL,
			holder         TEXT         NOT NULL,
			state          TEXT         NOT NULL DEFAULT 'acquired',
			fencing_token  BIGINT       NOT NULL DEFAULT 1,
			expires_at     TIMESTAMPTZ  NOT NULL,
			renewed_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			version        BIGINT       NOT NULL DEFAULT 1,
			created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
			UNIQUE (resource_type, resource_id)
		)
	`)
	if err != nil {
		pool.Close()
		t.Fatalf("create leases table: %v", err)
	}

	// Clean up leases before each test.
	_, err = pool.Exec(context.Background(), "DELETE FROM leases")
	if err != nil {
		pool.Close()
		t.Fatalf("truncate leases: %v", err)
	}

	t.Cleanup(func() { pool.Close() })

	return pool
}

func TestAcquire_NewPartition(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	token, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("Acquire() unexpected error: %v", err)
	}
	if token != 1 {
		t.Errorf("Acquire() fencing token = %d, want 1", token)
	}
}

func TestAcquire_ReAcquireOwnLease(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// First acquisition.
	token1, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("first Acquire() error: %v", err)
	}

	// Re-acquire same partition by same holder.
	token2, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("second Acquire() error: %v", err)
	}
	if token2 <= token1 {
		t.Errorf("re-acquire fencing token = %d, want > %d (monotonic increment)", token2, token1)
	}
}

func TestAcquire_RejectHeldByOther(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// node-1 acquires.
	_, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("node-1 Acquire() error: %v", err)
	}

	// node-2 tries to acquire the same partition.
	_, err = store.Acquire(ctx, 42, "node-2", 30*time.Second)
	if err != ErrLeaseHeldByOther {
		t.Errorf("node-2 Acquire() error = %v, want ErrLeaseHeldByOther", err)
	}
}

func TestAcquire_TakeOverExpired(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// node-1 acquires.
	_, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("node-1 Acquire() error: %v", err)
	}

	// Simulate expiry by setting expires_at to the past.
	_, err = pool.Exec(ctx, `
		UPDATE leases SET expires_at = NOW() - INTERVAL '1 second'
		WHERE resource_type = 'partition' AND resource_id = $1
	`, fmt.Sprintf("partition-%d", 42))
	if err != nil {
		t.Fatalf("simulate expiry: %v", err)
	}

	// node-2 takes over the expired lease.
	token, err := store.Acquire(ctx, 42, "node-2", 30*time.Second)
	if err != nil {
		t.Fatalf("node-2 Acquire() after expiry error: %v", err)
	}
	// Fencing token should be incremented (was 1, now should be 2).
	if token < 2 {
		t.Errorf("takeover fencing token = %d, want >= 2", token)
	}
}

func TestRenewAll_BatchRenewal(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// Acquire several partitions for node-1.
	for _, pid := range []int{1, 2, 3} {
		_, err := store.Acquire(ctx, pid, "node-1", 30*time.Second)
		if err != nil {
			t.Fatalf("Acquire(%d) error: %v", pid, err)
		}
	}

	// Renew all leases for node-1.
	results, err := store.RenewAll(ctx, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("RenewAll() error: %v", err)
	}
	if len(results) != 3 {
		t.Errorf("RenewAll() returned %d results, want 3", len(results))
	}

	// Verify each result has a valid fencing token and expiry.
	for _, r := range results {
		if r.FencingToken < 1 {
			t.Errorf("partition %d fencing token = %d, want >= 1", r.PartitionID, r.FencingToken)
		}
		if r.ExpiresAt.Before(time.Now().Add(20 * time.Second)) {
			t.Errorf("partition %d expires_at = %v, want at least 20s in future", r.PartitionID, r.ExpiresAt)
		}
	}
}

func TestRenewAll_DropsExpired(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// Acquire partitions 1, 2, 3.
	for _, pid := range []int{1, 2, 3} {
		_, err := store.Acquire(ctx, pid, "node-1", 30*time.Second)
		if err != nil {
			t.Fatalf("Acquire(%d) error: %v", pid, err)
		}
	}

	// Expire partition 2 manually.
	_, err := pool.Exec(ctx, `
		UPDATE leases SET expires_at = NOW() - INTERVAL '1 second'
		WHERE resource_type = 'partition' AND resource_id = 'partition-2'
	`)
	if err != nil {
		t.Fatalf("expire partition-2: %v", err)
	}

	// RenewAll should only return partitions 1 and 3.
	results, err := store.RenewAll(ctx, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("RenewAll() error: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("RenewAll() returned %d results, want 2 (expired partition dropped)", len(results))
	}
}

func TestRelease_VoluntaryRelease(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	_, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("Acquire() error: %v", err)
	}

	// Release the lease.
	err = store.Release(ctx, 42, "node-1")
	if err != nil {
		t.Fatalf("Release() error: %v", err)
	}

	// Another node should now be able to acquire immediately.
	token, err := store.Acquire(ctx, 42, "node-2", 30*time.Second)
	if err != nil {
		t.Fatalf("node-2 Acquire() after release error: %v", err)
	}
	if token < 1 {
		t.Errorf("node-2 fencing token = %d after release, want >= 1", token)
	}
}

func TestRelease_WrongHolder(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	_, err := store.Acquire(ctx, 42, "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("Acquire() error: %v", err)
	}

	// node-2 tries to release node-1's lease -- should not error but should
	// have no effect (holder mismatch).
	err = store.Release(ctx, 42, "node-2")
	if err != nil {
		t.Fatalf("Release() with wrong holder error: %v", err)
	}

	// Verify node-1 still holds the lease (node-2 cannot acquire).
	_, err = store.Acquire(ctx, 42, "node-2", 30*time.Second)
	if err != ErrLeaseHeldByOther {
		t.Errorf("Acquire() after wrong-holder release: error = %v, want ErrLeaseHeldByOther", err)
	}
}

func TestAcquireNamed_NewResource(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	token, err := store.AcquireNamed(ctx, "reaper", "data-retention", "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquireNamed() unexpected error: %v", err)
	}
	if token < 1 {
		t.Errorf("AcquireNamed() fencing token = %d, want >= 1", token)
	}
}

func TestAcquireNamed_ReAcquireSameHolder(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	token1, err := store.AcquireNamed(ctx, "reaper", "data-retention", "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("first AcquireNamed() error: %v", err)
	}

	token2, err := store.AcquireNamed(ctx, "reaper", "data-retention", "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("second AcquireNamed() error: %v", err)
	}
	if token2 <= token1 {
		t.Errorf("re-acquire fencing token = %d, want > %d (monotonic increment)", token2, token1)
	}
}

func TestAcquireNamed_RejectHeldByOther(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// node-1 acquires.
	_, err := store.AcquireNamed(ctx, "reaper", "data-retention", "node-1", 30*time.Second)
	if err != nil {
		t.Fatalf("node-1 AcquireNamed() error: %v", err)
	}

	// node-2 tries to acquire the same resource.
	_, err = store.AcquireNamed(ctx, "reaper", "data-retention", "node-2", 30*time.Second)
	if err != ErrLeaseHeldByOther {
		t.Errorf("node-2 AcquireNamed() error = %v, want ErrLeaseHeldByOther", err)
	}
}

func TestReleaseAll_GracefulShutdown(t *testing.T) {
	pool := testLeasePool(t)
	store := NewLeaseStore(pool)
	ctx := context.Background()

	// Acquire several partitions.
	for _, pid := range []int{10, 20, 30} {
		_, err := store.Acquire(ctx, pid, "node-1", 30*time.Second)
		if err != nil {
			t.Fatalf("Acquire(%d) error: %v", pid, err)
		}
	}

	// Release all leases owned by node-1.
	err := store.ReleaseAll(ctx, "node-1")
	if err != nil {
		t.Fatalf("ReleaseAll() error: %v", err)
	}

	// Another node should be able to acquire all of them.
	for _, pid := range []int{10, 20, 30} {
		_, err := store.Acquire(ctx, pid, "node-2", 30*time.Second)
		if err != nil {
			t.Errorf("node-2 Acquire(%d) after ReleaseAll error: %v", pid, err)
		}
	}
}
