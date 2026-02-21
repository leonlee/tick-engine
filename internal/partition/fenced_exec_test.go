package partition

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// testFencedExecPool sets up a pool and a simple test table for fencing tests.
func testFencedExecPool(t *testing.T) *pgxpool.Pool {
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

	// Create a simple test table with a fencing_token column.
	_, err = pool.Exec(context.Background(), `
		CREATE TABLE IF NOT EXISTS fenced_test (
			id             INT PRIMARY KEY,
			value          TEXT NOT NULL,
			fencing_token  BIGINT NOT NULL
		)
	`)
	if err != nil {
		pool.Close()
		t.Fatalf("create fenced_test table: %v", err)
	}

	// Clean slate.
	_, err = pool.Exec(context.Background(), "DELETE FROM fenced_test")
	if err != nil {
		pool.Close()
		t.Fatalf("truncate fenced_test: %v", err)
	}

	t.Cleanup(func() { pool.Close() })
	return pool
}

func TestFencedExec_Success(t *testing.T) {
	pool := testFencedExecPool(t)
	ctx := context.Background()

	// Insert a row with a known fencing token.
	_, err := pool.Exec(ctx, `INSERT INTO fenced_test (id, value, fencing_token) VALUES (1, 'initial', 5)`)
	if err != nil {
		t.Fatalf("insert test row: %v", err)
	}

	// FencedExec with matching fencing token -- should succeed.
	tag, err := FencedExec(ctx, pool, `UPDATE fenced_test SET value = 'updated' WHERE id = 1 AND fencing_token = $1`, 5)
	if err != nil {
		t.Fatalf("FencedExec() unexpected error: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Errorf("FencedExec() rows affected = %d, want 1", tag.RowsAffected())
	}
}

func TestFencedExec_StaleFencingToken(t *testing.T) {
	pool := testFencedExecPool(t)
	ctx := context.Background()

	// Insert a row with fencing token = 5.
	_, err := pool.Exec(ctx, `INSERT INTO fenced_test (id, value, fencing_token) VALUES (1, 'initial', 5)`)
	if err != nil {
		t.Fatalf("insert test row: %v", err)
	}

	// FencedExec with stale fencing token (3 < 5) -- should return ErrStaleFencingToken.
	_, err = FencedExec(ctx, pool, `UPDATE fenced_test SET value = 'stale' WHERE id = 1 AND fencing_token = $1`, 3)
	if err != ErrStaleFencingToken {
		t.Errorf("FencedExec() with stale token: error = %v, want ErrStaleFencingToken", err)
	}
}

func TestFencedExec_NoMatchingRows(t *testing.T) {
	pool := testFencedExecPool(t)
	ctx := context.Background()

	// Table is empty, so any update should affect 0 rows.
	_, err := FencedExec(ctx, pool, `UPDATE fenced_test SET value = 'ghost' WHERE id = 999 AND fencing_token = $1`, 1)
	if err != ErrStaleFencingToken {
		t.Errorf("FencedExec() with no rows: error = %v, want ErrStaleFencingToken", err)
	}
}
