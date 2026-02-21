package partition

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// FencedExec executes a state-mutating query and checks that at least one row
// was affected. If zero rows are affected, it returns ErrStaleFencingToken.
//
// The caller is responsible for including `AND fencing_token = $N` in the query
// WHERE clause. FencedExec's role is the RowsAffected check and error wrapping,
// providing automatic stale-token detection as a convention-based approach.
//
// This is the shared helper referenced in CONTEXT.md: all future phases
// automatically get split-brain protection without per-query boilerplate.
func FencedExec(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) (pgconn.CommandTag, error) {
	tag, err := pool.Exec(ctx, query, args...)
	if err != nil {
		return tag, fmt.Errorf("fenced exec: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return tag, ErrStaleFencingToken
	}
	return tag, nil
}
