// Package skiplocked is a Phase 0 throwaway spike: it proves that claiming
// rows with SELECT ... FOR UPDATE SKIP LOCKED inside a transaction hands every
// row to exactly one claimer, even with many concurrent claimers.
//
// The real matching engine (internal/matching) will use the same shape:
// lock one ready row, skipping rows other transactions hold, delete it, and
// commit together with whatever else the claim writes.
package skiplocked

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS spike_tasks (
  task_id BIGSERIAL PRIMARY KEY,
  queue   TEXT NOT NULL
);`

// Setup (re)creates the spike table and inserts n rows on queue "q".
func Setup(ctx context.Context, pool *pgxpool.Pool, n int) error {
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS spike_tasks`); err != nil {
		return fmt.Errorf("drop: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		return fmt.Errorf("create: %w", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO spike_tasks (queue) SELECT 'q' FROM generate_series(1, $1)`, n); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return nil
}

// ErrEmpty means no unlocked row was available.
var ErrEmpty = errors.New("no claimable task")

// claimSQL locks the oldest row nobody else holds. Rows locked by in-flight
// claims are skipped rather than waited on, so claimers never block each other.
const claimSQL = `
SELECT task_id FROM spike_tasks
WHERE queue = $1
ORDER BY task_id
FOR UPDATE SKIP LOCKED
LIMIT 1`

// ClaimInTx locks and deletes one task inside tx. The caller decides whether
// to commit (claim succeeds) or roll back (row becomes claimable again).
func ClaimInTx(ctx context.Context, tx pgx.Tx, queue string) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, claimSQL, queue).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrEmpty
	}
	if err != nil {
		return 0, fmt.Errorf("select: %w", err)
	}
	// Delete inside the same transaction that holds the row lock. Doing this
	// in a separate transaction would let a second claimer grab the row in the
	// gap — the trap the build plan warns about.
	if _, err := tx.Exec(ctx, `DELETE FROM spike_tasks WHERE task_id = $1`, id); err != nil {
		return 0, fmt.Errorf("delete: %w", err)
	}
	return id, nil
}

// Claim runs one complete claim transaction.
func Claim(ctx context.Context, pool *pgxpool.Pool, queue string) (int64, error) {
	var id int64
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		id, err = ClaimInTx(ctx, tx, queue)
		return err
	})
	return id, err
}
