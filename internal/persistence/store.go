// Package persistence is the only package that talks to PostgreSQL. It wraps
// the sqlc-generated queries and converts between database rows and the
// domain types in internal/history/state, so sqlc types never leak upward.
package persistence

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

// NOTIFY channels. Payloads are hints only; listeners always re-check tables.
const (
	ChannelTasks  = "df_tasks"  // payload: task queue name
	ChannelTimers = "df_timers" // payload: shard ID
)

// Store runs transactions.
type Store interface {
	// WithTx runs fn in one READ COMMITTED transaction, retrying the whole
	// function on serialization failure (40001) or deadlock (40P01). fn must
	// therefore be safe to re-run: no side effects outside tx.
	WithTx(ctx context.Context, fn func(Tx) error) error
}

// Tx is the set of operations available inside one transaction.
type Tx interface {
	// Now returns the database clock (transaction start time).
	Now(ctx context.Context) (time.Time, error)
	// LockExecution loads a run with SELECT ... FOR UPDATE and also returns
	// the database clock. Returns dferr.ErrNotFound if there is no such run.
	LockExecution(ctx context.Context, runID uuid.UUID) (*state.MutableState, time.Time, error)
	// GetExecution reads a run without locking it.
	GetExecution(ctx context.Context, runID uuid.UUID) (*state.ExecutionRow, error)
	// FindRunByStartRequest finds the run started by requestID (any status).
	FindRunByStartRequest(ctx context.Context, namespace, workflowID, requestID string) (uuid.UUID, error)
	// FindLatestRun returns the open run, or else the most recent one.
	FindLatestRun(ctx context.Context, namespace, workflowID string) (uuid.UUID, error)
	// SaveMutation writes every part of m. Returns dferr.ErrAlreadyStarted if
	// creating m's execution would make a second open run.
	SaveMutation(ctx context.Context, m *state.Mutation) error
	// History returns up to limit events with event_id >= fromEventID, in order.
	History(ctx context.Context, runID uuid.UUID, fromEventID int64, limit int) ([]*dfv1.HistoryEvent, error)

	// ClaimTask claims (deletes) the oldest visible task; nil if none.
	ClaimTask(ctx context.Context, queue string, kind state.TaskKind) (*state.Task, error)
	// LockActivity locks one activity row without the execution row.
	LockActivity(ctx context.Context, runID uuid.UUID, scheduledID int64) (*state.ActivityInfo, error)
	// Heartbeat extends a running attempt's lease; reports cancel_requested.
	Heartbeat(ctx context.Context, runID uuid.UUID, scheduledID int64, attempt int32, details *dfv1.Payloads) (bool, error)
	// RecordRequest returns false if requestID was already applied to the run.
	RecordRequest(ctx context.Context, runID uuid.UUID, requestID string) (bool, error)
	// LoadDueTimers returns timers on shard due before `before`, earliest first.
	LoadDueTimers(ctx context.Context, shard int32, before time.Time, limit int) ([]state.TimerTask, error)
	// ClaimDueTimer consumes a timer row if it is still there and due.
	ClaimDueTimer(ctx context.Context, timerTaskID int64) (bool, error)
	// ReadyTasks counts visible tasks per queue and kind.
	ReadyTasks(ctx context.Context) (map[string]map[state.TaskKind]int64, error)
	// ListExecutions lists runs newest first (keyset paging via f.After*).
	ListExecutions(ctx context.Context, f ListFilter) ([]state.ExecutionRow, error)
	// PendingActivities reads a run's activities without locking.
	PendingActivities(ctx context.Context, runID uuid.UUID) ([]*state.ActivityInfo, error)
}

// ListFilter selects runs for ListExecutions.
type ListFilter struct {
	Namespace string
	Status    state.Status // "" = any
	IDPrefix  string
	// Rows strictly after (AfterStarted, AfterRun) in newest-first order.
	AfterStarted time.Time
	AfterRun     uuid.UUID
	Limit        int
}

// Config tunes the store.
type Config struct {
	// NumShards is the number of timer shards (DF_SHARDS); at least 1.
	NumShards int32
	// MaxTxAttempts bounds WithTx retries; defaults to 5.
	MaxTxAttempts int
}

// PGStore is the PostgreSQL implementation of Store.
type PGStore struct {
	pool *pgxpool.Pool
	cfg  Config
}

var _ Store = (*PGStore)(nil)

// NewStore wraps an existing pool.
func NewStore(pool *pgxpool.Pool, cfg Config) *PGStore {
	if cfg.NumShards < 1 {
		cfg.NumShards = 1
	}
	if cfg.MaxTxAttempts < 1 {
		cfg.MaxTxAttempts = 5
	}
	return &PGStore{pool: pool, cfg: cfg}
}

// Pool exposes the underlying pool (health checks, LISTEN connections).
func (s *PGStore) Pool() *pgxpool.Pool { return s.pool }

// ShardFor maps a run to its timer shard.
func ShardFor(runID uuid.UUID, numShards int32) int32 {
	if numShards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(runID[:])
	return int32(h.Sum32() % uint32(numShards))
}

// WithTx implements Store.
func (s *PGStore) WithTx(ctx context.Context, fn func(Tx) error) error {
	var err error
	for attempt := 1; attempt <= s.cfg.MaxTxAttempts; attempt++ {
		err = s.runTx(ctx, fn)
		if err == nil || !isRetryable(err) {
			return err
		}
		if attempt == s.cfg.MaxTxAttempts {
			break
		}
		// Jittered exponential backoff: ~5ms, 10ms, 20ms, ...
		backoff := time.Duration(float64(5*time.Millisecond<<(attempt-1)) * (0.5 + rand.Float64()))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}
	return fmt.Errorf("%w: transaction failed after %d attempts: %w", dferr.ErrUnavailable, s.cfg.MaxTxAttempts, err)
}

func (s *PGStore) runTx(ctx context.Context, fn func(Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return classify(fmt.Errorf("begin: %w", err))
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // no-op after commit

	if err := fn(newPGTx(tx, s.cfg.NumShards)); err != nil {
		return classify(err)
	}
	if err := tx.Commit(ctx); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			return classify(err) // the server rejected the commit: it did not apply
		}
		// The connection failed mid-commit: we cannot know whether it
		// applied. Callers retry; every mutating RPC is idempotent.
		return fmt.Errorf("%w: commit outcome unknown: %w", dferr.ErrUnavailable, err)
	}
	return nil
}

// isRetryable reports whether the whole transaction should be re-run.
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return false
}

// classify marks connection-level failures as ErrUnavailable and leaves
// domain errors and SQL errors untouched.
func classify(err error) error {
	if err == nil || errors.Is(err, dferr.ErrUnavailable) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return err
	}
	var connErr *pgconn.ConnectError
	if errors.As(err, &connErr) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) {
		return fmt.Errorf("%w: %w", dferr.ErrUnavailable, err)
	}
	return err
}

// LoadDue adapts the store to timer.Source.
func (s *PGStore) LoadDue(ctx context.Context, shard int32, before time.Time, limit int) ([]state.TimerTask, error) {
	var out []state.TimerTask
	err := s.WithTx(ctx, func(tx Tx) error {
		var err error
		out, err = tx.LoadDueTimers(ctx, shard, before, limit)
		return err
	})
	return out, err
}
