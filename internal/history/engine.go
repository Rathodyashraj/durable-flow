// Package history is the history engine: it loads a run's mutable state,
// applies one input through the pure state machine, and writes the resulting
// Mutation in a single transaction.
//
// Rule: this package never imports internal/matching. It creates tasks by
// inserting rows; that is why replicas never need to talk to each other.
package history

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
)

// Config holds engine defaults.
type Config struct {
	// DefaultWFTTimeout applies when a start request leaves it unset (DF_WFT_TIMEOUT).
	DefaultWFTTimeout time.Duration
}

// Engine is the history engine.
type Engine struct {
	store    persistence.Store
	cfg      Config
	newRunID func() uuid.UUID
	runLocks *keyedMutex
}

// New creates an engine.
func New(store persistence.Store, cfg Config) *Engine {
	if cfg.DefaultWFTTimeout <= 0 {
		cfg.DefaultWFTTimeout = 10 * time.Second
	}
	return &Engine{store: store, cfg: cfg, newRunID: uuid.New, runLocks: newKeyedMutex()}
}

// StartResult is the outcome of StartWorkflow.
type StartResult struct {
	RunID uuid.UUID
	// Started is false when the request ID matched an existing run.
	Started bool
}

// StartWorkflow creates a run, or returns the existing run if req.RequestID
// already started one (a retried call). A different request while a run with
// the same workflow ID is open fails with dferr.ErrAlreadyStarted.
func (e *Engine) StartWorkflow(ctx context.Context, req state.StartRequest) (StartResult, error) {
	if req.WFTTimeout <= 0 {
		req.WFTTimeout = e.cfg.DefaultWFTTimeout
	}
	req.RunID = e.newRunID()
	start := time.Now()
	defer func() { observe(ctx, "start", req.RunID, start, "", nil) }()

	var res StartResult
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		if id, ok, err := findByRequest(ctx, tx, &req); err != nil || ok {
			res = StartResult{RunID: id}
			return err
		}
		now, err := tx.Now(ctx)
		if err != nil {
			return err
		}
		m, err := state.StartWorkflow(now, &req)
		if err != nil {
			return err
		}
		if err := tx.SaveMutation(ctx, m); err != nil {
			return err
		}
		res = StartResult{RunID: req.RunID, Started: true}
		return nil
	})
	if errors.Is(err, dferr.ErrAlreadyStarted) && req.RequestID != "" {
		// Lost a race with a concurrent retry of this same request: that
		// call's insert won, so this is a duplicate, not a conflict.
		err2 := e.store.WithTx(ctx, func(tx persistence.Tx) error {
			id, ok, err := findByRequest(ctx, tx, &req)
			if err == nil && ok {
				res = StartResult{RunID: id}
				return nil
			}
			return err
		})
		if err2 == nil && res.RunID != uuid.Nil {
			return res, nil
		}
	}
	if err != nil {
		return StartResult{}, err
	}
	return res, nil
}

func findByRequest(ctx context.Context, tx persistence.Tx, req *state.StartRequest) (uuid.UUID, bool, error) {
	if req.RequestID == "" {
		return uuid.Nil, false, nil
	}
	id, err := tx.FindRunByStartRequest(ctx, req.Namespace, req.WorkflowID, req.RequestID)
	if errors.Is(err, dferr.ErrNotFound) {
		return uuid.Nil, false, nil
	}
	return id, err == nil, err
}

// Execution identifies a run; an empty RunID means the latest run.
type Execution struct {
	Namespace  string
	WorkflowID string
	RunID      uuid.UUID
}

// resolve returns the run's row, checking it belongs to ex's namespace and
// workflow ID (a run ID alone must not leak runs across namespaces).
func resolve(ctx context.Context, tx persistence.Tx, ex Execution) (*state.ExecutionRow, error) {
	runID := ex.RunID
	if runID == uuid.Nil {
		id, err := tx.FindLatestRun(ctx, ex.Namespace, ex.WorkflowID)
		if err != nil {
			return nil, err
		}
		runID = id
	}
	row, err := tx.GetExecution(ctx, runID)
	if err != nil {
		return nil, err
	}
	if row.Namespace != ex.Namespace || row.WorkflowID != ex.WorkflowID {
		return nil, dferr.NotFound("workflow %q run %s", ex.WorkflowID, runID)
	}
	return row, nil
}

// Describe returns a run's current state.
func (e *Engine) Describe(ctx context.Context, ex Execution) (*state.ExecutionRow, error) {
	var row *state.ExecutionRow
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		var err error
		row, err = resolve(ctx, tx, ex)
		return err
	})
	return row, err
}

// DescribeWithActivities is Describe plus the run's pending activities.
func (e *Engine) DescribeWithActivities(ctx context.Context, ex Execution) (*state.ExecutionRow, []*state.ActivityInfo, error) {
	var (
		row  *state.ExecutionRow
		acts []*state.ActivityInfo
	)
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		var err error
		if row, err = resolve(ctx, tx, ex); err != nil {
			return err
		}
		acts, err = tx.PendingActivities(ctx, row.RunID)
		return err
	})
	return row, acts, err
}

// List returns runs newest first.
func (e *Engine) List(ctx context.Context, f persistence.ListFilter) ([]state.ExecutionRow, error) {
	var rows []state.ExecutionRow
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		var err error
		rows, err = tx.ListExecutions(ctx, f)
		return err
	})
	return rows, err
}

// HistoryPage is one page of a run's history.
type HistoryPage struct {
	RunID  uuid.UUID
	Events []*dfv1.HistoryEvent
	// NextEventID is where the next page starts; 0 when this is the last page.
	NextEventID int64
}

// GetHistory returns up to pageSize events starting at fromEventID (>= 1).
func (e *Engine) GetHistory(ctx context.Context, ex Execution, fromEventID int64, pageSize int) (HistoryPage, error) {
	if fromEventID < 1 {
		fromEventID = 1
	}
	if pageSize < 1 {
		return HistoryPage{}, dferr.InvalidArgument("page size must be positive")
	}
	var page HistoryPage
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		row, err := resolve(ctx, tx, ex)
		if err != nil {
			return err
		}
		events, err := tx.History(ctx, row.RunID, fromEventID, pageSize)
		if err != nil {
			return err
		}
		page = HistoryPage{RunID: row.RunID, Events: events}
		if n := len(events); n > 0 {
			if last := events[n-1].EventId; last < row.NextEventID-1 {
				page.NextEventID = last + 1
			}
		}
		return nil
	})
	if err != nil {
		return HistoryPage{}, fmt.Errorf("get history: %w", err)
	}
	return page, nil
}
