// Package matching hands queued tasks to long-polling workers.
//
// A task is claimed with SELECT ... FOR UPDATE SKIP LOCKED and deleted in
// the same transaction as the state change it triggers (the caller's
// Handler), so a claim either fully happens or not at all. Waiting pollers
// are woken by LISTEN/NOTIFY and re-check every second regardless, so a
// lost notification costs at most a second.
//
// Matching never imports the history engine: the frontend passes in a
// Handler that runs inside the claim transaction.
package matching

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Rathodyashraj/durable-flow/internal/failpoint"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
)

// Handler runs inside the claim transaction for a claimed task. It returns
// stale=true if the task no longer matches its run (it is then simply
// dropped and the poller tries the next one).
type Handler func(ctx context.Context, tx persistence.Tx, task *state.Task) (result any, stale bool, err error)

// Config tunes long polling.
type Config struct {
	// LongPollTimeout is the longest a poll waits before returning empty (DF_LONG_POLL_TIMEOUT).
	LongPollTimeout time.Duration
	// RecheckInterval bounds the latency added by a lost notification.
	RecheckInterval time.Duration
}

// Engine is the matching engine.
type Engine struct {
	store persistence.Store
	cfg   Config
	log   *slog.Logger

	mu      sync.Mutex
	waiters map[string]map[chan struct{}]struct{} // task queue → waiting pollers
}

// New creates a matching engine.
func New(store persistence.Store, cfg Config, log *slog.Logger) *Engine {
	if cfg.LongPollTimeout <= 0 {
		cfg.LongPollTimeout = 60 * time.Second
	}
	if cfg.RecheckInterval <= 0 {
		cfg.RecheckInterval = time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &Engine{store: store, cfg: cfg, log: log, waiters: map[string]map[chan struct{}]struct{}{}}
}

// Run delivers notifications (task-queue names; "" = everything) to waiting
// pollers until ctx is done or the channel closes.
func (e *Engine) Run(ctx context.Context, notifications <-chan string) {
	for {
		select {
		case <-ctx.Done():
			return
		case q, ok := <-notifications:
			if !ok {
				return
			}
			e.wake(q)
		}
	}
}

func (e *Engine) wake(queue string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for q, ws := range e.waiters {
		if queue != "" && q != queue {
			continue
		}
		for w := range ws {
			select {
			case w <- struct{}{}:
			default:
			}
		}
	}
}

func (e *Engine) register(queue string) (chan struct{}, func()) {
	w := make(chan struct{}, 1)
	e.mu.Lock()
	if e.waiters[queue] == nil {
		e.waiters[queue] = map[chan struct{}]struct{}{}
	}
	e.waiters[queue][w] = struct{}{}
	e.mu.Unlock()
	return w, func() {
		e.mu.Lock()
		delete(e.waiters[queue], w)
		if len(e.waiters[queue]) == 0 {
			delete(e.waiters, queue)
		}
		e.mu.Unlock()
	}
}

// Poll waits up to the long-poll timeout (or until shortly before ctx's
// deadline) for a task on queue, runs handler on it inside the claim
// transaction and returns its result. A nil result with a nil error means
// no task arrived in time.
func (e *Engine) Poll(ctx context.Context, queue string, kind state.TaskKind, handler Handler) (any, error) {
	start := time.Now()
	res, err := e.poll(ctx, queue, kind, handler)
	result := "empty"
	switch {
	case err != nil:
		result = "error"
	case res != nil:
		result = "task"
	}
	telemetry.PollWait.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("queue", queue), attribute.String("kind", kind.String()), attribute.String("result", result)))
	return res, err
}

func (e *Engine) poll(ctx context.Context, queue string, kind state.TaskKind, handler Handler) (any, error) {
	deadline := time.Now().Add(e.cfg.LongPollTimeout)
	if d, ok := ctx.Deadline(); ok {
		// Answer "empty" a little before the caller gives up, so the
		// worker gets a clean response instead of DEADLINE_EXCEEDED.
		if early := d.Add(-500 * time.Millisecond); early.Before(deadline) {
			deadline = early
		}
	}
	pctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	wake, unregister := e.register(queue) // before the first claim: no lost wake-up
	defer unregister()
	recheck := time.NewTicker(e.cfg.RecheckInterval)
	defer recheck.Stop()

	for {
		res, claimed, stale, err := e.tryClaim(pctx, queue, kind, handler)
		switch {
		case err != nil && pctx.Err() != nil && ctx.Err() == nil:
			return nil, nil // our own long-poll deadline, not the caller's
		case err != nil:
			return nil, err
		case claimed && !stale:
			return res, nil
		case claimed && stale:
			continue // dropped a stale task; there may be more
		}
		select {
		case <-pctx.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, nil
		case <-wake:
		case <-recheck.C:
		}
	}
}

func (e *Engine) tryClaim(ctx context.Context, queue string, kind state.TaskKind, handler Handler) (res any, claimed, stale bool, err error) {
	if ctx.Err() != nil {
		return nil, false, false, ctx.Err()
	}
	var visibleAt time.Time
	err = e.store.WithTx(ctx, func(tx persistence.Tx) error {
		res, claimed, stale = nil, false, false // WithTx may re-run us
		task, err := tx.ClaimTask(ctx, queue, kind)
		if err != nil || task == nil {
			return err
		}
		claimed, visibleAt = true, task.VisibleAt
		res, stale, err = handler(ctx, tx, task)
		return err
	})
	if err == nil && claimed && !stale {
		telemetry.DispatchLatency.Record(ctx, max(time.Since(visibleAt), 0).Seconds(), metric.WithAttributes(
			attribute.String("queue", queue), attribute.String("kind", kind.String())))
		failpoint.Inject("after_claim_commit") // claimed and committed, never delivered
	}
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		e.log.Warn("task claim failed", "queue", queue, "kind", kind, "err", err)
	}
	return res, claimed, stale, err
}
