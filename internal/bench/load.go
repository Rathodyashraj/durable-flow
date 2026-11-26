// Package bench drives load against a DurableFlow cluster (Load) and checks
// the chaos invariants afterwards (Verify). cmd/dfbench and test/chaos are
// thin wrappers around it.
package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	loanapproval "github.com/Rathodyashraj/durable-flow/examples/loan_approval"
	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

// Kind is what a started workflow is expected to do.
type Kind string

const (
	KindPayment        Kind = "payment"         // good card: charge, wait, invoice
	KindPaymentDecline Kind = "payment_decline" // declined card: compensate, fail
	KindLoanApprove    Kind = "loan_approve"    // approval signal before the timer
	KindLoanReject     Kind = "loan_reject"     // rejection signal before the timer
	KindLoanTimeout    Kind = "loan_timeout"    // no signal: the durable timer fires
)

// Entry is one manifest line: a start the server acknowledged.
type Entry struct {
	ID        string    `json:"id"`
	Kind      Kind      `json:"kind"`
	StartedAt time.Time `json:"started_at"`
}

// LoadConfig configures an open-loop run.
type LoadConfig struct {
	Client   *client.Client
	Rate     float64       // workflow starts per second (open loop: not slowed by the system)
	Duration time.Duration // how long to keep starting
	Prefix   string        // workflow ID prefix; Verify scopes everything to it

	DeclineFraction float64       // of payments (default 0.1)
	LoanFraction    float64       // of all starts (default 0.2)
	PaymentWait     time.Duration // the payment's durable timer (default 2s)
	LoanWait        time.Duration // loan approval timeout (default 8s)
	// Give up on one start or signal after this long (default 2m). Starts
	// reuse their request ID, so a retry never creates a second run.
	OpTimeout time.Duration

	Manifest io.Writer // JSON lines of acknowledged starts
	Log      *slog.Logger
}

// LoadResult summarises a run.
type LoadResult struct {
	Scheduled     int64     `json:"scheduled"`
	Acknowledged  int64     `json:"acknowledged"`
	StartFailed   int64     `json:"start_failed"`
	SignalsSent   int64     `json:"signals_sent"`
	SignalsFailed int64     `json:"signals_failed"`
	MaxLag        Duration  `json:"max_start_lag"` // worst time from a start's slot to its acknowledgement
	Began         time.Time `json:"began"`
	Ended         time.Time `json:"ended"` // when the last start was scheduled
}

// Duration marshals as a human-readable string.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (c *LoadConfig) defaults() {
	if c.DeclineFraction == 0 {
		c.DeclineFraction = 0.1
	}
	if c.LoanFraction == 0 {
		c.LoanFraction = 0.2
	}
	if c.PaymentWait == 0 {
		c.PaymentWait = 2 * time.Second
	}
	if c.LoanWait == 0 {
		c.LoanWait = 8 * time.Second
	}
	if c.OpTimeout == 0 {
		c.OpTimeout = 2 * time.Minute
	}
	if c.Log == nil {
		c.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// Load starts workflows at a fixed rate until Duration passes or ctx ends,
// then waits for in-flight starts and signals (each bounded by OpTimeout).
func Load(ctx context.Context, cfg LoadConfig) (LoadResult, error) {
	cfg.defaults()
	if cfg.Rate <= 0 || cfg.Duration <= 0 || cfg.Prefix == "" || cfg.Client == nil {
		return LoadResult{}, errors.New("load: need Client, Prefix, Rate > 0 and Duration > 0")
	}
	l := &loader{cfg: cfg}
	res := LoadResult{Began: time.Now()}
	interval := time.Duration(float64(time.Second) / cfg.Rate)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	deadline := time.After(cfg.Duration)
	var wg sync.WaitGroup
	var n int64
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-deadline:
			break loop
		case slot := <-tick.C:
			n++
			id := fmt.Sprintf("%s-%06d", cfg.Prefix, n)
			wg.Add(1)
			go func() {
				defer wg.Done()
				l.one(ctx, id, l.pickKind(), slot) // outlives the start window, not ctx
			}()
		}
	}
	res.Ended = time.Now()
	res.Scheduled = n
	wg.Wait()
	res.Acknowledged = l.acked.Load()
	res.StartFailed = l.startFailed.Load()
	res.SignalsSent = l.signals.Load()
	res.SignalsFailed = l.signalsFailed.Load()
	res.MaxLag = Duration(l.maxLag.Load())
	return res, l.writeErr
}

type loader struct {
	cfg LoadConfig

	mu       sync.Mutex // guards Manifest
	writeErr error

	acked, startFailed, signals, signalsFailed atomic.Int64
	maxLag                                     atomic.Int64
}

func (l *loader) pickKind() Kind {
	r := rand.Float64()
	if r < l.cfg.LoanFraction {
		switch rand.IntN(3) {
		case 0:
			return KindLoanApprove
		case 1:
			return KindLoanReject
		default:
			return KindLoanTimeout
		}
	}
	if rand.Float64() < l.cfg.DeclineFraction {
		return KindPaymentDecline
	}
	return KindPayment
}

func (l *loader) one(ctx context.Context, id string, kind Kind, slot time.Time) {
	ctx, cancel := context.WithTimeout(ctx, l.cfg.OpTimeout)
	defer cancel()

	var (
		wfType string
		queue  string
		arg    any
	)
	switch kind {
	case KindPayment, KindPaymentDecline:
		card := "4242424242424242"
		if kind == KindPaymentDecline {
			card = fakepay.DeclineCard
		}
		wfType, queue = "PaymentWorkflow", paymentsaga.TaskQueue
		arg = paymentsaga.Order{
			ID:                id,
			Items:             []paymentsaga.Item{{SKU: "sku-1", Qty: 1}},
			Payment:           paymentsaga.Payment{AmountCents: 1000 + rand.Int64N(9000), Currency: "USD", Card: card},
			WaitBeforeInvoice: l.cfg.PaymentWait,
		}
	default:
		wfType, queue = "LoanWorkflow", loanapproval.TaskQueue
		arg = loanapproval.Application{ID: id, Applicant: "applicant-" + id, AmountCents: 500000, WaitFor: l.cfg.LoanWait}
	}

	// One request ID for every retry: the server deduplicates the start.
	opts := client.StartWorkflowOptions{ID: id, TaskQueue: queue, RequestID: id + "/start"}
	if err := retryUntil(ctx, func(ctx context.Context) error {
		_, err := l.cfg.Client.ExecuteWorkflow(ctx, opts, wfType, arg)
		return err
	}); err != nil {
		l.startFailed.Add(1)
		l.cfg.Log.Warn("start failed", "id", id, "err", err)
		return
	}
	now := time.Now()
	l.acked.Add(1)
	lag := int64(now.Sub(slot))
	for {
		cur := l.maxLag.Load()
		if lag <= cur || l.maxLag.CompareAndSwap(cur, lag) {
			break
		}
	}
	l.record(Entry{ID: id, Kind: kind, StartedAt: now})

	if kind != KindLoanApprove && kind != KindLoanReject {
		return
	}
	// Signal well before the approval timer fires.
	delay := time.Duration(float64(l.cfg.LoanWait) * (0.1 + 0.3*rand.Float64()))
	select {
	case <-ctx.Done():
		l.signalsFailed.Add(1)
		return
	case <-time.After(delay):
	}
	d := loanapproval.Decision{Approved: kind == KindLoanApprove, By: "dfbench", Reason: "load test"}
	if err := l.signal(ctx, id, d); err != nil {
		l.signalsFailed.Add(1)
		l.cfg.Log.Warn("signal failed", "id", id, "err", err)
		return
	}
	l.signals.Add(1)
}

// signal sends the approval with a fixed request ID so retries are
// deduplicated by the server.
func (l *loader) signal(ctx context.Context, id string, d loanapproval.Decision) error {
	input, err := converter.ToPayloads(l.cfg.Client.DataConverter(), d)
	if err != nil {
		return err
	}
	req := &dfv1.SignalWorkflowExecutionRequest{
		Namespace: l.cfg.Client.Namespace(), Execution: &dfv1.WorkflowExecution{WorkflowId: id},
		SignalName: loanapproval.ApprovalSignal, Input: input, Identity: "dfbench", RequestId: id + "/signal",
	}
	return retryUntil(ctx, func(ctx context.Context) error {
		_, err := l.cfg.Client.WorkflowService().SignalWorkflowExecution(ctx, connect.NewRequest(req))
		return err
	})
}

func (l *loader) record(e Entry) {
	if l.cfg.Manifest == nil {
		return
	}
	b, _ := json.Marshal(e)
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.cfg.Manifest.Write(append(b, '\n')); err != nil && l.writeErr == nil {
		l.writeErr = err
	}
}

// retryUntil retries transient failures (server down, Postgres paused,
// per-attempt timeouts) until ctx ends. Each attempt is bounded so a hung
// connection cannot stall the whole budget.
func retryUntil(ctx context.Context, fn func(context.Context) error) error {
	backoff := 100 * time.Millisecond
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := fn(attemptCtx)
		cancel()
		if err == nil || !transient(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-time.After(backoff + time.Duration(rand.Int64N(int64(backoff)))):
		}
		backoff = min(backoff*2, 3*time.Second)
	}
}

func transient(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded, connect.CodeUnknown, connect.CodeAborted, connect.CodeCanceled:
		return true
	}
	return false
}

// ReadManifest parses a JSON-lines manifest.
func ReadManifest(r io.Reader) ([]Entry, error) {
	var out []Entry
	dec := json.NewDecoder(r)
	for {
		var e Entry
		err := dec.Decode(&e)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("manifest line %d: %w", len(out)+1, err)
		}
		out = append(out, e)
	}
}
