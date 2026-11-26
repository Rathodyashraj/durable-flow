package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

// Options configure a worker.
type Options struct {
	WorkflowPollers            int           // default 2
	ActivityPollers            int           // default 4
	MaxConcurrentWorkflowTasks int           // default 16
	MaxConcurrentActivities    int           // default 64
	ShutdownGrace              time.Duration // default 30s: time running activities get on Stop
	// StickyCacheSize is how many runs keep their workflow state in memory
	// between workflow tasks (default 1000; negative disables the cache).
	// A cached run replays only new events; a miss replays the full history.
	StickyCacheSize int
	Logger          *slog.Logger
}

func (o *Options) defaults() {
	if o.WorkflowPollers <= 0 {
		o.WorkflowPollers = 2
	}
	if o.ActivityPollers <= 0 {
		o.ActivityPollers = 4
	}
	if o.MaxConcurrentWorkflowTasks <= 0 {
		o.MaxConcurrentWorkflowTasks = 16
	}
	if o.MaxConcurrentActivities <= 0 {
		o.MaxConcurrentActivities = 64
	}
	if o.ShutdownGrace <= 0 {
		o.ShutdownGrace = 30 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.StickyCacheSize == 0 {
		o.StickyCacheSize = 1000
	}
}

// Worker polls one task queue and runs the workflows and activities
// registered on it. Workers never touch the database: everything they learn
// arrives in a task, and everything they decide leaves as a response.
type Worker struct {
	cache *stickyCache // nil when disabled
	c     *client.Client
	svc   dfv1connect.WorkflowServiceClient
	queue string
	opts  Options
	reg   *core.Registry
	dc    converter.DataConverter
	log   *slog.Logger

	started      atomic.Bool
	pollCtx      context.Context
	stopPolling  context.CancelFunc
	actCtx       context.Context // parent of every activity context
	stopActs     context.CancelFunc
	pollers      sync.WaitGroup
	wfTasks      sync.WaitGroup
	activities   sync.WaitGroup
	wfSlots      chan struct{}
	activitySlot chan struct{}
}

// New creates a worker for taskQueue.
func New(c *client.Client, taskQueue string, o Options) *Worker {
	o.defaults()
	var cache *stickyCache
	if o.StickyCacheSize > 0 {
		cache = newStickyCache(o.StickyCacheSize)
	}
	return &Worker{
		cache: cache,
		c:     c, svc: c.WorkflowService(), queue: taskQueue, opts: o, reg: core.NewRegistry(),
		dc: c.DataConverter(), log: o.Logger.With("task_queue", taskQueue),
		wfSlots: make(chan struct{}, o.MaxConcurrentWorkflowTasks), activitySlot: make(chan struct{}, o.MaxConcurrentActivities),
	}
}

// RegisterWorkflow registers fn under its function name. It panics on an
// invalid signature, so typos fail at startup, not at 3 a.m.
func (w *Worker) RegisterWorkflow(fn any) { w.RegisterWorkflowWithOptions(fn, RegisterOptions{}) }

// RegisterWorkflowWithOptions registers fn, e.g. under an explicit name.
func (w *Worker) RegisterWorkflowWithOptions(fn any, o RegisterOptions) {
	if err := w.reg.RegisterWorkflow(fn, o.Name); err != nil {
		panic(err)
	}
}

// RegisterActivity registers fn under its function name; panics if invalid.
func (w *Worker) RegisterActivity(fn any) { w.RegisterActivityWithOptions(fn, RegisterOptions{}) }

// RegisterActivityWithOptions registers fn, e.g. under an explicit name.
func (w *Worker) RegisterActivityWithOptions(fn any, o RegisterOptions) {
	if err := w.reg.RegisterActivity(fn, o.Name); err != nil {
		panic(err)
	}
}

// Start begins polling. It returns immediately.
func (w *Worker) Start() error {
	if !w.started.CompareAndSwap(false, true) {
		return errors.New("worker already started")
	}
	if len(w.reg.WorkflowTypes()) == 0 && len(w.reg.ActivityTypes()) == 0 {
		return errors.New("worker has nothing registered")
	}
	w.pollCtx, w.stopPolling = context.WithCancel(context.Background())
	w.actCtx, w.stopActs = context.WithCancel(context.Background())
	if len(w.reg.WorkflowTypes()) > 0 {
		for range w.opts.WorkflowPollers {
			w.pollers.Go(w.pollWorkflowTasks)
		}
	}
	if len(w.reg.ActivityTypes()) > 0 {
		for range w.opts.ActivityPollers {
			w.pollers.Go(w.pollActivityTasks)
		}
	}
	w.log.Info("worker started", "workflows", w.reg.WorkflowTypes(), "activities", w.reg.ActivityTypes())
	return nil
}

// Stop shuts down gracefully: stop polling, let workflow tasks finish, give
// activities ShutdownGrace, then cancel them. Anything left is recovered by
// server-side timeouts.
func (w *Worker) Stop() {
	if !w.started.Load() {
		return
	}
	w.stopPolling()
	w.pollers.Wait()
	w.wfTasks.Wait()
	done := make(chan struct{})
	go func() { w.activities.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.opts.ShutdownGrace):
		w.stopActs()
		<-done
	}
	w.stopActs()
	w.cache.clear()
	w.log.Info("worker stopped")
}

// Run starts the worker and blocks until interrupt fires, then stops it.
func (w *Worker) Run(interrupt <-chan os.Signal) error {
	if err := w.Start(); err != nil {
		return err
	}
	<-interrupt
	w.Stop()
	return nil
}

// InterruptCh returns a channel that receives SIGINT/SIGTERM.
func InterruptCh() <-chan os.Signal {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	return ch
}

// ---- polling ----

const pollRPCTimeout = 70 * time.Second // > the server's 60s long poll

// pollLoop acquires a slot before polling, so a busy worker never claims a
// task it cannot start immediately.
func (w *Worker) pollLoop(slots chan struct{}, poll func(context.Context) (bool, error)) {
	backoff := 100 * time.Millisecond
	for w.pollCtx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-w.pollCtx.Done():
			return
		}
		ctx, cancel := context.WithTimeout(w.pollCtx, pollRPCTimeout)
		got, err := poll(ctx)
		cancel()
		if !got {
			<-slots
		}
		if err != nil && w.pollCtx.Err() == nil {
			w.log.Warn("poll failed", "err", err, "retry_in", backoff)
			select {
			case <-w.pollCtx.Done():
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 5*time.Second)
			continue
		}
		backoff = 100 * time.Millisecond
	}
}

func (w *Worker) pollWorkflowTasks() {
	w.pollLoop(w.wfSlots, func(ctx context.Context) (bool, error) {
		res, err := w.svc.PollWorkflowTaskQueue(ctx, connect.NewRequest(&dfv1.PollWorkflowTaskQueueRequest{
			Namespace: w.c.Namespace(), TaskQueue: w.queue, Identity: w.c.Identity(),
		}))
		if err != nil || len(res.Msg.TaskToken) == 0 {
			return false, err
		}
		w.wfTasks.Go(func() {
			defer func() { <-w.wfSlots }()
			w.handleWorkflowTask(res.Msg)
		})
		return true, nil
	})
}

func (w *Worker) pollActivityTasks() {
	w.pollLoop(w.activitySlot, func(ctx context.Context) (bool, error) {
		res, err := w.svc.PollActivityTaskQueue(ctx, connect.NewRequest(&dfv1.PollActivityTaskQueueRequest{
			Namespace: w.c.Namespace(), TaskQueue: w.queue, Identity: w.c.Identity(),
		}))
		if err != nil || len(res.Msg.TaskToken) == 0 {
			return false, err
		}
		w.activities.Go(func() {
			defer func() { <-w.activitySlot }()
			w.handleActivityTask(res.Msg)
		})
		return true, nil
	})
}

// respond sends a completion with retries; a stale token (NOT_FOUND) means
// the server already moved on (e.g. our attempt timed out) and is ignored.
// respond keeps parent's trace (so the server's span joins it) but not its
// cancellation: the result must be delivered even if the activity's own
// context has ended.
func (w *Worker) respond(parent context.Context, what string, fn func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 30*time.Second)
	defer cancel()
	err := client.Retry(ctx, fn)
	switch {
	case err == nil:
	case connect.CodeOf(err) == connect.CodeNotFound:
		w.log.Info(what+": server no longer expects this task (stale)", "err", err)
	default:
		w.log.Warn(what+" failed; the server will time the task out and retry", "err", err)
	}
}

// ---- workflow tasks ----

func (w *Worker) handleWorkflowTask(t *dfv1.PollWorkflowTaskQueueResponse) {
	ctx, span := tracer().Start(runTrace(t.GetHeader()), "WorkflowTask "+t.GetWorkflowType(),
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("df.workflow_id", t.GetWorkflowExecution().GetWorkflowId()),
			attribute.String("df.run_id", t.GetWorkflowExecution().GetRunId()),
			attribute.Int("df.attempt", int(t.GetAttempt())),
			attribute.Int("df.history_events", len(t.GetHistory().GetEvents())),
		))
	defer span.End()
	start := time.Now()
	res, cached, err := w.process(core.WorkflowTask{
		Namespace:  w.c.Namespace(),
		WorkflowID: t.GetWorkflowExecution().GetWorkflowId(),
		RunID:      t.GetWorkflowExecution().GetRunId(),
		History:    t.GetHistory().GetEvents(),
	})
	span.SetAttributes(attribute.Bool("df.sticky_hit", cached))
	replayDuration().Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("workflow_type", t.GetWorkflowType()), attribute.Bool("cached", cached)))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "workflow task failed")
		cause := "WorkflowTaskError"
		var wte *core.WorkflowTaskError
		if errors.As(err, &wte) {
			cause = wte.Cause
		}
		w.log.Error("workflow task failed", "workflow_id", t.GetWorkflowExecution().GetWorkflowId(), "cause", cause, "err", err)
		w.respond(ctx, "RespondWorkflowTaskFailed", func(ctx context.Context) error {
			_, err := w.svc.RespondWorkflowTaskFailed(ctx, connect.NewRequest(&dfv1.RespondWorkflowTaskFailedRequest{
				Namespace: w.c.Namespace(), TaskToken: t.GetTaskToken(), Cause: cause, Failure: core.ToFailure(err), Identity: w.c.Identity(),
			}))
			return err
		})
		return
	}
	w.respond(ctx, "RespondWorkflowTaskCompleted", func(ctx context.Context) error {
		_, err := w.svc.RespondWorkflowTaskCompleted(ctx, connect.NewRequest(&dfv1.RespondWorkflowTaskCompletedRequest{
			Namespace: w.c.Namespace(), TaskToken: t.GetTaskToken(), Commands: res.Commands, Identity: w.c.Identity(),
		}))
		return err
	})
}

// process runs one workflow task, continuing the run's cached execution when
// the history allows it. Any problem on the cached path (a miss, or even an
// error) falls back to a full replay, so the cache can only save time, never
// change an outcome.
func (w *Worker) process(task core.WorkflowTask) (core.WorkflowTaskResult, bool, error) {
	if ex := w.cache.take(task.RunID); ex != nil {
		res, err := ex.Continue(task)
		if err == nil {
			stickyLookups().Add(context.Background(), 1, metric.WithAttributes(attribute.String("result", "hit")))
			if ex.Live() {
				w.cache.put(task.RunID, ex)
			} else {
				ex.Close()
			}
			return res, true, nil
		}
		ex.Close()
		if !errors.Is(err, core.ErrCacheMiss) {
			w.log.Warn("cached execution failed; replaying from the start", "run_id", task.RunID, "err", err)
		}
	}
	stickyLookups().Add(context.Background(), 1, metric.WithAttributes(attribute.String("result", "miss")))
	ex, res, err := core.NewExecution(w.reg, w.dc, task)
	if ex != nil {
		w.cache.put(task.RunID, ex)
	}
	return res, false, err
}

// ---- activity tasks ----

var (
	errCancelRequested = errors.New("activity cancellation requested")
	errLeaseLost       = errors.New("activity attempt is no longer current (timed out on the server)")
)

func (w *Worker) handleActivityTask(t *dfv1.PollActivityTaskQueueResponse) {
	timeout := t.GetStartToCloseTimeout().AsDuration()
	deadline := time.Now().Add(timeout)
	if s2c := t.GetScheduleToCloseTimeout().AsDuration(); s2c > 0 {
		if d := t.GetScheduledTime().AsTime().Add(s2c); d.Before(deadline) {
			deadline = d
		}
	}
	// The attempt's span joins the run's trace: across a worker crash,
	// attempt 1 (on the dead worker) and attempt 2 share one trace.
	sctx, span := tracer().Start(runTrace(t.GetHeader()), "Activity "+t.GetActivityType(),
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("df.workflow_id", t.GetWorkflowExecution().GetWorkflowId()),
			attribute.String("df.activity_id", t.GetActivityId()),
			attribute.Int("df.attempt", int(t.GetAttempt())),
		))
	defer span.End()
	ctx, cancelDeadline := context.WithDeadline(trace.ContextWithSpan(w.actCtx, span), deadline)
	defer cancelDeadline()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	hbTimeout := t.GetHeartbeatTimeout().AsDuration()
	hb := newHeartbeater(w, t.GetTaskToken(), hbTimeout, cancel)
	defer hb.stop()

	info := core.ActivityInfo{
		Namespace:        t.GetWorkflowNamespace(),
		WorkflowID:       t.GetWorkflowExecution().GetWorkflowId(),
		RunID:            t.GetWorkflowExecution().GetRunId(),
		WorkflowType:     t.GetWorkflowType(),
		ActivityID:       t.GetActivityId(),
		ActivityType:     t.GetActivityType(),
		TaskQueue:        w.queue,
		ScheduledEventID: t.GetScheduledEventId(),
		Attempt:          t.GetAttempt(),
		Deadline:         deadline,
		HeartbeatTimeout: hbTimeout,
	}
	actx := core.WithHeartbeat(core.WithActivityInfo(ctx, info), hb, t.GetHeartbeatDetails())
	result, err := core.RunActivity(actx, w.reg, w.dc, t.GetActivityType(), t.GetInput())
	hb.stop()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "activity attempt failed")
	}

	switch {
	case errors.Is(context.Cause(ctx), errLeaseLost):
		w.log.Info("dropping result of a superseded attempt", "activity", t.GetActivityType(), "attempt", t.GetAttempt())
	case err == nil:
		w.respond(sctx, "RespondActivityTaskCompleted", func(rctx context.Context) error {
			_, err := w.svc.RespondActivityTaskCompleted(rctx, connect.NewRequest(&dfv1.RespondActivityTaskCompletedRequest{
				Namespace: w.c.Namespace(), TaskToken: t.GetTaskToken(), Result: result, Identity: w.c.Identity(),
			}))
			return err
		})
	case errors.Is(context.Cause(ctx), errCancelRequested):
		w.respond(sctx, "RespondActivityTaskCanceled", func(rctx context.Context) error {
			_, err := w.svc.RespondActivityTaskCanceled(rctx, connect.NewRequest(&dfv1.RespondActivityTaskCanceledRequest{
				Namespace: w.c.Namespace(), TaskToken: t.GetTaskToken(), Identity: w.c.Identity(),
			}))
			return err
		})
	default:
		w.respond(sctx, "RespondActivityTaskFailed", func(rctx context.Context) error {
			_, err := w.svc.RespondActivityTaskFailed(rctx, connect.NewRequest(&dfv1.RespondActivityTaskFailedRequest{
				Namespace: w.c.Namespace(), TaskToken: t.GetTaskToken(), Failure: core.ToFailure(err), Identity: w.c.Identity(),
			}))
			return err
		})
	}
}

// heartbeater batches activity.RecordHeartbeat calls: it sends the latest
// details at most once per interval (0.8 × heartbeat timeout), and cancels
// the activity when the server says cancellation was requested or that this
// attempt is no longer current.
type heartbeater struct {
	w        *Worker
	token    []byte
	interval time.Duration
	cancel   context.CancelCauseFunc

	mu       sync.Mutex
	pending  *dfv1.Payloads
	dirty    bool
	lastSent time.Time
	kick     chan struct{}
	done     chan struct{}
	once     sync.Once
	wg       sync.WaitGroup
}

func newHeartbeater(w *Worker, token []byte, timeout time.Duration, cancel context.CancelCauseFunc) *heartbeater {
	interval := 10 * time.Second
	if timeout > 0 {
		interval = time.Duration(float64(timeout) * 0.8)
	}
	h := &heartbeater{w: w, token: token, interval: interval, cancel: cancel, kick: make(chan struct{}, 1), done: make(chan struct{})}
	h.wg.Go(h.loop)
	return h
}

// Record implements core.HeartbeatRecorder.
func (h *heartbeater) Record(details *dfv1.Payloads) {
	h.mu.Lock()
	h.pending, h.dirty = details, true
	due := time.Since(h.lastSent) >= h.interval
	h.mu.Unlock()
	if due {
		select {
		case h.kick <- struct{}{}:
		default:
		}
	}
}

func (h *heartbeater) loop() {
	tick := time.NewTicker(h.interval)
	defer tick.Stop()
	for {
		select {
		case <-h.done:
			return
		case <-h.kick:
		case <-tick.C:
		}
		h.mu.Lock()
		if !h.dirty {
			h.mu.Unlock()
			continue
		}
		details := h.pending
		h.dirty, h.lastSent = false, time.Now()
		h.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), max(h.interval, time.Second))
		res, err := h.w.svc.RecordActivityTaskHeartbeat(ctx, connect.NewRequest(&dfv1.RecordActivityTaskHeartbeatRequest{
			Namespace: h.w.c.Namespace(), TaskToken: h.token, Details: details, Identity: h.w.c.Identity(),
		}))
		cancel()
		switch {
		case connect.CodeOf(err) == connect.CodeNotFound:
			h.cancel(errLeaseLost)
		case err != nil:
			h.w.log.Debug("heartbeat failed", "err", err) // the next one may succeed
		case res.Msg.GetCancelRequested():
			h.cancel(errCancelRequested)
		}
	}
}

func (h *heartbeater) stop() {
	h.once.Do(func() { close(h.done) })
	h.wg.Wait()
}

var _ core.HeartbeatRecorder = (*heartbeater)(nil)
