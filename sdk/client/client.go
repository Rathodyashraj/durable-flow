// Package client starts, signals, cancels and inspects workflows.
//
//	c, _ := client.Dial(client.Options{HostPort: "http://localhost:7233"})
//	run, _ := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-1", TaskQueue: "payments"}, PaymentWorkflow, in)
//	var receipt Receipt
//	err := run.Get(ctx, &receipt)
package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

// Options configure a client.
type Options struct {
	// HostPort is the server URL, e.g. "http://localhost:7233".
	HostPort  string
	Namespace string // default "default"
	Identity  string // default "pid@hostname"
	// HTTPClient overrides the transport (default: HTTP/2 cleartext for gRPC).
	HTTPClient    connect.HTTPClient
	DataConverter converter.DataConverter
}

// Client talks to a DurableFlow server. It is safe for concurrent use.
type Client struct {
	svc      dfv1connect.WorkflowServiceClient
	ns       string
	identity string
	dc       converter.DataConverter
}

// Dial creates a client. No connection is made until the first call.
func Dial(o Options) (*Client, error) {
	if o.HostPort == "" {
		o.HostPort = "http://localhost:7233"
	}
	if !strings.Contains(o.HostPort, "://") {
		o.HostPort = "http://" + o.HostPort
	}
	if o.Namespace == "" {
		o.Namespace = "default"
	}
	if o.Identity == "" {
		host, _ := os.Hostname()
		o.Identity = fmt.Sprintf("%d@%s", os.Getpid(), host)
	}
	if o.DataConverter == nil {
		o.DataConverter = converter.Default()
	}
	if o.HTTPClient == nil {
		p := new(http.Protocols)
		p.SetUnencryptedHTTP2(true)
		o.HTTPClient = &http.Client{Transport: &http.Transport{Protocols: p, MaxIdleConnsPerHost: 64}}
	}
	// Propagates the caller's trace to the server; long polls are not traced.
	otelIC, err := otelconnect.NewInterceptor(otelconnect.WithFilter(func(_ context.Context, spec connect.Spec) bool {
		return !strings.Contains(spec.Procedure, "/Poll")
	}))
	if err != nil {
		return nil, err
	}
	return &Client{
		svc: dfv1connect.NewWorkflowServiceClient(o.HTTPClient, strings.TrimRight(o.HostPort, "/"),
			connect.WithGRPC(), connect.WithInterceptors(otelIC)),
		ns:       o.Namespace,
		identity: o.Identity,
		dc:       o.DataConverter,
	}, nil
}

// WorkflowService exposes the raw RPC client (used by the worker).
func (c *Client) WorkflowService() dfv1connect.WorkflowServiceClient { return c.svc }

// Namespace returns the client's namespace.
func (c *Client) Namespace() string { return c.ns }

// Identity returns the client's identity.
func (c *Client) Identity() string { return c.identity }

// DataConverter returns the client's data converter.
func (c *Client) DataConverter() converter.DataConverter { return c.dc }

// Retry calls fn until it succeeds, fails with a non-transient error, or ctx
// ends. Every mutating RPC is idempotent (request IDs, task tokens), so
// retrying UNAVAILABLE — including "commit outcome unknown" — is safe.
func Retry(ctx context.Context, fn func(context.Context) error) error {
	backoff := 50 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := fn(ctx)
		if err == nil || connect.CodeOf(err) != connect.CodeUnavailable || attempt >= 8 {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

// StartWorkflowOptions configure ExecuteWorkflow.
type StartWorkflowOptions struct {
	ID                  string // required: business key, e.g. "order-1042"
	TaskQueue           string // required
	RunTimeout          time.Duration
	WorkflowTaskTimeout time.Duration
	// RequestID makes the start idempotent across retries (default: random,
	// reused by this call's internal retries).
	RequestID string
}

// WorkflowRun is a handle to one run.
type WorkflowRun interface {
	GetID() string
	GetRunID() string
	// Get waits for the run to close and decodes its result into valuePtr.
	Get(ctx context.Context, valuePtr any) error
}

// ExecuteWorkflow starts workflow (a function or type name) with args.
func (c *Client) ExecuteWorkflow(ctx context.Context, o StartWorkflowOptions, workflow any, args ...any) (WorkflowRun, error) {
	name, ok := workflow.(string)
	if !ok {
		var err error
		if name, err = core.FuncName(workflow); err != nil {
			return nil, err
		}
	}
	input, err := converter.ToPayloads(c.dc, args...)
	if err != nil {
		return nil, err
	}
	if o.RequestID == "" {
		o.RequestID = uuid.NewString()
	}
	// The run's trace starts here: every later span for the run (workflow
	// tasks, activity attempts, timers) joins it through the start header.
	ctx, span := otel.Tracer("github.com/Rathodyashraj/durable-flow/sdk").Start(ctx, "StartWorkflow "+name,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("df.workflow_id", o.ID), attribute.String("df.task_queue", o.TaskQueue)))
	defer span.End()
	header := map[string]string{}
	propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(header))
	req := &dfv1.StartWorkflowExecutionRequest{
		Namespace: c.ns, WorkflowId: o.ID, WorkflowType: name, TaskQueue: o.TaskQueue,
		Input: input, RequestId: o.RequestID, Identity: c.identity, Header: header,
	}
	if o.RunTimeout > 0 {
		req.RunTimeout = durationpb.New(o.RunTimeout)
	}
	if o.WorkflowTaskTimeout > 0 {
		req.WorkflowTaskTimeout = durationpb.New(o.WorkflowTaskTimeout)
	}
	var runID string
	err = Retry(ctx, func(ctx context.Context) error {
		res, err := c.svc.StartWorkflowExecution(ctx, connect.NewRequest(req))
		if err == nil {
			runID = res.Msg.RunId
		}
		return err
	})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "start failed")
		return nil, err
	}
	span.SetAttributes(attribute.String("df.run_id", runID))
	return c.GetWorkflow(o.ID, runID), nil
}

// GetWorkflow returns a handle to a run (runID "" = latest).
func (c *Client) GetWorkflow(workflowID, runID string) WorkflowRun {
	return &run{c: c, id: workflowID, runID: runID}
}

type run struct {
	c         *Client
	id, runID string
}

func (r *run) GetID() string    { return r.id }
func (r *run) GetRunID() string { return r.runID }

// WorkflowExecutionError is returned by WorkflowRun.Get when the run did not
// complete successfully. Unwrap it to reach the workflow's own error.
type WorkflowExecutionError struct {
	WorkflowID, RunID string
	Status            dfv1.WorkflowExecutionStatus
	Cause             error
}

func (e *WorkflowExecutionError) Error() string {
	return fmt.Sprintf("workflow %s (run %s) %s: %v", e.WorkflowID, e.RunID,
		strings.ToLower(strings.TrimPrefix(e.Status.String(), "WORKFLOW_EXECUTION_STATUS_")), e.Cause)
}
func (e *WorkflowExecutionError) Unwrap() error { return e.Cause }

func (r *run) Get(ctx context.Context, valuePtr any) error {
	wait := 50 * time.Millisecond
	for {
		d, err := r.c.Describe(ctx, r.id, r.runID)
		if err != nil {
			return err
		}
		if d.GetStatus() != dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_RUNNING {
			r.runID = d.GetExecution().GetRunId()
			return r.decodeClose(ctx, d.GetStatus(), valuePtr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(wait*2, time.Second)
	}
}

func (r *run) decodeClose(ctx context.Context, status dfv1.WorkflowExecutionStatus, valuePtr any) error {
	events, err := r.c.History(ctx, r.id, r.runID)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		return errors.New("closed run has no history")
	}
	last := events[len(events)-1]
	fail := func(cause error) error {
		return &WorkflowExecutionError{WorkflowID: r.id, RunID: r.runID, Status: status, Cause: cause}
	}
	switch a := last.GetAttributes().(type) {
	case *dfv1.HistoryEvent_WorkflowExecutionCompleted:
		ps := a.WorkflowExecutionCompleted.GetResult().GetPayloads()
		if valuePtr == nil || len(ps) == 0 {
			return nil
		}
		return r.c.dc.FromPayload(ps[0], valuePtr)
	case *dfv1.HistoryEvent_WorkflowExecutionFailed:
		return fail(core.FromFailure(a.WorkflowExecutionFailed.GetFailure()))
	case *dfv1.HistoryEvent_WorkflowExecutionCanceled:
		return fail(core.ErrCanceled)
	case *dfv1.HistoryEvent_WorkflowExecutionTerminated:
		return fail(fmt.Errorf("terminated: %s", a.WorkflowExecutionTerminated.GetReason()))
	case *dfv1.HistoryEvent_WorkflowExecutionTimedOut:
		return fail(errors.New("run timeout exceeded"))
	default:
		return fail(fmt.Errorf("unexpected last event %T", a))
	}
}

// Describe returns a run's current state.
func (c *Client) Describe(ctx context.Context, workflowID, runID string) (*dfv1.WorkflowExecutionInfo, error) {
	var info *dfv1.WorkflowExecutionInfo
	err := Retry(ctx, func(ctx context.Context) error {
		res, err := c.svc.DescribeWorkflowExecution(ctx, connect.NewRequest(&dfv1.DescribeWorkflowExecutionRequest{
			Namespace: c.ns, Execution: &dfv1.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		}))
		if err == nil {
			info = res.Msg.Info
		}
		return err
	})
	return info, err
}

// History returns a run's full event history.
func (c *Client) History(ctx context.Context, workflowID, runID string) ([]*dfv1.HistoryEvent, error) {
	var (
		out   []*dfv1.HistoryEvent
		token []byte
	)
	for {
		var res *connect.Response[dfv1.GetWorkflowExecutionHistoryResponse]
		err := Retry(ctx, func(ctx context.Context) error {
			var err error
			res, err = c.svc.GetWorkflowExecutionHistory(ctx, connect.NewRequest(&dfv1.GetWorkflowExecutionHistoryRequest{
				Namespace: c.ns, Execution: &dfv1.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, NextPageToken: token,
			}))
			return err
		})
		if err != nil {
			return nil, err
		}
		out = append(out, res.Msg.Events...)
		if token = res.Msg.NextPageToken; len(token) == 0 {
			return out, nil
		}
	}
}

// SignalWorkflow sends signal name with arg. Retries deliver it once.
func (c *Client) SignalWorkflow(ctx context.Context, workflowID, runID, name string, arg any) error {
	input, err := converter.ToPayloads(c.dc, arg)
	if err != nil {
		return err
	}
	req := &dfv1.SignalWorkflowExecutionRequest{
		Namespace: c.ns, Execution: &dfv1.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		SignalName: name, Input: input, Identity: c.identity, RequestId: uuid.NewString(),
	}
	return Retry(ctx, func(ctx context.Context) error {
		_, err := c.svc.SignalWorkflowExecution(ctx, connect.NewRequest(req))
		return err
	})
}

// CancelWorkflow asks a run to cancel.
func (c *Client) CancelWorkflow(ctx context.Context, workflowID, runID string) error {
	req := &dfv1.RequestCancelWorkflowExecutionRequest{
		Namespace: c.ns, Execution: &dfv1.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		Identity: c.identity, RequestId: uuid.NewString(),
	}
	return Retry(ctx, func(ctx context.Context) error {
		_, err := c.svc.RequestCancelWorkflowExecution(ctx, connect.NewRequest(req))
		return err
	})
}

// TerminateWorkflow closes a run immediately.
func (c *Client) TerminateWorkflow(ctx context.Context, workflowID, runID, reason string) error {
	req := &dfv1.TerminateWorkflowExecutionRequest{
		Namespace: c.ns, Execution: &dfv1.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		Reason: reason, Identity: c.identity,
	}
	return Retry(ctx, func(ctx context.Context) error {
		_, err := c.svc.TerminateWorkflowExecution(ctx, connect.NewRequest(req))
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			return nil // already closed (e.g. a retried terminate that applied)
		}
		return err
	})
}
