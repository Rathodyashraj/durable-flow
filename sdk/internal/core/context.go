package core

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// Context is the workflow context. It is deliberately not a context.Context:
// it carries the run's state machine, and keeping the types apart stops
// workflow code from passing it to network or database code by accident.
type Context interface {
	Value(key any) any
	// Done is closed when this context is cancelled (e.g. the workflow was
	// asked to cancel). Use it with Selector.AddReceive or Receive.
	Done() ReceiveChannel
	// Err returns ErrCanceled once Done is closed, else nil.
	Err() error
	isWorkflowContext()
}

type stateKey struct{}
type activityOptionsKey struct{}

type rootContext struct{ st *workflowState }

func (c *rootContext) Value(key any) any {
	switch key {
	case stateKey{}:
		return c.st
	case cancelKey{}:
		return c.st.rootCancel
	}
	return nil
}
func (*rootContext) isWorkflowContext()     {}
func (c *rootContext) Done() ReceiveChannel { return cancelNodeOf(c).done }
func (c *rootContext) Err() error           { return cancelNodeOf(c).err() }

type valueContext struct {
	Context
	key, val any
}

func (c *valueContext) Value(key any) any {
	if c.key == key {
		return c.val
	}
	return c.Context.Value(key)
}
func (c *valueContext) Done() ReceiveChannel { return cancelNodeOf(c).done }
func (c *valueContext) Err() error           { return cancelNodeOf(c).err() }

// WithValue returns a child context carrying key → val.
func WithValue(parent Context, key, val any) Context {
	return &valueContext{Context: parent, key: key, val: val}
}

func stateOf(ctx Context) *workflowState {
	if ctx == nil {
		panic("workflow API called with a nil workflow.Context")
	}
	st, ok := ctx.Value(stateKey{}).(*workflowState)
	if !ok {
		panic("workflow API called outside a workflow")
	}
	return st
}

// RetryPolicy controls activity retries. Zero values mean server defaults.
type RetryPolicy struct {
	InitialInterval    time.Duration
	BackoffCoefficient float64
	MaximumInterval    time.Duration
	// MaximumAttempts: 0 means unlimited (bounded by ScheduleToCloseTimeout).
	MaximumAttempts    int32
	NonRetryableErrors []string
}

func (p *RetryPolicy) toProto() *dfv1.RetryPolicy {
	if p == nil {
		return nil
	}
	rp := &dfv1.RetryPolicy{
		BackoffCoefficient:     p.BackoffCoefficient,
		MaximumAttempts:        p.MaximumAttempts,
		NonRetryableErrorTypes: p.NonRetryableErrors,
	}
	if p.InitialInterval > 0 {
		rp.InitialInterval = durationpb.New(p.InitialInterval)
	}
	if p.MaximumInterval > 0 {
		rp.MaximumInterval = durationpb.New(p.MaximumInterval)
	}
	return rp
}

// ActivityOptions configure ExecuteActivity.
type ActivityOptions struct {
	// TaskQueue defaults to the workflow's task queue.
	TaskQueue string
	// ScheduleToCloseTimeout bounds all attempts together.
	ScheduleToCloseTimeout time.Duration
	// StartToCloseTimeout bounds a single attempt. At least one of
	// StartToCloseTimeout and ScheduleToCloseTimeout is required.
	StartToCloseTimeout time.Duration
	// HeartbeatTimeout: an attempt that does not heartbeat this often is
	// considered dead and retried. 0 disables heartbeat timeouts.
	HeartbeatTimeout time.Duration
	RetryPolicy      *RetryPolicy
}

func (o ActivityOptions) validate() error {
	switch {
	case o.StartToCloseTimeout < 0 || o.ScheduleToCloseTimeout < 0 || o.HeartbeatTimeout < 0:
		return fmt.Errorf("activity timeouts must not be negative")
	case o.StartToCloseTimeout == 0 && o.ScheduleToCloseTimeout == 0:
		return fmt.Errorf("activity options need StartToCloseTimeout or ScheduleToCloseTimeout")
	}
	return nil
}

// WithActivityOptions returns a context whose ExecuteActivity calls use o.
func WithActivityOptions(ctx Context, o ActivityOptions) Context {
	return WithValue(ctx, activityOptionsKey{}, o)
}

func activityOptionsOf(ctx Context) ActivityOptions {
	o, _ := ctx.Value(activityOptionsKey{}).(ActivityOptions)
	return o
}

// ActivityOptionsOf returns the activity options set on ctx.
func ActivityOptionsOf(ctx Context) ActivityOptions { return activityOptionsOf(ctx) }
