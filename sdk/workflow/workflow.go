// Package workflow is the API for writing DurableFlow workflows.
//
// Workflow code must be deterministic: on replay it has to make the same
// calls in the same order. Never use time.Now, time.Sleep, goroutines,
// randomness, map iteration order, or I/O directly; use Now, activities and
// (in later versions) Sleep, Go and SideEffect instead.
//
//	func PaymentWorkflow(ctx workflow.Context, in PaymentInput) (Receipt, error) {
//	    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
//	    var charge Charge
//	    if err := workflow.ExecuteActivity(ctx, ChargeCard, in.Payment).Get(ctx, &charge); err != nil {
//	        return Receipt{}, err
//	    }
//	    return Receipt{ChargeID: charge.ID}, nil
//	}
package workflow

import (
	"errors"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

type (
	// Context is the workflow context. It is deliberately not a context.Context.
	Context = core.Context
	// Future is the result of an asynchronous operation such as an activity.
	Future = core.Future
	// ActivityOptions configure ExecuteActivity.
	ActivityOptions = core.ActivityOptions
	// RetryPolicy controls activity retries.
	RetryPolicy = core.RetryPolicy
	// Info describes the running workflow.
	Info = core.WorkflowInfo

	// ApplicationError is an error with a Type string that retry policies
	// and workflow code can match on.
	ApplicationError = core.ApplicationError
	// ActivityError is returned by Future.Get when an activity failed or
	// timed out; errors.As it, or unwrap to the activity's own error.
	ActivityError = core.ActivityError
	// TimeoutError reports which activity timeout expired.
	TimeoutError = core.TimeoutError
	// PanicError wraps a panic raised by activity code.
	PanicError = core.PanicError
)

// ExecuteActivity schedules activity (a registered function or its type
// name) with args and returns a Future for its result.
func ExecuteActivity(ctx Context, activity any, args ...any) Future {
	return core.ExecuteActivity(ctx, activity, args...)
}

// WithActivityOptions returns a context whose ExecuteActivity calls use o.
func WithActivityOptions(ctx Context, o ActivityOptions) Context {
	return core.WithActivityOptions(ctx, o)
}

// WithValue returns a child context carrying key → val.
func WithValue(parent Context, key, val any) Context { return core.WithValue(parent, key, val) }

// Now returns deterministic workflow time (the current workflow task's time).
func Now(ctx Context) time.Time { return core.Now(ctx) }

// GetInfo returns information about the running workflow.
func GetInfo(ctx Context) Info { return core.GetWorkflowInfo(ctx) }

// IsReplaying reports whether workflow code is re-executing recorded history.
func IsReplaying(ctx Context) bool { return core.IsReplaying(ctx) }

// NewApplicationError creates a retryable error with a matchable type.
func NewApplicationError(message, errType string) *ApplicationError {
	return core.NewApplicationError(message, errType)
}

// NewNonRetryableApplicationError creates an error that is never retried.
func NewNonRetryableApplicationError(message, errType string, cause error) *ApplicationError {
	return core.NewNonRetryableApplicationError(message, errType, cause)
}

type (
	// ReceiveChannel receives signals (or ctx.Done) in history order.
	ReceiveChannel = core.ReceiveChannel
	// Selector waits on several futures/channels; picks deterministically.
	Selector = core.Selector
	// CancelFunc cancels a context created by WithCancel.
	CancelFunc = core.CancelFunc
)

// ErrCanceled is returned by blocking calls whose context was cancelled.
// Return it (or wrap it) after a cancellation request to close as CANCELED.
var ErrCanceled = core.ErrCanceled

// IsCanceledError reports whether err is (or wraps) ErrCanceled.
func IsCanceledError(err error) bool { return errors.Is(err, core.ErrCanceled) }

// Sleep blocks for d of workflow time. The timer is durable: it survives
// worker and server restarts, and fires late rather than never.
func Sleep(ctx Context, d time.Duration) error { return core.Sleep(ctx, d) }

// NewTimer returns a Future that becomes ready after d of workflow time.
func NewTimer(ctx Context, d time.Duration) Future { return core.NewTimer(ctx, d) }

// GetSignalChannel returns the channel that receives signals named name.
func GetSignalChannel(ctx Context, name string) ReceiveChannel {
	return core.GetSignalChannel(ctx, name)
}

// NewSelector creates a Selector.
func NewSelector(ctx Context) Selector { return core.NewSelector(ctx) }

// WithCancel returns a child context and a function that cancels it.
func WithCancel(parent Context) (Context, CancelFunc) { return core.WithCancel(parent) }

// NewDisconnectedContext returns a context that is not cancelled when
// parent is — for cleanup that must run after a cancellation request.
func NewDisconnectedContext(parent Context) Context { return core.NewDisconnectedContext(parent) }

// Version identifies one variant of a workflow-code change (see GetVersion).
type Version = core.Version

// DefaultVersion is returned for runs that reached a change point before the
// change was deployed.
const DefaultVersion = core.DefaultVersion

// GetVersion makes a code change safe for runs already in flight:
//
//	v := workflow.GetVersion(ctx, "add-fraud-check", workflow.DefaultVersion, 1)
//	if v == 1 {
//		// new step
//	}
//
// New runs record version 1 in history (a MarkerRecorded event) and take
// the new path; runs that passed this point before the change have no
// marker, get DefaultVersion and replay the old path deterministically.
// Once no old runs remain, raise minSupported to 1 and delete the old branch.
func GetVersion(ctx Context, changeID string, minSupported, maxSupported Version) Version {
	return core.GetVersion(ctx, changeID, minSupported, maxSupported)
}
