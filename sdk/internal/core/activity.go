package core

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"time"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

// ActivityInfo describes the running activity attempt.
type ActivityInfo struct {
	Namespace        string
	WorkflowID       string
	RunID            string
	WorkflowType     string
	ActivityID       string // identical on every retry: use WorkflowID+"/"+ActivityID as an idempotency key
	ActivityType     string
	TaskQueue        string
	ScheduledEventID int64
	Attempt          int32 // 1-based
	Deadline         time.Time
	HeartbeatTimeout time.Duration
}

type activityInfoKey struct{}

// WithActivityInfo attaches info to an activity's context.
func WithActivityInfo(ctx context.Context, info ActivityInfo) context.Context {
	return context.WithValue(ctx, activityInfoKey{}, info)
}

// GetActivityInfo returns the info of the activity running with ctx.
// It panics when called outside an activity.
func GetActivityInfo(ctx context.Context) ActivityInfo {
	info, ok := ctx.Value(activityInfoKey{}).(ActivityInfo)
	if !ok {
		panic("activity.GetInfo called outside an activity")
	}
	return info
}

// RunActivity decodes input, calls the registered activity, and encodes
// its result. Panics are returned as *PanicError, never propagated.
func RunActivity(ctx context.Context, reg *Registry, dc converter.DataConverter, activityType string, input *dfv1.Payloads) (result *dfv1.Payloads, err error) {
	f, ok := reg.activity(activityType)
	if !ok {
		return nil, NewNonRetryableApplicationError(
			fmt.Sprintf("activity type %q is not registered on this worker", activityType), "ActivityNotRegistered", nil)
	}
	args, err := decodeArgs(dc, f, input)
	if err != nil {
		return nil, NewNonRetryableApplicationError(err.Error(), "ArgumentDecodeError", errArgumentDecode)
	}
	if f.hasCtx {
		args = append([]reflect.Value{reflect.ValueOf(ctx)}, args...)
	}
	defer func() {
		if p := recover(); p != nil {
			result, err = nil, &PanicError{Value: fmt.Sprint(p), StackTrace: string(debug.Stack())}
		}
	}()
	return encodeResults(dc, f.fn.Call(args))
}

// HeartbeatRecorder is installed in an activity's context by the worker.
type HeartbeatRecorder interface {
	Record(details *dfv1.Payloads)
}

type heartbeatKey struct{}
type heartbeatDetailsKey struct{}

// WithHeartbeat attaches a recorder and the previous attempt's details.
func WithHeartbeat(ctx context.Context, r HeartbeatRecorder, previous *dfv1.Payloads) context.Context {
	ctx = context.WithValue(ctx, heartbeatKey{}, r)
	return context.WithValue(ctx, heartbeatDetailsKey{}, previous)
}

// RecordHeartbeat reports progress (and liveness) for the running attempt.
// It is cheap: the worker sends at most one heartbeat per ~0.8×timeout.
func RecordHeartbeat(ctx context.Context, dc converter.DataConverter, details ...any) {
	r, _ := ctx.Value(heartbeatKey{}).(HeartbeatRecorder)
	if r == nil {
		return // not running under a worker (e.g. the testsuite)
	}
	p, err := converter.ToPayloads(dc, details...)
	if err != nil {
		return
	}
	r.Record(p)
}

// HeartbeatDetails returns details recorded by a previous attempt, if any.
func HeartbeatDetails(ctx context.Context) *dfv1.Payloads {
	p, _ := ctx.Value(heartbeatDetailsKey{}).(*dfv1.Payloads)
	return p
}
