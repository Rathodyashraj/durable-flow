// Package activity is the API for writing DurableFlow activities.
//
// Activities are ordinary Go functions that may have side effects. They run
// at least once, so make external effects idempotent: the pair
// (Info.WorkflowID, Info.ActivityID) is identical on every retry and makes a
// good idempotency key.
//
//	func ChargeCard(ctx context.Context, p Payment) (Charge, error) {
//	    info := activity.GetInfo(ctx)
//	    return psp.Charge(ctx, p, info.WorkflowID+"/"+info.ActivityID)
//	}
package activity

import (
	"context"

	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

type (
	// Info describes the running activity attempt.
	Info = core.ActivityInfo
	// ApplicationError is an error with a Type string that retry policies match on.
	ApplicationError = core.ApplicationError
)

// GetInfo returns the running activity's info. It panics outside an activity.
func GetInfo(ctx context.Context) Info { return core.GetActivityInfo(ctx) }

// NewApplicationError creates a retryable error with a matchable type.
func NewApplicationError(message, errType string) *ApplicationError {
	return core.NewApplicationError(message, errType)
}

// NewNonRetryableApplicationError creates an error that is never retried,
// e.g. a declined card.
func NewNonRetryableApplicationError(message, errType string, cause error) *ApplicationError {
	return core.NewNonRetryableApplicationError(message, errType, cause)
}

// RecordHeartbeat reports that the activity is alive, with optional
// progress details. Activities with a HeartbeatTimeout must call it more
// often than that timeout; it is also how they learn of cancellation
// (their context is cancelled after a heartbeat says so).
func RecordHeartbeat(ctx context.Context, details ...any) {
	core.RecordHeartbeat(ctx, converter.Default(), details...)
}

// HasHeartbeatDetails reports whether a previous attempt recorded progress.
func HasHeartbeatDetails(ctx context.Context) bool {
	return len(core.HeartbeatDetails(ctx).GetPayloads()) > 0
}

// GetHeartbeatDetails decodes the previous attempt's first heartbeat detail
// into valuePtr (resume where it left off).
func GetHeartbeatDetails(ctx context.Context, valuePtr any) error {
	ps := core.HeartbeatDetails(ctx).GetPayloads()
	if len(ps) == 0 {
		return nil
	}
	return converter.Default().FromPayload(ps[0], valuePtr)
}
