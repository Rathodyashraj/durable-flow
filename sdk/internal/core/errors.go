package core

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// Failure type names used on the wire for SDK error types.
const (
	failureTypeActivity = "ActivityError"
	failureTypeTimeout  = "TimeoutError"
	failureTypePanic    = "PanicError"
	failureTypeCanceled = "CanceledError"
)

// ApplicationError is an error raised by user code with a stable Type string
// that retry policies and workflow code can match on (e.g. "CardDeclined").
type ApplicationError struct {
	Message      string
	Type         string
	NonRetryable bool
	Cause        error
}

// NewApplicationError creates a retryable application error.
func NewApplicationError(message, errType string) *ApplicationError {
	return &ApplicationError{Message: message, Type: errType}
}

// NewNonRetryableApplicationError creates an error the retry policy will not retry.
func NewNonRetryableApplicationError(message, errType string, cause error) *ApplicationError {
	return &ApplicationError{Message: message, Type: errType, NonRetryable: true, Cause: cause}
}

func (e *ApplicationError) Error() string {
	var b strings.Builder
	b.WriteString(e.Message)
	if e.Type != "" {
		fmt.Fprintf(&b, " (type: %s", e.Type)
		if e.NonRetryable {
			b.WriteString(", non-retryable")
		}
		b.WriteString(")")
	}
	if e.Cause != nil {
		b.WriteString(": " + e.Cause.Error())
	}
	return b.String()
}

func (e *ApplicationError) Unwrap() error { return e.Cause }

// ActivityError is what Future.Get returns when an activity failed or timed
// out. Its Cause is the activity's own error (often an *ApplicationError).
type ActivityError struct {
	ActivityID       string
	ActivityType     string
	ScheduledEventID int64
	Cause            error
}

func (e *ActivityError) Error() string {
	if e.ActivityType == "" {
		return fmt.Sprintf("activity failed: %v", e.Cause)
	}
	return fmt.Sprintf("activity %s (id %s) failed: %v", e.ActivityType, e.ActivityID, e.Cause)
}

func (e *ActivityError) Unwrap() error { return e.Cause }

// TimeoutError reports which timeout expired.
type TimeoutError struct {
	TimeoutType dfv1.TimeoutType
	LastFailure error
}

func (e *TimeoutError) Error() string {
	s := "timeout: " + strings.TrimPrefix(e.TimeoutType.String(), "TIMEOUT_TYPE_")
	if e.LastFailure != nil {
		s += " (last failure: " + e.LastFailure.Error() + ")"
	}
	return s
}

func (e *TimeoutError) Unwrap() error { return e.LastFailure }

// PanicError wraps a panic in workflow or activity code.
type PanicError struct {
	Value      string
	StackTrace string
}

func (e *PanicError) Error() string { return "panic: " + e.Value }

// NonDeterminismError means workflow code produced different commands than
// its history recorded. The workflow task fails and the run waits safely
// until fixed code is deployed.
type NonDeterminismError struct {
	Message string
}

func (e *NonDeterminismError) Error() string { return "non-deterministic workflow: " + e.Message }

func nonDeterminism(format string, args ...any) error {
	return &NonDeterminismError{Message: fmt.Sprintf(format, args...)}
}

// ToFailure converts an error into its wire form.
func ToFailure(err error) *dfv1.Failure {
	if err == nil {
		return nil
	}
	var (
		appErr     *ApplicationError
		actErr     *ActivityError
		timeoutErr *TimeoutError
		panicErr   *PanicError
	)
	switch {
	case err == ErrCanceled: //nolint:errorlint // the sentinel itself
		return &dfv1.Failure{Message: "canceled", Type: failureTypeCanceled}
	case errors.As(err, &appErr) && appErr == err:
		return &dfv1.Failure{Message: appErr.Message, Type: appErr.Type, NonRetryable: appErr.NonRetryable, Cause: ToFailure(appErr.Cause)}
	case errors.As(err, &actErr) && actErr == err:
		return &dfv1.Failure{Message: actErr.Error(), Type: failureTypeActivity, Cause: ToFailure(actErr.Cause)}
	case errors.As(err, &timeoutErr) && timeoutErr == err:
		return &dfv1.Failure{Message: timeoutErr.TimeoutType.String(), Type: failureTypeTimeout, Cause: ToFailure(timeoutErr.LastFailure)}
	case errors.As(err, &panicErr) && panicErr == err:
		return &dfv1.Failure{Message: panicErr.Value, Type: failureTypePanic, StackTrace: panicErr.StackTrace}
	default:
		return &dfv1.Failure{Message: err.Error(), Type: reflect.TypeOf(err).String(), Generic: true, Cause: ToFailure(unwrapOne(err))}
	}
}

// unwrapOne follows single and multi-error (errors.Join) wrapping; for a
// multi-error the first error is treated as the cause.
func unwrapOne(err error) error {
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		if errs := u.Unwrap(); len(errs) > 0 {
			return errs[0]
		}
		return nil
	}
	return errors.Unwrap(err)
}

// remoteError is a decoded plain Go error: it keeps the message and stays
// transparent to errors.As / errors.Is, so callers reach typed causes.
type remoteError struct {
	message string
	cause   error
}

func (e *remoteError) Error() string { return e.message }
func (e *remoteError) Unwrap() error { return e.cause }

// FromFailure converts a wire failure back into an error that supports
// errors.As for *ApplicationError, *ActivityError, *TimeoutError, *PanicError.
func FromFailure(f *dfv1.Failure) error {
	if f == nil {
		return nil
	}
	cause := FromFailure(f.GetCause())
	if f.GetGeneric() {
		return &remoteError{message: f.GetMessage(), cause: cause}
	}
	switch f.GetType() {
	case failureTypeActivity:
		return &ActivityError{Cause: cause}
	case failureTypeTimeout:
		return &TimeoutError{TimeoutType: dfv1.TimeoutType(dfv1.TimeoutType_value[f.GetMessage()]), LastFailure: cause}
	case failureTypePanic:
		return &PanicError{Value: f.GetMessage(), StackTrace: f.GetStackTrace()}
	case failureTypeCanceled:
		return ErrCanceled
	default:
		return &ApplicationError{Message: f.GetMessage(), Type: f.GetType(), NonRetryable: f.GetNonRetryable(), Cause: cause}
	}
}
