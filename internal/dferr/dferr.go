// Package dferr defines the sentinel errors shared by every server layer.
// Each sentinel maps to exactly one RPC status code in internal/frontend;
// wrap them with fmt.Errorf("...: %w", ErrX) to add context.
package dferr

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidArgument: the request is malformed. → INVALID_ARGUMENT
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrNotFound: the run, task or token does not exist (or is stale). → NOT_FOUND
	ErrNotFound = errors.New("not found")
	// ErrAlreadyStarted: an open run with this workflow ID exists. → ALREADY_EXISTS
	ErrAlreadyStarted = errors.New("workflow execution already started")
	// ErrFailedPrecondition: the run is not in a state that allows this. → FAILED_PRECONDITION
	ErrFailedPrecondition = errors.New("failed precondition")
	// ErrUnavailable: transient (database down, commit outcome unknown); the
	// caller should retry — every mutating RPC is idempotent. → UNAVAILABLE
	ErrUnavailable = errors.New("unavailable")
)

// InvalidArgument returns an error wrapping ErrInvalidArgument.
func InvalidArgument(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
}

// NotFound returns an error wrapping ErrNotFound.
func NotFound(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrNotFound, fmt.Sprintf(format, args...))
}
