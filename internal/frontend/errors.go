package frontend

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/Rathodyashraj/durable-flow/internal/dferr"
)

// toConnect maps a domain error to a Connect error. Unknown errors become
// INTERNAL with a generic message; the detail is logged, not returned.
func (s *Service) toConnect(err error) error {
	if err == nil {
		return nil
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce
	}
	code := codeOf(err)
	if code == connect.CodeInternal {
		s.log.Error("internal error", "err", err)
		return connect.NewError(code, errors.New("internal error"))
	}
	return connect.NewError(code, err)
}

func codeOf(err error) connect.Code {
	switch {
	case errors.Is(err, dferr.ErrInvalidArgument):
		return connect.CodeInvalidArgument
	case errors.Is(err, dferr.ErrNotFound):
		return connect.CodeNotFound
	case errors.Is(err, dferr.ErrAlreadyStarted):
		return connect.CodeAlreadyExists
	case errors.Is(err, dferr.ErrFailedPrecondition):
		return connect.CodeFailedPrecondition
	case errors.Is(err, dferr.ErrUnavailable):
		return connect.CodeUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled
	default:
		return connect.CodeInternal
	}
}
