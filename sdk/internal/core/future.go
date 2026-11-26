package core

import (
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// Future is the result of an asynchronous workflow operation.
type Future interface {
	// Get blocks the workflow until the result is ready, then decodes it
	// into valuePtr (which may be nil to ignore the value).
	Get(ctx Context, valuePtr any) error
	// IsReady reports whether Get would return without blocking.
	IsReady() bool
}

type future struct {
	st       *workflowState
	ready    bool
	readySeq int64 // history order in which it became ready (for Selector)
	value    *dfv1.Payloads
	err      error
}

func (f *future) IsReady() bool { return f.ready }

func (f *future) settle(value *dfv1.Payloads, err error) {
	if f.ready {
		panic("internal error: future settled twice")
	}
	f.ready, f.value, f.err = true, value, err
	f.readySeq = f.st.nextReadySeq()
}

func (f *future) Get(ctx Context, valuePtr any) error {
	st := stateOf(ctx)
	for !f.ready {
		st.co.yield() // control returns to the replayer here
	}
	if f.err != nil {
		return f.err
	}
	if valuePtr == nil {
		return nil
	}
	ps := f.value.GetPayloads()
	if len(ps) == 0 {
		return nil
	}
	return st.dc.FromPayload(ps[0], valuePtr)
}
