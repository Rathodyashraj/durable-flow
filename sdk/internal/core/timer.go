package core

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

type pendingTimer struct {
	id     string
	future *future
	cmd    *dfv1.Command
}

// NewTimer returns a future that is ready after d of workflow time. The
// timer is durable: it lives on the server and survives worker and server
// restarts. Cancelling ctx cancels the timer (its Get returns ErrCanceled).
func NewTimer(ctx Context, d time.Duration) Future {
	st := stateOf(ctx)
	f := &future{st: st}
	node := cancelNodeOf(ctx)
	if node.canceled {
		f.settle(nil, ErrCanceled)
		return f
	}
	if d <= 0 {
		f.settle(nil, nil)
		return f
	}
	id := st.nextSeq()
	cmd := &dfv1.Command{Attributes: &dfv1.Command_StartTimer{StartTimer: &dfv1.StartTimerCommand{
		TimerId: id, StartToFireTimeout: durationpb.New(d),
	}}}
	st.addCommand(cmd)
	pt := &pendingTimer{id: id, future: f, cmd: cmd}
	st.timers[id] = pt
	node.onCancel(func() { st.cancelTimer(pt) })
	return f
}

// Sleep blocks the workflow for d of workflow time (durably).
func Sleep(ctx Context, d time.Duration) error { return NewTimer(ctx, d).Get(ctx, nil) }

func (st *workflowState) cancelTimer(pt *pendingTimer) {
	if pt.future.ready {
		return
	}
	delete(st.timers, pt.id)
	if !st.removeUnsent(pt.cmd) {
		// Already on the server: ask it to cancel; ignore a racing TimerFired.
		st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_CancelTimer{CancelTimer: &dfv1.CancelTimerCommand{TimerId: pt.id}}})
		st.canceledTimers[pt.id] = true
	}
	pt.future.settle(nil, ErrCanceled)
}

// removeUnsent drops cmd if it is still in the current task's batch (it never
// reached the server, so there is nothing to cancel there). Deterministic:
// replay makes the same calls in the same order.
func (st *workflowState) removeUnsent(cmd *dfv1.Command) bool {
	for i, c := range st.commands {
		if c == cmd {
			st.commands = append(st.commands[:i], st.commands[i+1:]...)
			return true
		}
	}
	return false
}
