package core

import "errors"

// ErrCanceled is returned by blocking workflow APIs whose context was
// cancelled. A workflow that returns it (or wraps it) after a cancellation
// request closes as CANCELED rather than FAILED.
var ErrCanceled = errors.New("canceled")

type cancelKey struct{}

// CancelFunc cancels a context created by WithCancel.
type CancelFunc func()

// cancelNode is one cancellation scope. Cancelling a node cancels its
// children and runs its callbacks (which emit cancel commands for timers
// and activities started under it), in registration order.
type cancelNode struct {
	st        *workflowState
	canceled  bool
	done      *channel
	children  []*cancelNode
	callbacks []func()
}

func newCancelNode(st *workflowState, parent *cancelNode) *cancelNode {
	n := &cancelNode{st: st, done: newChannel(st, "ctx.Done")}
	if parent != nil {
		parent.children = append(parent.children, n)
		if parent.canceled {
			n.cancel()
		}
	}
	return n
}

func (n *cancelNode) err() error {
	if n.canceled {
		return ErrCanceled
	}
	return nil
}

// onCancel runs fn when the scope is cancelled (immediately if it already is).
func (n *cancelNode) onCancel(fn func()) {
	if n.canceled {
		fn()
		return
	}
	n.callbacks = append(n.callbacks, fn)
}

func (n *cancelNode) cancel() {
	if n.canceled {
		return
	}
	n.canceled = true
	n.done.close()
	for _, fn := range n.callbacks {
		fn()
	}
	n.callbacks = nil
	for _, c := range n.children {
		c.cancel()
	}
}

func cancelNodeOf(ctx Context) *cancelNode {
	n, _ := ctx.Value(cancelKey{}).(*cancelNode)
	if n == nil {
		panic("workflow context has no cancellation scope")
	}
	return n
}

// WithCancel returns a child context that is cancelled when cancel is
// called or when the parent is cancelled.
func WithCancel(parent Context) (Context, CancelFunc) {
	st := stateOf(parent)
	n := newCancelNode(st, cancelNodeOf(parent))
	return WithValue(parent, cancelKey{}, n), n.cancel
}

// NewDisconnectedContext returns a context that keeps parent's values but is
// not cancelled when parent is. Use it for cleanup (saga compensations)
// that must run even after the workflow was asked to cancel.
func NewDisconnectedContext(parent Context) Context {
	st := stateOf(parent)
	return WithValue(parent, cancelKey{}, newCancelNode(st, nil))
}
