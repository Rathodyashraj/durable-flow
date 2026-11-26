// Package coroutine is a Phase 0 throwaway spike: it proves that ordinary Go
// code can be paused at a blocking call (Future.Get) and resumed later by a
// dispatcher, with exactly one goroutine running at any moment, and that a
// paused workflow can be unwound without leaking its goroutine.
//
// This is the mechanism sdk/workflow will build on in Phase 2.
package coroutine

import "errors"

// errEvicted is panicked inside the workflow goroutine to unwind its stack.
var errEvicted = errors.New("workflow evicted")

// Coroutine runs fn on its own goroutine but only lets it make progress while
// the dispatcher is waiting in RunUntilBlocked. The two unbuffered channels
// are the hand-off: whoever is not holding the "baton" is parked on a receive,
// so no locks are needed and the race detector sees a clean happens-before.
type Coroutine struct {
	resume  chan struct{} // dispatcher -> workflow: "your turn"
	yielded chan struct{} // workflow -> dispatcher: "I blocked (or finished)"

	done     bool // fn returned, panicked, or was evicted
	evicted  bool // set by Evict before handing over the baton
	panicVal any  // a real panic in workflow code (not eviction)
}

// New creates a paused coroutine; fn does not run until RunUntilBlocked.
func New(fn func(co *Coroutine)) *Coroutine {
	c := &Coroutine{resume: make(chan struct{}), yielded: make(chan struct{})}
	go func() {
		defer func() {
			if r := recover(); r != nil && r != errEvicted {
				c.panicVal = r
			}
			c.done = true
			c.yielded <- struct{}{}
		}()
		<-c.resume
		if c.evicted { // evicted before it ever ran: never execute user code
			return
		}
		fn(c)
	}()
	return c
}

// RunUntilBlocked lets the workflow run until it yields or finishes.
func (c *Coroutine) RunUntilBlocked() {
	if c.done {
		return
	}
	c.resume <- struct{}{}
	<-c.yielded
}

// Yield is called from workflow code (inside Future.Get) to give control back
// to the dispatcher. It returns when the dispatcher resumes the workflow.
func (c *Coroutine) Yield() {
	c.yielded <- struct{}{}
	<-c.resume
	if c.evicted {
		panic(errEvicted)
	}
}

// Evict unwinds a blocked workflow so its goroutine exits. Deferred functions
// in workflow code run during the unwind.
func (c *Coroutine) Evict() {
	if c.done {
		return
	}
	c.evicted = true
	c.RunUntilBlocked()
}

// Done reports whether the workflow goroutine has exited.
func (c *Coroutine) Done() bool { return c.done }

// PanicValue returns the value of a panic raised by workflow code, or nil.
func (c *Coroutine) PanicValue() any { return c.panicVal }

// Future is a value the workflow waits on and the dispatcher resolves —
// in the real SDK, from an ActivityTaskCompleted or TimerFired event.
type Future[T any] struct {
	ready bool
	value T
	err   error
}

// Resolve is called by the dispatcher while the workflow is parked.
func (f *Future[T]) Resolve(v T, err error) {
	if f.ready {
		panic("future resolved twice")
	}
	f.ready, f.value, f.err = true, v, err
}

// IsReady reports whether the future has been resolved.
func (f *Future[T]) IsReady() bool { return f.ready }

// Get blocks the workflow (by yielding to the dispatcher) until resolved.
func (f *Future[T]) Get(co *Coroutine) (T, error) {
	for !f.ready {
		co.Yield()
	}
	return f.value, f.err
}
