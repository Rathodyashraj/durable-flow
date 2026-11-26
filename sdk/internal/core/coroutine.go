// Package core is the SDK engine: the coroutine that pauses workflow code,
// the per-run workflow state machine, the replayer and the type registry.
// Public packages (sdk/workflow, sdk/activity, sdk/worker, sdk/testsuite)
// are thin facades over it.
package core

import (
	"errors"
	"runtime/debug"
)

// errEvicted is panicked inside the workflow goroutine to unwind its stack.
var errEvicted = errors.New("workflow evicted")

// coroutine runs workflow code on its own goroutine but only while the
// dispatcher is waiting in runUntilBlocked. Two unbuffered channels hand a
// baton back and forth, so exactly one side runs at a time: the state
// machine needs no locks and the race detector sees clean happens-before.
type coroutine struct {
	resume  chan struct{}
	yielded chan struct{}

	done     bool
	evicted  bool
	panicVal any
	stack    []byte
}

func newCoroutine(fn func()) *coroutine {
	c := &coroutine{resume: make(chan struct{}), yielded: make(chan struct{})}
	go func() {
		defer func() {
			if r := recover(); r != nil && r != errEvicted { //nolint:errorlint // identity check on sentinel
				c.panicVal = r
				c.stack = debug.Stack()
			}
			c.done = true
			c.yielded <- struct{}{}
		}()
		<-c.resume
		if c.evicted {
			return // evicted before it ever ran: never execute user code
		}
		fn()
	}()
	return c
}

// runUntilBlocked lets the workflow run until it yields or finishes.
func (c *coroutine) runUntilBlocked() {
	if c.done {
		return
	}
	c.resume <- struct{}{}
	<-c.yielded
}

// yield parks the workflow and gives the baton back to the dispatcher.
func (c *coroutine) yield() {
	if c.evicted {
		// Workflow code blocked again while unwinding (e.g. Future.Get in a
		// defer). Keep unwinding instead of parking, or the goroutine leaks.
		panic(errEvicted)
	}
	c.yielded <- struct{}{}
	<-c.resume
	if c.evicted {
		panic(errEvicted)
	}
}

// evict unwinds a blocked workflow so its goroutine exits.
func (c *coroutine) evict() {
	if c.done {
		return
	}
	c.evicted = true
	c.runUntilBlocked()
}
