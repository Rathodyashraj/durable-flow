package core

import (
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// ReceiveChannel receives values (signals) in history order.
type ReceiveChannel interface {
	// Receive blocks until a value is available and decodes it into
	// valuePtr (may be nil). It returns false if the channel was closed.
	Receive(ctx Context, valuePtr any) (more bool)
	// ReceiveAsync receives without blocking; ok is false if nothing is queued.
	ReceiveAsync(valuePtr any) (ok bool)
	// Len reports how many values are queued.
	Len() int
	// Name is the signal name (or "ctx.Done").
	Name() string
}

type queued struct {
	value *dfv1.Payloads
	seq   int64 // history order in which it became available
}

type channel struct {
	st        *workflowState
	name      string
	items     []queued
	closed    bool
	closedSeq int64
}

func newChannel(st *workflowState, name string) *channel { return &channel{st: st, name: name} }

func (c *channel) Name() string { return c.name }
func (c *channel) Len() int     { return len(c.items) }

func (c *channel) push(v *dfv1.Payloads) {
	c.items = append(c.items, queued{value: v, seq: c.st.nextReadySeq()})
}

func (c *channel) close() {
	if !c.closed {
		c.closed, c.closedSeq = true, c.st.nextReadySeq()
	}
}

// readySeq is the history position at which a receive could proceed, or -1.
func (c *channel) readySeq() int64 {
	switch {
	case len(c.items) > 0:
		return c.items[0].seq
	case c.closed:
		return c.closedSeq
	}
	return -1
}

func (c *channel) Receive(ctx Context, valuePtr any) bool {
	st := stateOf(ctx)
	for len(c.items) == 0 && !c.closed {
		st.co.yield()
	}
	return c.ReceiveAsync(valuePtr) || !c.closed
}

func (c *channel) ReceiveAsync(valuePtr any) bool {
	if len(c.items) == 0 {
		return false
	}
	item := c.items[0]
	c.items = c.items[1:]
	if valuePtr != nil {
		if ps := item.value.GetPayloads(); len(ps) > 0 {
			if err := c.st.dc.FromPayload(ps[0], valuePtr); err != nil {
				panic(err) // a signal that cannot decode is a programming error; fails the task
			}
		}
	}
	return true
}

// GetSignalChannel returns the channel for signal name. Signals that arrived
// before the workflow asked for the channel are already queued in it.
func GetSignalChannel(ctx Context, name string) ReceiveChannel {
	return stateOf(ctx).signalChannel(name)
}

func (st *workflowState) signalChannel(name string) *channel {
	ch := st.signals[name]
	if ch == nil {
		ch = newChannel(st, name)
		st.signals[name] = ch
	}
	return ch
}
