package core

import (
	"testing"

	"go.uber.org/goleak"
)

// (TestMain with goleak.VerifyTestMain lives in replayer_test.go.)

func TestCoroutineResumesInCodeOrder(t *testing.T) {
	defer goleak.VerifyNone(t)
	var f1, f2 bool
	var trace []string
	var co *coroutine
	co = newCoroutine(func() {
		for !f1 {
			co.yield()
		}
		trace = append(trace, "f1")
		for !f2 {
			co.yield()
		}
		trace = append(trace, "f2")
	})
	co.runUntilBlocked()
	f2 = true
	co.runUntilBlocked()
	if len(trace) != 0 {
		t.Fatalf("ran past f1 before it resolved: %v", trace)
	}
	f1 = true
	co.runUntilBlocked()
	if !co.done || len(trace) != 2 {
		t.Fatalf("done=%v trace=%v", co.done, trace)
	}
}

func TestEvictUnwindsAndRunsDefers(t *testing.T) {
	defer goleak.VerifyNone(t)
	deferred := false
	var co *coroutine
	co = newCoroutine(func() {
		defer func() { deferred = true }()
		for {
			co.yield()
		}
	})
	co.runUntilBlocked()
	co.evict()
	if !co.done || !deferred || co.panicVal != nil {
		t.Fatalf("done=%v deferred=%v panic=%v", co.done, deferred, co.panicVal)
	}
}

// Workflow code that blocks again inside a defer while being evicted (e.g.
// a Future.Get in a deferred cleanup) must not leak its goroutine.
func TestEvictWhenDeferBlocksAgain(t *testing.T) {
	defer goleak.VerifyNone(t)
	var co *coroutine
	co = newCoroutine(func() {
		defer func() {
			co.yield() // would park forever without the evicted check
		}()
		co.yield()
	})
	co.runUntilBlocked()
	co.evict()
	if !co.done {
		t.Fatal("not done")
	}
}

func TestEvictBeforeStartRunsNothing(t *testing.T) {
	defer goleak.VerifyNone(t)
	ran := false
	co := newCoroutine(func() { ran = true })
	co.evict()
	if ran || !co.done {
		t.Fatalf("ran=%v done=%v", ran, co.done)
	}
}

func TestPanicIsCapturedWithStack(t *testing.T) {
	defer goleak.VerifyNone(t)
	co := newCoroutine(func() { panic("nil map") })
	co.runUntilBlocked()
	if co.panicVal != "nil map" || len(co.stack) == 0 {
		t.Fatalf("panic=%v stack=%d bytes", co.panicVal, len(co.stack))
	}
	co.runUntilBlocked() // no-op once done
}
