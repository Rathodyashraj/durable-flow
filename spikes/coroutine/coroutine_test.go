package coroutine

import (
	"errors"
	"slices"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// A fake workflow awaiting two futures resumes in code order, regardless of
// the order in which the dispatcher resolves them.
func TestFuturesResumeInCodeOrder(t *testing.T) {
	defer goleak.VerifyNone(t)

	var (
		f1, f2 Future[int]
		trace  []string
		result int
	)
	co := New(func(co *Coroutine) {
		trace = append(trace, "start")
		a, _ := f1.Get(co)
		trace = append(trace, "got f1")
		b, _ := f2.Get(co)
		trace = append(trace, "got f2")
		result = a + b
	})

	co.RunUntilBlocked()
	assertTrace(t, trace, "start")
	if co.Done() {
		t.Fatal("workflow finished before futures resolved")
	}

	// Resolve f2 first: the workflow is still parked on f1, so nothing moves.
	f2.Resolve(20, nil)
	co.RunUntilBlocked()
	assertTrace(t, trace, "start")

	f1.Resolve(1, nil)
	co.RunUntilBlocked()
	assertTrace(t, trace, "start", "got f1", "got f2")
	if !co.Done() {
		t.Fatal("workflow should have finished")
	}
	if result != 21 {
		t.Fatalf("result = %d, want 21", result)
	}
	if p := co.PanicValue(); p != nil {
		t.Fatalf("unexpected panic: %v", p)
	}
}

func TestFutureErrorIsReturned(t *testing.T) {
	defer goleak.VerifyNone(t)

	boom := errors.New("card declined")
	var f Future[string]
	var got error
	co := New(func(co *Coroutine) { _, got = f.Get(co) })
	co.RunUntilBlocked()
	f.Resolve("", boom)
	co.RunUntilBlocked()
	if !errors.Is(got, boom) {
		t.Fatalf("got %v, want %v", got, boom)
	}
}

// Evicting a blocked workflow unwinds it (running its defers) and its
// goroutine exits — goleak would fail otherwise.
func TestEvictBlockedWorkflowDoesNotLeak(t *testing.T) {
	defer goleak.VerifyNone(t)

	var never Future[int]
	var deferred, ranPastGet bool
	co := New(func(co *Coroutine) {
		defer func() { deferred = true }()
		_, _ = never.Get(co)
		ranPastGet = true
	})
	co.RunUntilBlocked()
	co.Evict()

	if !co.Done() {
		t.Fatal("evicted coroutine not done")
	}
	if !deferred {
		t.Fatal("workflow defers did not run during eviction")
	}
	if ranPastGet {
		t.Fatal("workflow code ran past Get after eviction")
	}
	if p := co.PanicValue(); p != nil {
		t.Fatalf("eviction reported as workflow panic: %v", p)
	}
	co.Evict() // idempotent
}

// Evicting a coroutine that never started must not run any workflow code.
func TestEvictBeforeStart(t *testing.T) {
	defer goleak.VerifyNone(t)

	ran := false
	co := New(func(*Coroutine) { ran = true })
	co.Evict()
	if ran {
		t.Fatal("workflow code ran during eviction of an unstarted coroutine")
	}
	if !co.Done() {
		t.Fatal("not done")
	}
}

// A panic in workflow code is captured for the dispatcher (which will fail the
// workflow task), not propagated to crash the worker.
func TestWorkflowPanicIsCaptured(t *testing.T) {
	defer goleak.VerifyNone(t)

	var f Future[int]
	co := New(func(co *Coroutine) {
		_, _ = f.Get(co)
		panic("nil map write")
	})
	co.RunUntilBlocked()
	f.Resolve(1, nil)
	co.RunUntilBlocked() // must not panic here

	if !co.Done() {
		t.Fatal("panicked coroutine not done")
	}
	if co.PanicValue() != "nil map write" {
		t.Fatalf("PanicValue = %v", co.PanicValue())
	}
	co.RunUntilBlocked() // no-op once done
}

// Many sequential awaits: exactly one goroutine runs at a time, so a plain
// (unsynchronised) counter shared with the dispatcher is race-free.
func TestManySteps(t *testing.T) {
	defer goleak.VerifyNone(t)

	const n = 1000
	futures := make([]Future[int], n)
	shared := 0
	co := New(func(co *Coroutine) {
		for i := range futures {
			v, _ := futures[i].Get(co)
			shared += v
		}
	})
	co.RunUntilBlocked()
	for i := range futures {
		shared++ // dispatcher writes while the workflow is parked
		futures[i].Resolve(1, nil)
		co.RunUntilBlocked()
	}
	if !co.Done() || shared != 2*n {
		t.Fatalf("done=%v shared=%d, want done and %d", co.Done(), shared, 2*n)
	}
}

func assertTrace(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("trace = %v, want %v", got, want)
	}
}
