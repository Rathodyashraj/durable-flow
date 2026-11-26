package timer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/Rathodyashraj/durable-flow/internal/clock"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fakeSource struct {
	mu     sync.Mutex
	timers map[int64]state.TimerTask
}

func (f *fakeSource) add(id int64, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timers[id] = state.TimerTask{TimerTaskID: id, FireAt: at, RunID: uuid.Nil, Kind: state.TimerUserTimer}
}

func (f *fakeSource) LoadDue(_ context.Context, _ int32, before time.Time, _ int) ([]state.TimerTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []state.TimerTask
	for _, tt := range f.timers {
		if !tt.FireAt.After(before) {
			out = append(out, tt)
		}
	}
	return out, nil
}

type fakeFirer struct {
	src   *fakeSource
	fired chan int64
	fail  map[int64]int // fail the first N fires of an ID
	mu    sync.Mutex
}

func (f *fakeFirer) FireTimer(_ context.Context, tt state.TimerTask) error {
	f.mu.Lock()
	if f.fail[tt.TimerTaskID] > 0 {
		f.fail[tt.TimerTaskID]--
		f.mu.Unlock()
		return context.DeadlineExceeded
	}
	f.mu.Unlock()
	f.src.mu.Lock()
	delete(f.src.timers, tt.TimerTaskID) // consumed, like ClaimDueTimer
	f.src.mu.Unlock()
	f.fired <- tt.TimerTaskID
	return nil
}

// advanceUntil moves the fake clock in small steps until want fires.
func advanceUntil(t *testing.T, clk *clock.Fake, fired <-chan int64, want int64, step time.Duration, max int) {
	t.Helper()
	for range max {
		select {
		case id := <-fired:
			if id != want {
				t.Fatalf("fired %d, want %d", id, want)
			}
			return
		default:
		}
		clk.Advance(step)
		time.Sleep(2 * time.Millisecond) // let scheduler goroutines observe the tick
	}
	t.Fatalf("timer %d never fired", want)
}

func TestFiresInDeadlineOrderOnFakeClock(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	src := &fakeSource{timers: map[int64]state.TimerTask{}}
	src.add(2, start.Add(3*time.Second))
	src.add(1, start.Add(1*time.Second))
	src.add(3, start.Add(30*time.Second)) // outside the 5s window at first
	firer := &fakeFirer{src: src, fired: make(chan int64, 10), fail: map[int64]int{}}
	s := New(src, firer, clk, Config{Window: 5 * time.Second, Firers: 1}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	time.Sleep(20 * time.Millisecond)
	select {
	case id := <-firer.fired:
		t.Fatalf("timer %d fired before its deadline", id)
	default:
	}
	advanceUntil(t, clk, firer.fired, 1, 250*time.Millisecond, 20)
	advanceUntil(t, clk, firer.fired, 2, 250*time.Millisecond, 20)
	advanceUntil(t, clk, firer.fired, 3, time.Second, 40) // loaded once it enters the window
}

func TestFailedFireIsRetriedOnReload(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	src := &fakeSource{timers: map[int64]state.TimerTask{}}
	src.add(7, start)
	firer := &fakeFirer{src: src, fired: make(chan int64, 10), fail: map[int64]int{7: 2}}
	s := New(src, firer, clk, Config{Firers: 2}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	advanceUntil(t, clk, firer.fired, 7, 500*time.Millisecond, 40)
}

func TestNotifyLoadsNewTimerImmediately(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	src := &fakeSource{timers: map[int64]state.TimerTask{}}
	firer := &fakeFirer{src: src, fired: make(chan int64, 10), fail: map[int64]int{}}
	s := New(src, firer, clk, Config{ReloadInterval: time.Hour}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	time.Sleep(10 * time.Millisecond)
	src.add(9, start) // due now; the hourly reload would never see it in time
	s.Notify("0")
	select {
	case id := <-firer.fired:
		if id != 9 {
			t.Fatalf("fired %d", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NOTIFY did not trigger a load")
	}
}
