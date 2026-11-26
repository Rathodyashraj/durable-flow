// Package timer fires every deadline: user timers, activity timeouts,
// workflow-task timeouts and run timeouts.
//
// All deadlines live in timer_tasks. Per owned shard, the scheduler keeps
// only the next few seconds of them in a min-heap, reloading every second
// (and on NOTIFY df_timers). Due timers go to a pool of firers; each fire is
// an ordinary history-engine update that re-checks the timer still matches
// (lazy invalidation), so stale or duplicate fires are harmless. Postgres
// now() is the only clock deadlines are compared against: the scheduler's
// clock only decides when to try.
package timer

import (
	"container/heap"
	"context"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Rathodyashraj/durable-flow/internal/clock"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

// Source loads due timers (persistence, via a transaction).
type Source interface {
	LoadDue(ctx context.Context, shard int32, before time.Time, limit int) ([]state.TimerTask, error)
}

// Firer applies one timer (the history engine).
type Firer interface {
	FireTimer(ctx context.Context, tt state.TimerTask) error
}

// Config tunes the scheduler.
type Config struct {
	Shards         int32         // DF_SHARDS
	Window         time.Duration // DF_TIMER_WINDOW: how far ahead to load
	Firers         int           // DF_TIMER_FIRERS
	ReloadInterval time.Duration
	BatchSize      int
	// OnFired, if set, is called after each successful fire with its
	// lateness (fire time − deadline); used for metrics and tests.
	OnFired func(tt state.TimerTask, lateness time.Duration)
}

func (c *Config) defaults() {
	if c.Shards < 1 {
		c.Shards = 1
	}
	if c.Window <= 0 {
		c.Window = 5 * time.Second
	}
	if c.Firers <= 0 {
		c.Firers = 8
	}
	if c.ReloadInterval <= 0 {
		c.ReloadInterval = time.Second
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 1000
	}
}

// Scheduler runs the per-shard loops and the firer pool.
type Scheduler struct {
	src   Source
	firer Firer
	clock clock.Clock
	cfg   Config
	log   *slog.Logger

	mu    sync.Mutex
	known map[int64]bool // loaded into a heap or being fired
	wake  []chan struct{}
}

// New creates a scheduler.
func New(src Source, firer Firer, clk clock.Clock, cfg Config, log *slog.Logger) *Scheduler {
	cfg.defaults()
	if clk == nil {
		clk = clock.Real{}
	}
	if log == nil {
		log = slog.Default()
	}
	s := &Scheduler{src: src, firer: firer, clock: clk, cfg: cfg, log: log, known: map[int64]bool{}}
	for range cfg.Shards {
		s.wake = append(s.wake, make(chan struct{}, 1))
	}
	return s
}

// Notify wakes a shard's loader early (payload of a df_timers NOTIFY: the
// shard ID, or "" for all).
func (s *Scheduler) Notify(payload string) {
	if payload == "" {
		for _, w := range s.wake {
			poke(w)
		}
		return
	}
	if n, err := strconv.Atoi(payload); err == nil && n >= 0 && n < len(s.wake) {
		poke(s.wake[n])
	}
}

func poke(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Run fires timers for all shards until ctx is done.
func (s *Scheduler) Run(ctx context.Context) {
	fire := make(chan state.TimerTask, s.cfg.BatchSize)
	var wg sync.WaitGroup
	for range s.cfg.Firers {
		wg.Go(func() { s.firerLoop(ctx, fire) })
	}
	for shard := range s.cfg.Shards {
		wg.Go(func() { s.runShard(ctx, shard, fire) })
	}
	wg.Wait()
}

func (s *Scheduler) firerLoop(ctx context.Context, fire <-chan state.TimerTask) {
	for {
		select {
		case <-ctx.Done():
			return
		case tt := <-fire:
			err := s.firer.FireTimer(ctx, tt)
			if err != nil && ctx.Err() == nil {
				s.log.Warn("timer fire failed; will retry on reload", "kind", tt.Kind, "run_id", tt.RunID, "err", err)
			} else if err == nil && s.cfg.OnFired != nil {
				s.cfg.OnFired(tt, s.clock.Now().Sub(tt.FireAt))
			}
			s.mu.Lock()
			delete(s.known, tt.TimerTaskID) // a failed fire is picked up by the next reload
			s.mu.Unlock()
		}
	}
}

func (s *Scheduler) runShard(ctx context.Context, shard int32, fire chan<- state.TimerTask) {
	h := &timerHeap{}
	s.load(ctx, shard, h)
	reload := s.clock.After(s.cfg.ReloadInterval)
	for {
		var next <-chan time.Time
		if h.Len() > 0 {
			next = s.clock.After(h.peek().FireAt.Sub(s.clock.Now()))
		}
		select {
		case <-ctx.Done():
			return
		case <-reload:
			s.load(ctx, shard, h)
			reload = s.clock.After(s.cfg.ReloadInterval)
		case <-s.wake[shard]:
			s.load(ctx, shard, h)
		case <-next:
			now := s.clock.Now()
			for h.Len() > 0 && !h.peek().FireAt.After(now) {
				tt := heap.Pop(h).(state.TimerTask)
				select {
				case fire <- tt:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

func (s *Scheduler) load(ctx context.Context, shard int32, h *timerHeap) {
	due, err := s.src.LoadDue(ctx, shard, s.clock.Now().Add(s.cfg.Window), s.cfg.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			s.log.Warn("timer load failed", "shard", shard, "err", err)
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tt := range due {
		if !s.known[tt.TimerTaskID] {
			s.known[tt.TimerTaskID] = true
			heap.Push(h, tt)
		}
	}
}

// timerHeap is a min-heap by FireAt.
type timerHeap []state.TimerTask

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].FireAt.Equal(h[j].FireAt) {
		return h[i].TimerTaskID < h[j].TimerTaskID
	}
	return h[i].FireAt.Before(h[j].FireAt)
}
func (h timerHeap) Swap(i, j int)         { h[i], h[j] = h[j], h[i] }
func (h *timerHeap) Push(x any)           { *h = append(*h, x.(state.TimerTask)) }
func (h timerHeap) peek() state.TimerTask { return h[0] }
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

// ---- leadership ----

// LeaderLockID is the advisory-lock key for timer ownership.
const LeaderLockID int64 = 0x0df71e7 // "df timer"

// RunAsLeader runs fn only while this process holds the timer-ownership
// advisory lock, on a dedicated connection (a pooled one could be returned
// to the pool, silently keeping or dropping the lock). If the connection
// dies, Postgres releases the lock and another replica takes over; fn's
// context is cancelled here so we never act on lost ownership.
func RunAsLeader(ctx context.Context, connString string, log *slog.Logger, fn func(ctx context.Context)) {
	for ctx.Err() == nil {
		conn, err := pgx.Connect(ctx, connString)
		if err != nil {
			wait(ctx, 2*time.Second)
			continue
		}
		var got bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", LeaderLockID).Scan(&got); err != nil || !got {
			_ = conn.Close(context.WithoutCancel(ctx))
			wait(ctx, 2*time.Second)
			continue
		}
		log.Info("acquired timer ownership")
		lctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { fn(lctx) })
		for lctx.Err() == nil {
			wait(lctx, 2*time.Second)
			if lctx.Err() == nil {
				pctx, pcancel := context.WithTimeout(lctx, 2*time.Second)
				if err := conn.Ping(pctx); err != nil {
					log.Warn("lost timer ownership connection", "err", err)
					cancel()
				}
				pcancel()
			}
		}
		cancel()
		wg.Wait()
		_ = conn.Close(context.WithoutCancel(ctx)) // releases the lock
		log.Info("released timer ownership")
	}
}

func wait(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
