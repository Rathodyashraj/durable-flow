// Package notify holds one dedicated Postgres connection that LISTENs on
// the engine's channels and fans notifications out to in-process
// subscribers. A connection blocked in LISTEN cannot run queries, so it
// lives outside the pool.
//
// Notifications are latency hints only: they can be lost (e.g. while
// reconnecting), so every subscriber also re-checks on a timer. After each
// (re)connect, every subscriber is woken once to cover the gap.
package notify

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Listener multiplexes LISTEN channels to subscribers.
type Listener struct {
	connString string
	channels   []string
	log        *slog.Logger

	mu    sync.Mutex
	subs  map[string]map[chan string]struct{}
	ready chan struct{}
	once  sync.Once
}

// New creates a listener for channels; call Run to start it.
func New(connString string, channels []string, log *slog.Logger) *Listener {
	if log == nil {
		log = slog.Default()
	}
	return &Listener{
		connString: connString, channels: channels, log: log,
		subs: map[string]map[chan string]struct{}{}, ready: make(chan struct{}),
	}
}

// Subscribe returns a channel receiving each notification's payload on
// channel (and "" after reconnects). Slow subscribers miss hints rather
// than block the listener. Call the returned func to unsubscribe.
func (l *Listener) Subscribe(channel string) (<-chan string, func()) {
	ch := make(chan string, 64)
	l.mu.Lock()
	if l.subs[channel] == nil {
		l.subs[channel] = map[chan string]struct{}{}
	}
	l.subs[channel][ch] = struct{}{}
	l.mu.Unlock()
	return ch, func() {
		l.mu.Lock()
		delete(l.subs[channel], ch)
		l.mu.Unlock()
	}
}

// Ready is closed once the first LISTEN succeeded.
func (l *Listener) Ready() <-chan struct{} { return l.ready }

func (l *Listener) publish(channel, payload string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for ch := range l.subs[channel] {
		select {
		case ch <- payload:
		default:
		}
	}
}

// Run listens until ctx is cancelled, reconnecting with backoff.
func (l *Listener) Run(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := l.session(ctx)
		if ctx.Err() != nil {
			return
		}
		l.log.Warn("notify listener disconnected; reconnecting", "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (l *Listener) session(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, l.connString)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	for _, ch := range l.channels {
		if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{ch}.Sanitize()); err != nil {
			return err
		}
	}
	l.once.Do(func() { close(l.ready) })
	for _, ch := range l.channels {
		l.publish(ch, "") // anything sent while we were down is lost: re-check
	}
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		l.publish(n.Channel, n.Payload)
	}
}
