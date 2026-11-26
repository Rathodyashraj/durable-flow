package history

import (
	"sync"

	"github.com/google/uuid"
)

// keyedMutex serialises same-run updates inside one replica, so goroutines
// queue here instead of piling up on the same Postgres row lock (each
// holding a pooled connection while they wait).
type keyedMutex struct {
	mu    sync.Mutex
	locks map[uuid.UUID]*keyedEntry
}

type keyedEntry struct {
	mu   sync.Mutex
	refs int
}

func newKeyedMutex() *keyedMutex { return &keyedMutex{locks: map[uuid.UUID]*keyedEntry{}} }

func (k *keyedMutex) lock(id uuid.UUID) func() {
	k.mu.Lock()
	e := k.locks[id]
	if e == nil {
		e = &keyedEntry{}
		k.locks[id] = e
	}
	e.refs++
	k.mu.Unlock()

	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		k.mu.Lock()
		if e.refs--; e.refs == 0 {
			delete(k.locks, id)
		}
		k.mu.Unlock()
	}
}
