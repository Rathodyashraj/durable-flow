package worker

import (
	"container/list"
	"sync"

	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

// stickyCache keeps recently used workflow executions alive between
// workflow tasks, so a task replays only the events added since the last one
// instead of the whole history. It is an LRU bounded by size.
//
// An entry is taken out while a task uses it: two tasks for one run (e.g. a
// timed-out task and its retry) can never share state; the second simply
// misses and replays from the start.
type stickyCache struct {
	mu    sync.Mutex
	size  int
	lru   *list.List // front = most recent; values are *cacheEntry
	byRun map[string]*list.Element
}

type cacheEntry struct {
	runID string
	ex    *core.Execution
}

func newStickyCache(size int) *stickyCache {
	return &stickyCache{size: size, lru: list.New(), byRun: map[string]*list.Element{}}
}

// take removes and returns the run's execution, or nil.
func (c *stickyCache) take(runID string) *core.Execution {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byRun[runID]
	if !ok {
		return nil
	}
	c.lru.Remove(el)
	delete(c.byRun, runID)
	return el.Value.(*cacheEntry).ex
}

// put stores ex for runID, evicting the least recently used entries beyond
// the size limit. Evicted executions are closed (their goroutines unwound).
func (c *stickyCache) put(runID string, ex *core.Execution) {
	if c == nil {
		ex.Close()
		return
	}
	var evicted []*core.Execution
	c.mu.Lock()
	if old, ok := c.byRun[runID]; ok { // cannot normally happen: entries are taken while in use
		c.lru.Remove(old)
		evicted = append(evicted, old.Value.(*cacheEntry).ex)
	}
	c.byRun[runID] = c.lru.PushFront(&cacheEntry{runID: runID, ex: ex})
	for c.lru.Len() > c.size {
		el := c.lru.Back()
		c.lru.Remove(el)
		e := el.Value.(*cacheEntry)
		delete(c.byRun, e.runID)
		evicted = append(evicted, e.ex)
	}
	c.mu.Unlock()
	for _, e := range evicted {
		e.Close()
	}
}

// clear closes every cached execution.
func (c *stickyCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	var all []*core.Execution
	for el := c.lru.Front(); el != nil; el = el.Next() {
		all = append(all, el.Value.(*cacheEntry).ex)
	}
	c.lru.Init()
	c.byRun = map[string]*list.Element{}
	c.mu.Unlock()
	for _, ex := range all {
		ex.Close()
	}
}

func (c *stickyCache) len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}
