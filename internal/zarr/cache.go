package zarr

import (
	"container/list"
	"context"
	"errors"
	"sync"
)

const (
	// ShardIndexCacheBytes is the byte budget of the shard index cache of
	// a Reader. An index costs 16 bytes per slot plus 4 bytes.
	ShardIndexCacheBytes = 64 << 20

	// DefaultChunkCacheBytes is the byte budget of the decoded chunk cache
	// of a Reader created without options.
	DefaultChunkCacheBytes = 64 << 20
)

// lru is a least-recently-used map bounded by the summed cost of its
// entries. It is safe for concurrent use.
type lru[K comparable, V any] struct {
	budget int64

	mu    sync.Mutex
	used  int64
	order *list.List // front is the most recently used entry
	items map[K]*list.Element
}

type lruEntry[K comparable, V any] struct {
	key   K
	value V
	cost  int64
}

// newLRU returns a cache that holds entries of at most budget bytes
// together. A budget of 0 or less stores nothing.
func newLRU[K comparable, V any](budget int64) *lru[K, V] {
	return &lru[K, V]{
		budget: budget,
		order:  list.New(),
		items:  map[K]*list.Element{},
	}
}

func (c *lru[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*lruEntry[K, V]).value, true
}

// put stores value at the given cost and evicts the least recently used
// entries until the cache fits its budget. A value that costs more than the
// whole budget is not stored.
func (c *lru[K, V]) put(key K, value V, cost int64) {
	if cost > c.budget {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		entry := el.Value.(*lruEntry[K, V])
		c.used += cost - entry.cost
		entry.value, entry.cost = value, cost
		c.order.MoveToFront(el)
	} else {
		c.items[key] = c.order.PushFront(&lruEntry[K, V]{key, value, cost})
		c.used += cost
	}
	for c.used > c.budget {
		oldest := c.order.Back()
		entry := oldest.Value.(*lruEntry[K, V])
		c.order.Remove(oldest)
		delete(c.items, entry.key)
		c.used -= entry.cost
	}
}

// bytes returns the summed cost of the entries.
func (c *lru[K, V]) bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// len returns the number of entries.
func (c *lru[K, V]) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// flight runs one load per key at a time. Callers that ask for a key while
// a load runs wait for it and share its result.
type flight[K comparable, V any] struct {
	mu    sync.Mutex
	calls map[K]*call[V]
}

type call[V any] struct {
	done chan struct{}
	val  V
	err  error
}

var errLoadPanicked = errors.New("zarr: load panicked")

// do returns the result of fn for key. When another caller already runs a
// load for key, do waits for it instead. A caller whose context ends stops
// waiting and returns the context error. A caller whose own context is
// live runs the load again when the load it waited for ended with a
// context error, which belongs to the context of the caller that ran it.
func (f *flight[K, V]) do(ctx context.Context, key K,
	fn func() (V, error)) (V, error) {
	for {
		f.mu.Lock()
		if f.calls == nil {
			f.calls = map[K]*call[V]{}
		}
		c, running := f.calls[key]
		if !running {
			c = &call[V]{done: make(chan struct{})}
			f.calls[key] = c
			f.mu.Unlock()
			f.run(key, c, fn)
			return c.val, c.err
		}
		f.mu.Unlock()
		select {
		case <-c.done:
		case <-ctx.Done():
			var zero V
			return zero, ctx.Err()
		}
		if isContextError(c.err) && ctx.Err() == nil {
			continue
		}
		return c.val, c.err
	}
}

func (f *flight[K, V]) run(key K, c *call[V], fn func() (V, error)) {
	finished := false
	defer func() {
		if !finished {
			c.err = errLoadPanicked
		}
		f.mu.Lock()
		delete(f.calls, key)
		f.mu.Unlock()
		close(c.done)
	}()
	c.val, c.err = fn()
	finished = true
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
