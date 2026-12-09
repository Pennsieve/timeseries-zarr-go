package testutil

import (
	"context"
	"fmt"
	"sync"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// Request is one call that reached a CountingStore.
type Request struct {
	// Method is "Get", "GetRange", or "GetSuffix".
	Method string

	// Key is the object key.
	Key string

	// Off is the first byte of a GetRange request.
	Off int64

	// N is the length of a GetRange request or of a GetSuffix request.
	N int64
}

// String formats the request as "Method key", with the range after it.
func (r Request) String() string {
	switch r.Method {
	case "GetRange":
		return fmt.Sprintf("GetRange %s %d+%d", r.Key, r.Off, r.N)
	case "GetSuffix":
		return fmt.Sprintf("GetSuffix %s -%d", r.Key, r.N)
	}
	return r.Method + " " + r.Key
}

// CountingStore forwards every call to another store and records it. It is
// safe for concurrent use when the inner store is.
type CountingStore struct {
	inner store.Store

	mu       sync.Mutex
	requests []Request
}

// NewCountingStore returns a CountingStore over inner.
func NewCountingStore(inner store.Store) *CountingStore {
	return &CountingStore{inner: inner}
}

func (c *CountingStore) record(r Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, r)
}

// Requests returns a copy of the recorded requests in arrival order.
func (c *CountingStore) Requests() []Request {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Request(nil), c.requests...)
}

// Len returns the number of recorded requests.
func (c *CountingStore) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.requests)
}

// Reset forgets the recorded requests.
func (c *CountingStore) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = nil
}

// ByKey returns the recorded requests that name key, in arrival order.
func (c *CountingStore) ByKey(key string) []Request {
	var out []Request
	for _, r := range c.Requests() {
		if r.Key == key {
			out = append(out, r)
		}
	}
	return out
}

// Get implements store.Store.
func (c *CountingStore) Get(ctx context.Context, key string) ([]byte, error) {
	c.record(Request{Method: "Get", Key: key})
	return c.inner.Get(ctx, key)
}

// GetRange implements store.Store.
func (c *CountingStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	c.record(Request{Method: "GetRange", Key: key, Off: off, N: n})
	return c.inner.GetRange(ctx, key, off, n)
}

// GetSuffix implements store.Store.
func (c *CountingStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	c.record(Request{Method: "GetSuffix", Key: key, N: n})
	return c.inner.GetSuffix(ctx, key, n)
}
