package testutil

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// MemStore is a store.Store that holds its objects in a map. A test copies
// a fixture into a MemStore and edits it.
type MemStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

// NewMemStore returns an empty MemStore.
func NewMemStore() *MemStore {
	return &MemStore{objects: map[string][]byte{}}
}

// CopyDir returns a MemStore that holds a copy of every file below dir.
func CopyDir(tb testing.TB, dir string) *MemStore {
	tb.Helper()
	m := NewMemStore()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry,
		err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		m.objects[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		tb.Fatalf("testutil: copy %s: %v", dir, err)
	}
	return m
}

// Set stores a copy of data under key.
func (m *MemStore) Set(key string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = append([]byte{}, data...)
}

// Delete removes the object under key.
func (m *MemStore) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
}

// EditJSON decodes the JSON object under key, calls edit on it, and stores
// the result. Numbers keep their text through the edit.
func (m *MemStore) EditJSON(tb testing.TB, key string,
	edit func(doc map[string]any)) {
	tb.Helper()
	data, err := m.Get(context.Background(), key)
	if err != nil {
		tb.Fatalf("testutil: edit %s: %v", key, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		tb.Fatalf("testutil: edit %s: %v", key, err)
	}
	edit(doc)
	out, err := json.Marshal(doc)
	if err != nil {
		tb.Fatalf("testutil: edit %s: %v", key, err)
	}
	m.Set(key, out)
}

// Metadata returns the map of node paths to node documents in the
// consolidated metadata of a root zarr.json document.
func Metadata(tb testing.TB, doc map[string]any) map[string]any {
	tb.Helper()
	consolidated, ok := doc["consolidated_metadata"].(map[string]any)
	if !ok {
		tb.Fatal("testutil: no consolidated_metadata")
	}
	metadata, ok := consolidated["metadata"].(map[string]any)
	if !ok {
		tb.Fatal("testutil: no consolidated_metadata.metadata")
	}
	return metadata
}

// Node returns the document of a node of the consolidated metadata.
func Node(tb testing.TB, doc map[string]any, path string) map[string]any {
	tb.Helper()
	node, ok := Metadata(tb, doc)[path].(map[string]any)
	if !ok {
		tb.Fatalf("testutil: no node %q in the consolidated metadata", path)
	}
	return node
}

// Get implements store.Store.
func (m *MemStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, key)
	}
	return append([]byte{}, data...), nil
}

// GetRange implements store.Store.
func (m *MemStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	data, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if off < 0 || n < 0 || off > int64(len(data)) ||
		n > int64(len(data))-off {
		return nil, fmt.Errorf("testutil: range %d+%d of %s exceeds %d "+
			"bytes: %w", off, n, key, len(data), io.ErrUnexpectedEOF)
	}
	return data[off : off+n], nil
}

// GetSuffix implements store.Store.
func (m *MemStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	data, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, fmt.Errorf("testutil: negative suffix %d", n)
	}
	if n > int64(len(data)) {
		n = int64(len(data))
	}
	return data[int64(len(data))-n:], nil
}
