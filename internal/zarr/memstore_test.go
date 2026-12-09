package zarr

import (
	"context"
	"fmt"
	"sync"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// memStore is an in-memory store that logs every request.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	log     []string
}

func newMemStore() *memStore {
	return &memStore{objects: map[string][]byte{}}
}

func (s *memStore) record(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, fmt.Sprintf(format, args...))
}

func (s *memStore) object(key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, store.ErrNotFound
	}
	return data, nil
}

func (s *memStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.record("get %s", key)
	data, err := s.object(key)
	return append([]byte(nil), data...), err
}

func (s *memStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	s.record("range %s %d+%d", key, off, n)
	data, err := s.object(key)
	if err != nil {
		return nil, err
	}
	if off < 0 || n < 0 || off+n > int64(len(data)) {
		return nil, fmt.Errorf("range %d+%d outside %d bytes", off, n,
			len(data))
	}
	return append([]byte(nil), data[off:off+n]...), nil
}

func (s *memStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	s.record("suffix %s %d", key, n)
	data, err := s.object(key)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data[max(int64(len(data))-n, 0):]...), nil
}
