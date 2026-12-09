package zarr

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// slowStore holds every request for delay and records how many run at once.
type slowStore struct {
	store.Store
	delay   time.Duration
	active  atomic.Int64
	highest atomic.Int64

	// goroutines is the largest goroutine count seen during a request.
	goroutines atomic.Int64
}

func (s *slowStore) enter(ctx context.Context) error {
	n := s.active.Add(1)
	if g := int64(runtime.NumGoroutine()); g > s.goroutines.Load() {
		s.goroutines.Store(g)
	}
	for {
		h := s.highest.Load()
		if n <= h || s.highest.CompareAndSwap(h, n) {
			break
		}
	}
	select {
	case <-time.After(s.delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowStore) Get(ctx context.Context, key string) ([]byte, error) {
	defer s.active.Add(-1)
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

func (s *slowStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	defer s.active.Add(-1)
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	return s.Store.GetRange(ctx, key, off, n)
}

func (s *slowStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	defer s.active.Add(-1)
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	return s.Store.GetSuffix(ctx, key, n)
}

// settle waits for the goroutine count to fall to at most want.
func settle(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > want {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines remain, want at most %d",
				runtime.NumGoroutine(), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReadRowsLimitsConcurrentShardReads(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	for _, limit := range []int{1, 3} {
		slow := &slowStore{Store: mem, delay: 10 * time.Millisecond}
		reader := newTestReader(slow, limit)
		arr := reader.Array("arr", meta)
		got := make([]float32, 160)
		if err := ReadRows(context.Background(), arr, 0, 160, got); err != nil {
			t.Fatal(err)
		}
		if high := slow.highest.Load(); high > int64(limit) || high < 1 {
			t.Errorf("limit %d: %d requests at once", limit, high)
		}
		if limit > 1 && slow.highest.Load() < 2 {
			t.Errorf("limit %d: shards were not fetched concurrently", limit)
		}
	}
}

func TestReadRowsStartsNoMoreGoroutinesThanTheLimit(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	slow := &slowStore{Store: mem, delay: time.Millisecond}
	arr := newTestReader(slow, 2).Array("arr", meta)
	before := runtime.NumGoroutine()
	if err := ReadRows(context.Background(), arr, 0, 160,
		make([]float32, 160)); err != nil {
		t.Fatal(err)
	}
	if extra := slow.goroutines.Load() - int64(before); extra > 4 {
		t.Errorf("%d goroutines started for 10 shards, limit 2", extra)
	}
}

func TestReadRowsSharesTheLimitAcrossArrays(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	slow := &slowStore{Store: mem, delay: 10 * time.Millisecond}
	reader := newTestReader(slow, 2)
	errs := make(chan error, 3)
	for range 3 {
		go func() {
			arr := reader.Array("arr", meta)
			errs <- ReadRows(context.Background(), arr, 0, 160,
				make([]float32, 160))
		}()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if high := slow.highest.Load(); high > 2 {
		t.Errorf("%d requests at once, limit 2", high)
	}
}

func TestReadRowsStopsWhenTheContextIsCanceled(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	// Decode once so the decoder exists before the goroutines are counted.
	warm := newTestReader(mem, 1).Array("arr", meta)
	if err := ReadRows(context.Background(), warm, 0, 8,
		make([]float32, 8)); err != nil {
		t.Fatal(err)
	}
	before := runtime.NumGoroutine()

	slow := &slowStore{Store: mem, delay: time.Hour}
	arr := newTestReader(slow, 2).Array("arr", meta)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ReadRows(ctx, arr, 0, 160, make([]float32, 160))
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ReadRows did not return after cancel")
	}
	settle(t, before)
}

func TestReadRowsFailsFastOnACanceledContext(t *testing.T) {
	l := layout{rows: 16, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	arr := newTestReader(mem, 2).Array("arr", meta)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := ReadRows(ctx, arr, 0, 16, make([]float32, 16))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
	if len(mem.log) != 0 {
		t.Errorf("requests %q, want none", mem.log)
	}
}

func TestReadRowsLeavesNoGoroutineAfterAnError(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 2, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	warm := newTestReader(mem, 1).Array("arr", meta)
	if err := ReadRows(context.Background(), warm, 0, 8,
		make([]float32, 8)); err != nil {
		t.Fatal(err)
	}
	before := runtime.NumGoroutine()
	failing := &failStore{Store: mem, key: objectName(meta, 3),
		err: store.ErrForbidden}
	arr := newTestReader(failing, 2).Array("arr", meta)
	err := ReadRows(context.Background(), arr, 0, 160, make([]float32, 160))
	if !errors.Is(err, store.ErrForbidden) {
		t.Errorf("error = %v, want store.ErrForbidden", err)
	}
	settle(t, before)
}
