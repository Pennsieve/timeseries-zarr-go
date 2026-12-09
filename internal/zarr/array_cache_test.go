package zarr

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

const bigCache = 1 << 20

// readWindow reads rows [start, stop) of a float32 array and checks them.
func readWindow(t *testing.T, a *Array, l layout, start, stop int64) {
	t.Helper()
	got := make([]float32, (stop-start)*l.rowWidth())
	if err := ReadRows(context.Background(), a, start, stop, got); err != nil {
		t.Fatalf("ReadRows(%d, %d): %v", start, stop, err)
	}
	want := expected(l, floatValue)
	w := l.rowWidth()
	if !sameElements(got, want[start*w:stop*w]) {
		t.Fatalf("ReadRows(%d, %d) returned the wrong rows", start, stop)
	}
}

func methods(requests []testutil.Request) []string {
	var out []string
	for _, r := range requests {
		out = append(out, r.Method)
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestReadRowsWarmPatternIsOneRangePerShard(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	// The chunk cache is off, so a repeated read fetches the chunks again
	// but finds every index in the cache.
	reader := NewReader(counting, &ReaderOptions{})
	arr := reader.Array("arr", meta)

	readWindow(t, arr, l, 8, 100)
	cold := counting.Len()
	if cold != 2+1+1+2 { // two shards by suffix and range, two whole
		t.Fatalf("cold read sent %d requests: %v", cold, counting.Requests())
	}
	counting.Reset()
	readWindow(t, arr, l, 8, 100)
	for _, key := range []string{"arr/c/0", "arr/c/1", "arr/c/2", "arr/c/3"} {
		got := methods(counting.ByKey(key))
		if !equalStrings(got, []string{"GetRange"}) {
			t.Errorf("%s: warm requests %v, want one GetRange", key, got)
		}
	}
	if counting.Len() != 4 {
		t.Errorf("warm read sent %d requests, want 4: %v", counting.Len(),
			counting.Requests())
	}
}

func TestReadRowsRepeatedReadSendsNothingWhenChunksAreCached(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	arr := NewReader(counting, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	readWindow(t, arr, l, 0, 160)
	if counting.Len() == 0 {
		t.Fatal("the cold read sent no request")
	}
	counting.Reset()
	readWindow(t, arr, l, 0, 160)
	readWindow(t, arr, l, 5, 77)
	if counting.Len() != 0 {
		t.Errorf("repeated reads sent %v, want none", counting.Requests())
	}
}

func TestReadRowsFetchesOnlyTheChunksTheCacheLacks(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	arr := NewReader(counting, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	readWindow(t, arr, l, 8, 24) // slots 1 and 2 of shard 0
	counting.Reset()
	readWindow(t, arr, l, 0, 32) // adds slots 0 and 3
	got := counting.Requests()
	if len(got) != 1 || got[0].Method != "GetRange" {
		t.Fatalf("requests %v, want one GetRange and no suffix", got)
	}
	object := mem.objects["arr/c/0"]
	index, err := ParseShardIndex(object[len(object)-68:], 4)
	if err != nil {
		t.Fatal(err)
	}
	o0, l0, _ := index.Entry(0)
	o3, l3, _ := index.Entry(3)
	if got[0].Off != min(o0, o3) || got[0].Off+got[0].N != max(o0+l0,
		o3+l3) {
		t.Errorf("range %v, want the span of slots 0 and 3", got[0])
	}
}

func TestReadRowsEvictsChunksOverTheBudget(t *testing.T) {
	// A decoded chunk holds 8 float32 values: 32 bytes. The cache holds two.
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	arr := NewReader(counting, &ReaderOptions{ChunkCacheBytes: 64}).
		Array("arr", meta)

	for chunk := range int64(3) {
		readWindow(t, arr, l, chunk*8, chunk*8+8)
	}
	counting.Reset()
	readWindow(t, arr, l, 16, 24) // the newest chunk is cached
	if counting.Len() != 0 {
		t.Errorf("cached chunk sent %v", counting.Requests())
	}
	readWindow(t, arr, l, 0, 8) // the oldest chunk was evicted
	if got := methods(counting.Requests()); !equalStrings(got,
		[]string{"GetRange"}) {
		t.Errorf("evicted chunk sent %v, want one GetRange", got)
	}
}

// flakyStore fails the next request of the given method with err.
type flakyStore struct {
	store.Store
	err      error
	method   string
	failures atomic.Int64
}

func (f *flakyStore) fail(method string) bool {
	return f.method == method && f.failures.Add(-1) >= 0
}

func (f *flakyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.fail("Get") {
		return nil, f.err
	}
	return f.Store.Get(ctx, key)
}

func (f *flakyStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	if f.fail("GetRange") {
		return nil, f.err
	}
	return f.Store.GetRange(ctx, key, off, n)
}

func (f *flakyStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	if f.fail("GetSuffix") {
		return nil, f.err
	}
	return f.Store.GetSuffix(ctx, key, n)
}

func TestReadRowsDoesNotCacheFailedLoads(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	tests := []struct {
		name        string
		start, stop int64
		method      string
	}{
		{"whole shard", 0, 32, "Get"},
		{"index", 8, 24, "GetSuffix"},
		{"range after a cached index", 8, 24, "GetRange"},
	}
	boom := errors.New("boom")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta, mem := buildArray(t, l, floatValue)
			flaky := &flakyStore{Store: mem, err: boom, method: tt.method}
			counting := testutil.NewCountingStore(flaky)
			arr := NewReader(counting, &ReaderOptions{
				ChunkCacheBytes: bigCache}).Array("arr", meta)
			flaky.failures.Store(1)
			err := ReadRows(context.Background(), arr, tt.start, tt.stop,
				make([]float32, tt.stop-tt.start))
			if !errors.Is(err, boom) {
				t.Fatalf("error = %v, want boom", err)
			}
			counting.Reset()
			readWindow(t, arr, l, tt.start, tt.stop)
			if tt.method == "GetRange" && !equalStrings(
				methods(counting.Requests()), []string{"GetRange"}) {
				t.Errorf("retry sent %v, want one GetRange",
					counting.Requests())
			}
			counting.Reset()
			readWindow(t, arr, l, tt.start, tt.stop)
			if counting.Len() != 0 {
				t.Errorf("third read sent %v, want none", counting.Requests())
			}
		})
	}
}

func TestReadRowsDoesNotCacheACorruptIndex(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	good := append([]byte(nil), mem.objects["arr/c/0"]...)
	bad := append([]byte(nil), good...)
	bad[len(bad)-1] ^= 0xff
	mem.objects["arr/c/0"] = bad
	counting := testutil.NewCountingStore(mem)
	arr := NewReader(counting, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	for range 2 {
		err := ReadRows(context.Background(), arr, 8, 16, make([]float32, 8))
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("error = %v, want ErrInvalid", err)
		}
	}
	if counting.Len() != 2 {
		t.Errorf("sent %d requests for two failed reads, want 2",
			counting.Len())
	}
	mem.objects["arr/c/0"] = good
	readWindow(t, arr, l, 8, 16)
}

func TestReadRowsDoesNotCacheAnAbsentShard(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	object := mem.objects["arr/c/1"]
	delete(mem.objects, "arr/c/1")
	arr := NewReader(mem, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	got := make([]float32, 8)
	if err := ReadRows(context.Background(), arr, 32, 40, got); err != nil {
		t.Fatal(err)
	}
	if !math.IsNaN(float64(got[0])) {
		t.Errorf("an absent shard read as %v, want NaN", got)
	}
	mem.objects["arr/c/1"] = object
	readWindow(t, arr, l, 32, 40)
}

func TestReadRowsSharesConcurrentLoads(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	slow := &slowStore{Store: mem, delay: 50 * time.Millisecond}
	counting := testutil.NewCountingStore(slow)
	arr := NewReader(counting, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	const readers = 8
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := make([]float32, 16)
			if err := ReadRows(context.Background(), arr, 8, 24,
				got); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	// One suffix and one range, however many readers asked.
	if got := methods(counting.Requests()); !equalStrings(got,
		[]string{"GetSuffix", "GetRange"}) {
		t.Errorf("%d concurrent reads sent %v, want one suffix and one "+
			"range", readers, got)
	}
}

func TestReadRowsFollowerSurvivesACanceledLeader(t *testing.T) {
	l := layout{rows: 32, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	slow := &slowStore{Store: mem, delay: 80 * time.Millisecond}
	arr := NewReader(slow, &ReaderOptions{ChunkCacheBytes: bigCache}).
		Array("arr", meta)

	leaderCtx, cancel := context.WithCancel(context.Background())
	leader := make(chan error, 1)
	go func() {
		leader <- ReadRows(leaderCtx, arr, 0, 32, make([]float32, 32))
	}()
	waitFor(t, func() bool { return slow.active.Load() > 0 })
	follower := make(chan error, 1)
	got := make([]float32, 32)
	go func() {
		follower <- ReadRows(context.Background(), arr, 0, 32, got)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-leader; !errors.Is(err, context.Canceled) {
		t.Errorf("leader error = %v, want context.Canceled", err)
	}
	if err := <-follower; err != nil {
		t.Fatalf("follower error = %v, want none", err)
	}
	if !sameElements(got, expected(l, floatValue)) {
		t.Error("follower read the wrong rows")
	}
}

func TestReaderKeepsArraysApartByPath(t *testing.T) {
	l := layout{rows: 40, chunkRows: 8, perShard: 4, zstd: true}
	metaA, mem := buildArray(t, l, floatValue)
	other := func(r, c int64) float32 { return -float32(r) }
	metaB, memB := buildArray(t, l, other)
	for key, object := range memB.objects {
		mem.objects["b"+key[len("arr"):]] = object
	}
	reader := NewReader(mem, &ReaderOptions{ChunkCacheBytes: bigCache})
	a, b := reader.Array("arr", metaA), reader.Array("b", metaB)
	for range 2 {
		gotA, gotB := make([]float32, 40), make([]float32, 40)
		if err := ReadRows(context.Background(), a, 0, 40, gotA); err != nil {
			t.Fatal(err)
		}
		if err := ReadRows(context.Background(), b, 0, 40, gotB); err != nil {
			t.Fatal(err)
		}
		if !sameElements(gotA, expected(l, floatValue)) ||
			!sameElements(gotB, expected(l, other)) {
			t.Fatal("arrays of one reader returned each other's rows")
		}
	}
}

func TestNewReaderDefaultsCacheDecodedChunks(t *testing.T) {
	l := layout{rows: 40, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	arr := NewReader(counting, nil).Array("arr", meta)
	readWindow(t, arr, l, 0, 40)
	counting.Reset()
	readWindow(t, arr, l, 0, 40)
	if counting.Len() != 0 {
		t.Errorf("a repeated read sent %v, want none", counting.Requests())
	}
}
