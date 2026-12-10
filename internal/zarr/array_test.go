package zarr

import (
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

func floatValue(row, col int64) float32 { return float32(row*100+col) + 0.5 }

// newTestReader returns a Reader with no decoded chunk cache, so each read
// fetches the chunks it needs.
func newTestReader(s store.Store, limit int) *Reader {
	return NewReader(s, &ReaderOptions{MaxConcurrentReads: limit})
}

// checkWindows reads every window [start, stop) that the arguments name
// and checks it against the source values.
func checkWindows[T Element](t *testing.T, l layout,
	value func(row, col int64) T, starts, stops []int64) {
	t.Helper()
	meta, s := buildArray(t, l, value)
	arr := newTestReader(s, 4).Array("arr", meta)
	want := expected(l, value)
	width := l.rowWidth()
	for _, start := range starts {
		for _, stop := range stops {
			if stop < start || stop > l.rows {
				continue
			}
			got := make([]T, (stop-start)*width)
			if err := ReadRows(context.Background(), arr, start, stop,
				got); err != nil {
				t.Fatalf("ReadRows(%d, %d): %v", start, stop, err)
			}
			if !sameElements(got, want[start*width:stop*width]) {
				t.Fatalf("ReadRows(%d, %d) = %v, want %v", start, stop, got,
					want[start*width:stop*width])
			}
		}
	}
}

func rangeInt64(n int64) []int64 {
	out := make([]int64, n+1)
	for i := range out {
		out[i] = int64(i)
	}
	return out
}

func TestReadRowsMatchesSourceForEveryWindow(t *testing.T) {
	// 70 rows in chunks of 8 rows: 9 chunks, the last holding 6 rows, in
	// shards of 3 chunks.
	tests := []struct {
		name string
		l    layout
	}{
		{"sharded zstd", layout{rows: 70, chunkRows: 8, perShard: 3,
			zstd: true}},
		{"sharded plain", layout{rows: 70, chunkRows: 8, perShard: 3}},
		{"unsharded zstd", layout{rows: 70, chunkRows: 8, zstd: true}},
		{"unsharded plain", layout{rows: 70, chunkRows: 8}},
		{"sharded chunks in reverse order", layout{rows: 70, chunkRows: 8,
			perShard: 3, zstd: true, reverse: true}},
		{"sharded one chunk per shard", layout{rows: 70, chunkRows: 8,
			perShard: 1, zstd: true}},
		{"sharded one shard", layout{rows: 70, chunkRows: 8, perShard: 9,
			zstd: true}},
		{"rank 2", layout{rows: 70, width: 3, chunkRows: 8, perShard: 3,
			zstd: true}},
		{"rank 2 unsharded", layout{rows: 70, width: 3, chunkRows: 8,
			zstd: true}},
		{"chunk taller than the array", layout{rows: 5, chunkRows: 8,
			perShard: 2, zstd: true}},
		{"array of whole chunks", layout{rows: 72, chunkRows: 8,
			perShard: 3, zstd: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := tt.l
			stops := rangeInt64(l.rows)
			checkWindows(t, l, floatValue, stops, stops)
		})
	}
}

func TestReadRowsDecodesEveryElementType(t *testing.T) {
	l := layout{rows: 70, width: 2, chunkRows: 8, perShard: 3, zstd: true}
	starts := []int64{0, 1, 7, 8, 23, 24, 25, 48, 69}
	stops := []int64{0, 1, 8, 24, 47, 48, 70}
	t.Run("float32", func(t *testing.T) {
		checkWindows(t, l, func(r, c int64) float32 {
			return float32(r) - 0.25*float32(c)
		}, starts, stops)
	})
	t.Run("int64", func(t *testing.T) {
		checkWindows(t, l, func(r, c int64) int64 {
			return -r*1_000_000_007 - c
		}, starts, stops)
	})
	t.Run("uint32", func(t *testing.T) {
		checkWindows(t, l, func(r, c int64) uint32 {
			return uint32(r)*4_000_000 + uint32(c)
		}, starts, stops)
	})
	t.Run("uint16", func(t *testing.T) {
		checkWindows(t, l, func(r, c int64) uint16 {
			return uint16(r*900 + c)
		}, starts, stops)
	})
	t.Run("uint8", func(t *testing.T) {
		checkWindows(t, l, func(r, c int64) uint8 {
			return uint8(r*3 + c + 1)
		}, starts, stops)
	})
}

func TestReadRowsReadsMissingChunksAndAbsentShardsAsFill(t *testing.T) {
	stops := rangeInt64(70)
	starts := []int64{0, 5, 7, 8, 23, 24, 30, 47, 48, 64, 69}
	tests := []struct {
		name string
		l    layout
	}{
		{"missing chunks", layout{rows: 70, chunkRows: 8, perShard: 3,
			zstd: true, missingChunk: func(c int64) bool {
				return c == 0 || c == 4 || c == 8
			}}},
		{"absent shard", layout{rows: 70, chunkRows: 8, perShard: 3,
			zstd: true, absentShard: func(s int64) bool { return s == 1 }}},
		{"shard with no chunks", layout{rows: 70, chunkRows: 8, perShard: 3,
			zstd: true, emptyShard: func(s int64) bool { return s == 2 }}},
		{"absent unsharded chunk", layout{rows: 70, chunkRows: 8,
			zstd: true, absentShard: func(s int64) bool { return s%2 == 1 }}},
		{"every shard absent", layout{rows: 70, chunkRows: 8, perShard: 3,
			absentShard: func(int64) bool { return true }}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkWindows(t, tt.l, floatValue, starts, stops)
		})
	}
	t.Run("integers read as zero", func(t *testing.T) {
		l := layout{rows: 70, width: 2, chunkRows: 8, perShard: 3,
			absentShard: func(s int64) bool { return s == 0 }}
		value := func(r, c int64) int64 { return r + 1 }
		meta, s := buildArray(t, l, value)
		arr := newTestReader(s, 2).Array("arr", meta)
		got := []int64{9, 9, 9, 9}
		if err := ReadRows(context.Background(), arr, 0, 2, got); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, []int64{0, 0, 0, 0}) {
			t.Errorf("got %v, want zeros", got)
		}
	})
	t.Run("float32 reads as NaN", func(t *testing.T) {
		l := layout{rows: 10, chunkRows: 8, perShard: 2,
			absentShard: func(int64) bool { return true }}
		meta, s := buildArray(t, l, floatValue)
		arr := newTestReader(s, 2).Array("arr", meta)
		got := make([]float32, 10)
		if err := ReadRows(context.Background(), arr, 0, 10, got); err != nil {
			t.Fatal(err)
		}
		for i, v := range got {
			if !math.IsNaN(float64(v)) {
				t.Errorf("row %d = %v, want NaN", i, v)
			}
		}
	})
}

func TestReadRowsMatchesSourceOnThePortablePath(t *testing.T) {
	eachElementPath(t, func(t *testing.T) {
		l := layout{rows: 70, width: 2, chunkRows: 8, perShard: 3, zstd: true}
		stops := rangeInt64(l.rows)
		checkWindows(t, l, floatValue, stops, stops)
		checkWindows(t, l, func(r, c int64) int64 { return -r*977 - c },
			stops, stops)
	})
}

// withProcs sets GOMAXPROCS for a test. A layout with workerBytes of 1
// decodes a shard of small chunks on several goroutines.
func withProcs(t *testing.T, n int) {
	t.Helper()
	previous := runtime.GOMAXPROCS(n)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
}

func TestReadRowsDecodesAShardOfManyChunksInParallel(t *testing.T) {
	withProcs(t, 4)
	// Two shards of 50 chunks of 4 rows. Every window is large enough for
	// several workers, and the edges cut chunks.
	starts := []int64{0, 1, 3, 4, 95, 200}
	stops := []int64{60, 199, 200, 201, 397, 400}
	t.Run("zstd", func(t *testing.T) {
		l := layout{rows: 400, chunkRows: 4, perShard: 50, zstd: true,
			workerBytes: 1}
		checkWindows(t, l, floatValue, starts, stops)
	})
	t.Run("plain with missing chunks", func(t *testing.T) {
		l := layout{rows: 400, width: 2, chunkRows: 4, perShard: 50,
			workerBytes:  1,
			missingChunk: func(c int64) bool { return c%7 == 3 }}
		checkWindows(t, l, floatValue, starts, stops)
	})
}

func TestReadRowsReportsTheLowestCorruptChunkOfAParallelRead(t *testing.T) {
	withProcs(t, 4)
	l := layout{rows: 200, chunkRows: 4, perShard: 50, zstd: true,
		workerBytes: 1}
	meta, s := buildArray(t, l, floatValue)
	key := objectName(meta, 0)
	object := s.objects[key]
	table := slotBytes*50 + checksumBytes
	index, err := ParseShardIndex(object[len(object)-table:], 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, slot := range []int{40, 9, 25} {
		offset, _, _ := index.Entry(slot)
		for i := range 4 {
			object[offset+int64(i)] ^= 0xff
		}
	}
	arr := newTestReader(s, 2).Array("arr", meta)
	err = ReadRows(context.Background(), arr, 0, 200, make([]float32, 200))
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(),
		"chunk 9:") {
		t.Fatalf("error = %v, want ErrInvalid for chunk 9", err)
	}
}

func TestReadRowsDecodesAShardOfManyChunksIntoTheCache(t *testing.T) {
	withProcs(t, 4)
	l := layout{rows: 400, chunkRows: 4, perShard: 50, zstd: true,
		workerBytes: 1}
	meta, s := buildArray(t, l, floatValue)
	reader := NewReader(s, &ReaderOptions{ChunkCacheBytes: 1 << 20})
	arr := reader.Array("arr", meta)
	want := expected(l, floatValue)
	for _, window := range [][2]int64{{3, 397}, {0, 400}, {60, 190}} {
		got := make([]float32, window[1]-window[0])
		if err := ReadRows(context.Background(), arr, window[0], window[1],
			got); err != nil {
			t.Fatal(err)
		}
		if !sameElements(got, want[window[0]:window[1]]) {
			t.Fatalf("ReadRows(%d, %d) differs from the source", window[0],
				window[1])
		}
	}
	if got := reader.chunks.len(); got != 100 {
		t.Errorf("cache holds %d chunks, want 100", got)
	}
	// Corrupt chunks of a second array report the lowest one.
	meta2, s2 := buildArray(t, l, floatValue)
	object := s2.objects[objectName(meta2, 0)]
	table := slotBytes*50 + checksumBytes
	index, err := ParseShardIndex(object[len(object)-table:], 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, slot := range []int{44, 12} {
		offset, _, _ := index.Entry(slot)
		for i := range 4 {
			object[offset+int64(i)] ^= 0xff
		}
	}
	arr2 := NewReader(s2, &ReaderOptions{ChunkCacheBytes: 1 << 20}).Array(
		"arr", meta2)
	err = ReadRows(context.Background(), arr2, 0, 200, make([]float32, 200))
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(),
		"chunk 12:") {
		t.Fatalf("error = %v, want ErrInvalid for chunk 12", err)
	}
}

func TestWorkersForSplitsOnlyWorkThatPaysForAGoroutine(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	// A chunk of 8192 rows holds 32 KiB.
	tests := []struct {
		name   string
		zstd   bool
		n      int
		stored int64
		want   int
	}{
		{"one chunk", true, 1, 1 << 20, 1},
		{"two chunks of 8 KiB", true, 2, 16 << 10, 2},
		{"many large chunks", true, 100, 1 << 20, 4},
		{"two small chunks", true, 2, 100, 1},
		{"few small chunks", true, 4, 4 << 10, 1},
		{"stored bytes for two goroutines", true, 4, 17 << 10, 2},
		{"fewer chunks than goroutines", true, 3, 1 << 20, 3},
		{"chunks that are not compressed", false, 100, 1 << 20, 1},
		{"chunks that compress to nothing", true, 100, 100, 4},
	}
	for _, tt := range tests {
		m := chunkMetadata(Float32, 8192, tt.zstd)
		if got := m.workersFor(tt.n, tt.stored); got != tt.want {
			t.Errorf("%s: workersFor(%d, %d) = %d, want %d", tt.name, tt.n,
				tt.stored, got, tt.want)
		}
	}
}

func TestWorkersForUsesTheWorkerBytesOfTheMetadata(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	m := chunkMetadata(Float32, 8, true)
	if got := m.workersFor(4, 100); got != 1 {
		t.Errorf("workersFor(4, 100) = %d, want 1", got)
	}
	m.workerBytes = 1
	if got := m.workersFor(4, 100); got != 4 {
		t.Errorf("workersFor(4, 100) with workerBytes 1 = %d, want 4", got)
	}
}
