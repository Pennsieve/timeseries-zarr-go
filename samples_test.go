package tszarr

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

const (
	windowStart = math.MinInt64
	windowEnd   = math.MaxInt64
)

// readPieces collects every piece of a read.
func readPieces(t *testing.T, c *ContinuousChannel, startUs, endUs int64,
	maxSamples int) []Samples {
	t.Helper()
	var out []Samples
	for s, err := range c.Read(context.Background(), startUs, endUs,
		&SampleReadOptions{MaxSamples: maxSamples}) {
		if err != nil {
			t.Fatalf("Read(%d, %d) error = %v", startUs, endUs, err)
		}
		out = append(out, s)
	}
	return out
}

// flatten joins the values and the times of pieces. It checks that the
// pieces follow each other.
func flatten(t *testing.T, pieces []Samples) (first int64, values []float32,
	times []float64) {
	t.Helper()
	for i, p := range pieces {
		if i == 0 {
			first = p.First
		} else if want := first + int64(len(values)); p.First != want {
			t.Fatalf("piece %d starts at sample %d, want %d", i, p.First,
				want)
		}
		for k, v := range p.Values {
			values = append(values, v)
			times = append(times, p.TimeUs(k))
		}
	}
	return first, values, times
}

func sameFloat32(a, b float32) bool {
	return math.Float32bits(a) == math.Float32bits(b) ||
		(a != a && b != b)
}

func sameFloat64(a, b float64) bool {
	return math.Float64bits(a) == math.Float64bits(b) ||
		(a != a && b != b)
}

func TestReadMatchesManifestSamples(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if strings.HasPrefix(name, "invalid/") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			for _, want := range fixture.Channels {
				c, ok := b.Channel(want.Index)
				if !ok {
					t.Fatalf("channel %d is missing", want.Index)
				}
				cc, ok := c.(*ContinuousChannel)
				if !ok {
					continue
				}
				first, values, _ := flatten(t, readPieces(t, cc, windowStart,
					windowEnd, 0))
				if int64(len(values)) != want.NumSamples || (len(values) >
					0 && first != 0) {
					t.Fatalf("channel %d: read %d samples from %d, want %d "+
						"from 0", want.Index, len(values), first,
						want.NumSamples)
				}
				for _, s := range want.Samples {
					if got := values[s.Index]; !sameFloat32(got,
						float32(s.Value)) {
						t.Errorf("channel %d sample %d = %v, want %v",
							want.Index, s.Index, got, float32(s.Value))
					}
				}
			}
		})
	}
}

func TestReadMatchesParity(t *testing.T) {
	rowLimit := testutil.LoadParity(t).RowLimit
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Cases {
			if tc.Level != 0 {
				continue
			}
			first, values, times := flatten(t, readPieces(t, c, tc.StartUs,
				tc.EndUs, 0))
			if int64(len(values)) != tc.Len || (tc.Len > 0 &&
				first != tc.First) {
				t.Errorf("%s: read %d samples from %d, want %d from %d",
					tc.ID, len(values), first, tc.Len, tc.First)
				continue
			}
			checkColumn(t, tc, "values", rowLimit, values, sameFloat32)
			if want.Runs != nil {
				checkColumn(t, tc, "time_us", rowLimit, times, sameFloat64)
			}
			if tc.TimeUs0 == nil {
				if len(times) > 0 {
					t.Errorf("%s: golden has no first time for %d samples",
						tc.ID, len(times))
				}
			} else if !sameFloat64(times[0], *tc.TimeUs0) {
				t.Errorf("%s: first time = %v, want %v", tc.ID, times[0],
					*tc.TimeUs0)
			}
		}
	})
}

// checkColumn compares the head and the tail of a column of a golden case
// with all the values of a read.
func checkColumn[T float32 | float64](t *testing.T, tc *testutil.ParityCase,
	name string, rowLimit int, got []T, same func(a, b T) bool) {
	t.Helper()
	head := testutil.Column[testutil.Float](t, tc, name, false)
	tail := testutil.Column[testutil.Float](t, tc, name, true)
	convert := func(f testutil.Float) T { return T(f) }
	wantHead, wantTail := len(got), 0
	if len(got) > rowLimit {
		wantHead, wantTail = rowLimit/2, rowLimit/2
	}
	if len(head) != wantHead || len(tail) != wantTail {
		t.Errorf("%s: golden %s has %d head and %d tail rows, want %d and "+
			"%d", tc.ID, name, len(head), len(tail), wantHead, wantTail)
		return
	}
	for i, w := range head {
		if !same(got[i], convert(w)) {
			t.Errorf("%s: %s[%d] = %v, want %v", tc.ID, name, i, got[i],
				convert(w))
			return
		}
	}
	for i, w := range tail {
		j := len(got) - len(tail) + i
		if !same(got[j], convert(w)) {
			t.Errorf("%s: %s[%d] = %v, want %v", tc.ID, name, j, got[j],
				convert(w))
			return
		}
	}
}

// pieceBounds describes a piece as first, stop, originUs, originIndex.
type pieceBounds [4]int64

func boundsOf(pieces []Samples) []pieceBounds {
	var out []pieceBounds
	for _, p := range pieces {
		out = append(out, pieceBounds{p.First, p.First + int64(len(p.Values)),
			p.OriginUs, p.OriginIndex})
	}
	return out
}

func TestReadSplitsPieces(t *testing.T) {
	runs := testutil.Testdata(t) + "/conformance/continuous_runs"
	plain := testutil.Testdata(t) + "/conformance/continuous_dropout"
	tests := []struct {
		name       string
		dir        string
		start, end int64
		max        int
		want       []pieceBounds
	}{
		{"runs and the gaps between them", runs, windowStart, windowEnd, 0,
			[]pieceBounds{{0, 1500, 0, 0}, {1500, 2200, 0, 0},
				{2200, 3200, 2200400, 2200}, {3200, 4000, 3200450, 3200}}},
		{"a limit inside a run", runs, windowStart, windowEnd, 1000,
			[]pieceBounds{{0, 1000, 0, 0}, {1000, 1500, 0, 0},
				{1500, 2200, 0, 0}, {2200, 3200, 2200400, 2200},
				{3200, 4000, 3200450, 3200}}},
		{"a limit below every stretch", runs, windowStart, windowEnd, 700,
			[]pieceBounds{{0, 700, 0, 0}, {700, 1400, 0, 0},
				{1400, 1500, 0, 0}, {1500, 2200, 0, 0},
				{2200, 2900, 2200400, 2200}, {2900, 3200, 2200400, 2200},
				{3200, 3900, 3200450, 3200}, {3900, 4000, 3200450, 3200}}},
		{"a window that starts in a pause and ends in a run", runs, 1600000,
			2300000, 0, []pieceBounds{{1600, 2200, 0, 0},
				{2200, 2300, 2200400, 2200}}},
		{"a window inside one run", runs, 2500000, 2503000, 0,
			[]pieceBounds{{2499, 2503, 2200400, 2200}}},
		{"a window inside a pause", runs, 1600000, 1601000, 0,
			[]pieceBounds{{1600, 1601, 0, 0}}},
		{"a channel without runs is one run", plain, windowStart,
			windowEnd, 0, []pieceBounds{{0, 4096, 0, 0}}},
		{"a limit on a channel without runs", plain, windowStart, windowEnd,
			1500, []pieceBounds{{0, 1500, 0, 0}, {1500, 3000, 0, 0},
				{3000, 4096, 0, 0}}},
		{"a limit of one sample", plain, 2000, 5000, 1,
			[]pieceBounds{{2, 3, 0, 0}, {3, 4, 0, 0}, {4, 5, 0, 0}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := openDir(t, tc.dir)
			got := boundsOf(readPieces(t, b.Continuous()[0], tc.start,
				tc.end, tc.max))
			if !slices.Equal(got, tc.want) {
				t.Errorf("pieces = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReadPiecesAreConsistentWithRuns(t *testing.T) {
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		if want.NumSamples == 0 {
			return
		}
		rows, err := c.Runs(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, limit := range []int{0, 1000, 7} {
			pieces := readPieces(t, c, windowStart, windowEnd, limit)
			flatten(t, pieces)
			var total int64
			for _, p := range pieces {
				n := int64(len(p.Values))
				total += n
				if limit > 0 && n > int64(limit) {
					t.Fatalf("limit %d: piece of %d samples", limit, n)
				}
				if n == 0 {
					t.Fatalf("limit %d: empty piece", limit)
				}
				checkOrigin(t, p, rows, c.OffsetUs)
			}
			if total != want.NumSamples {
				t.Fatalf("limit %d: read %d samples, want %d", limit,
					total, want.NumSamples)
			}
		}
	})
}

// checkOrigin checks that a piece lies inside one run, or outside every
// run, and carries the origin of that stretch.
func checkOrigin(t *testing.T, p Samples, rows []Run, offsetUs int64) {
	t.Helper()
	last := p.First + int64(len(p.Values)) - 1
	wantUs, wantIndex := offsetUs, int64(0)
	inside := func(i int64) *Run {
		for k := range rows {
			if i >= rows[k].FirstSample && i < rows[k].endSample() {
				return &rows[k]
			}
		}
		return nil
	}
	run := inside(p.First)
	if run != nil {
		wantUs, wantIndex = run.TimeUs, run.FirstSample
	}
	for i := p.First; i <= last; i += max(1, (last-p.First)/50) {
		if inside(i) != run {
			t.Fatalf("piece [%d, %d] crosses a run boundary at %d", p.First,
				last, i)
		}
	}
	if inside(last) != run {
		t.Fatalf("piece [%d, %d] crosses a run boundary", p.First, last)
	}
	if p.OriginUs != wantUs || p.OriginIndex != wantIndex {
		t.Fatalf("piece [%d, %d] has origin (%d, %d), want (%d, %d)",
			p.First, last, p.OriginUs, p.OriginIndex, wantUs, wantIndex)
	}
}

func TestReadEmptyWindows(t *testing.T) {
	tests := []struct {
		name       string
		fixture    string
		start, end int64
	}{
		{"channel without samples", "continuous_empty", windowStart,
			windowEnd},
		{"window before the channel", "continuous_30khz", -5000, -1},
		{"window after the channel", "continuous_30khz", 200000, 300000},
		{"empty window", "continuous_30khz", 5000, 5000},
		{"window that ends before it starts", "continuous_30khz", 5000, 1000},
		{"window before the runs", "continuous_runs", -9, 0},
		{"window after the runs", "continuous_runs", 4000450, 9000000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := openDir(t, testutil.Testdata(t)+"/conformance/"+tc.fixture)
			if got := readPieces(t, b.Continuous()[0], tc.start, tc.end,
				0); len(got) != 0 {
				t.Errorf("Read() yielded %d pieces, want none", len(got))
			}
		})
	}
}

func TestSamplesTimeUs(t *testing.T) {
	s := Samples{First: 2204, Values: make([]float32, 3), RateHz: 1000,
		OriginUs: 2200400, OriginIndex: 2200}
	for k, want := range []float64{2204400, 2205400, 2206400} {
		if got := s.TimeUs(k); got != want {
			t.Errorf("TimeUs(%d) = %v, want %v", k, got, want)
		}
	}
	grid := Samples{First: 3, Values: make([]float32, 1), RateHz: 30000}
	if got := grid.TimeUs(0); got != 100 {
		t.Errorf("TimeUs(0) = %v, want 100", got)
	}
}

// syntheticStore returns a bundle of one channel at 1 kHz with offset 0
// whose raw array holds values in uncompressed chunks of chunk samples.
func syntheticStore(t *testing.T, values []float32,
	chunk int) *testutil.MemStore {
	t.Helper()
	s := fixtureStore(t, "continuous_30khz")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		tsz := testutil.Node(t, doc, "0")["attributes"].(map[string]any)
		tsz["tsz"].(map[string]any)["rate_hz"] = 1000
		raw := testutil.Node(t, doc, "0/raw")
		raw["shape"] = []any{len(values)}
		for name := range testutil.Metadata(t, doc) {
			if strings.HasPrefix(name, "0/") && name != "0/raw" {
				delete(testutil.Metadata(t, doc), name)
			}
		}
		raw["chunk_grid"] = map[string]any{
			"name": "regular",
			"configuration": map[string]any{
				"chunk_shape": []any{chunk},
			},
		}
		raw["codecs"] = []any{map[string]any{
			"name":          "bytes",
			"configuration": map[string]any{"endian": "little"},
		}}
	})
	for k := 0; k*chunk < len(values); k++ {
		data := make([]byte, 0, chunk*4)
		for i := k * chunk; i < (k+1)*chunk; i++ {
			v := float32(math.NaN())
			if i < len(values) {
				v = values[i]
			}
			data = binary.LittleEndian.AppendUint32(data, math.Float32bits(v))
		}
		s.Set(fmt.Sprintf("0/raw/c/%d", k), data)
	}
	return s
}

// ramp returns n samples with the value of their index, and a NaN at every
// 97th.
func ramp(n int) []float32 {
	values := make([]float32, n)
	for i := range values {
		values[i] = float32(i)
		if i%97 == 96 {
			values[i] = float32(math.NaN())
		}
	}
	return values
}

func openSynthetic(t *testing.T, s store.Store,
	opts *Options) *ContinuousChannel {
	t.Helper()
	b, err := Open(context.Background(), s, opts)
	if err != nil {
		t.Fatal(err)
	}
	return b.Continuous()[0]
}

func TestReadIteratorRunsOnSeveralGoroutines(t *testing.T) {
	c := openSynthetic(t, syntheticStore(t, ramp(10_500), 1000), nil)
	read := c.Read(context.Background(), windowStart, windowEnd, nil)
	var wg sync.WaitGroup
	counts := make([]int, 4)
	for i := range counts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s, err := range read {
				if err != nil {
					t.Error(err)
					return
				}
				counts[i] += len(s.Values)
			}
		}()
	}
	wg.Wait()
	for i, n := range counts {
		if n != 10_500 {
			t.Errorf("goroutine %d read %d samples, want 10500", i, n)
		}
	}
}

func TestReadSyntheticChannel(t *testing.T) {
	values := ramp(10_500)
	c := openSynthetic(t, syntheticStore(t, values, 1000), nil)
	tests := []struct {
		name       string
		start, end int64
		max        int
		first, n   int64
	}{
		{"whole channel", windowStart, windowEnd, 0, 0, 10500},
		{"whole channel in pieces", windowStart, windowEnd, 999, 0, 10500},
		{"window across chunks", 995_500, 3_004_300, 1500, 995, 2010},
		{"single sample", 5000, 5001, 0, 5, 1},
		{"window at the end", 10_000_000, 99_000_000, 300, 10000, 500},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// A window that starts inside sample i includes it.
			first, got, _ := flatten(t, readPieces(t, c, tc.start, tc.end,
				tc.max))
			if first != tc.first || int64(len(got)) != tc.n {
				t.Fatalf("read %d samples from %d, want %d from %d",
					len(got), first, tc.n, tc.first)
			}
			for k, v := range got {
				if !sameFloat32(v, values[first+int64(k)]) {
					t.Fatalf("sample %d = %v, want %v", first+int64(k), v,
						values[first+int64(k)])
				}
			}
		})
	}
}

func TestReadDefaultMaxSamples(t *testing.T) {
	n := DefaultMaxSamples + 5
	c := openSynthetic(t, syntheticStore(t, ramp(n), 1<<18), nil)
	for _, limit := range []int{0, -3} {
		pieces := readPieces(t, c, windowStart, windowEnd, limit)
		if len(pieces) != 2 || len(pieces[0].Values) != DefaultMaxSamples ||
			len(pieces[1].Values) != 5 {
			t.Errorf("limit %d: got %d pieces, want %d and 5 samples",
				limit, len(pieces), DefaultMaxSamples)
		}
	}
}

func TestReadWithoutCache(t *testing.T) {
	values := ramp(5000)
	c := openSynthetic(t, syntheticStore(t, values, 1000),
		&Options{CacheBytes: -1, MaxConcurrentReads: 2})
	_, got, _ := flatten(t, readPieces(t, c, windowStart, windowEnd, 700))
	if len(got) != len(values) {
		t.Fatalf("read %d samples, want %d", len(got), len(values))
	}
	for i := range got {
		if !sameFloat32(got[i], values[i]) {
			t.Fatalf("sample %d = %v, want %v", i, got[i], values[i])
		}
	}
}

func TestReadOwnsItsSlices(t *testing.T) {
	c := openSynthetic(t, syntheticStore(t, ramp(3000), 1000), nil)
	pieces := readPieces(t, c, windowStart, windowEnd, 1000)
	for _, p := range pieces {
		for i := range p.Values {
			p.Values[i] = -1
		}
	}
	_, got, _ := flatten(t, readPieces(t, c, windowStart, windowEnd, 1000))
	if sameFloat32(got[0], -1) || sameFloat32(got[1500], -1) {
		t.Error("changing a yielded slice changed a later read")
	}
}

func TestReadConcurrently(t *testing.T) {
	values := ramp(8000)
	c := openSynthetic(t, syntheticStore(t, values, 1000), nil)
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var got []float32
			for s, err := range c.Read(context.Background(), windowStart,
				windowEnd, &SampleReadOptions{MaxSamples: 900}) {
				if err != nil {
					t.Error(err)
					return
				}
				got = append(got, s.Values...)
			}
			if len(got) != len(values) {
				t.Errorf("read %d samples, want %d", len(got), len(values))
			}
		}()
	}
	wg.Wait()
}

func TestReadReportsErrors(t *testing.T) {
	t.Run("broken runs table", func(t *testing.T) {
		s := runsStore(t, [][3]int64{{0, 100, 0}})
		b, err := Open(context.Background(), s, nil)
		if err != nil {
			t.Fatal(err)
		}
		yields := 0
		for _, err := range b.Continuous()[0].Read(context.Background(), 0,
			1000, nil) {
			yields++
			if !errors.Is(err, ErrInvalidBundle) {
				t.Errorf("error = %v, want ErrInvalidBundle", err)
			}
		}
		if yields != 1 {
			t.Errorf("got %d yields, want 1", yields)
		}
	})
	t.Run("store failure in a later piece", func(t *testing.T) {
		s := &selective{
			Store: syntheticStore(t, ramp(5000), 1000),
			fail:  map[string]error{"0/raw/c/2": store.ErrForbidden},
		}
		c := openSynthetic(t, s, nil)
		pieces, failures := 0, 0
		for s, err := range c.Read(context.Background(), windowStart,
			windowEnd, &SampleReadOptions{MaxSamples: 1000}) {
			if err != nil {
				failures++
				if !errors.Is(err, store.ErrForbidden) {
					t.Errorf("error = %v, want ErrForbidden", err)
				}
				continue
			}
			if failures > 0 {
				t.Error("a piece followed the error")
			}
			pieces++
			_ = s
		}
		if pieces != 2 || failures != 1 {
			t.Errorf("got %d pieces and %d errors, want 2 and 1", pieces,
				failures)
		}
	})
	t.Run("corrupt chunk", func(t *testing.T) {
		mem := syntheticStore(t, ramp(3000), 1000)
		mem.Set("0/raw/c/1", []byte{1, 2, 3})
		c := openSynthetic(t, mem, nil)
		var got error
		for _, err := range c.Read(context.Background(), windowStart,
			windowEnd, &SampleReadOptions{MaxSamples: 1000}) {
			if err != nil {
				got = err
			}
		}
		if !errors.Is(got, ErrInvalidBundle) {
			t.Errorf("error = %v, want ErrInvalidBundle", got)
		}
	})
}

// holdStore lets the reads of the first allow raw chunks through and holds
// the others until open is closed or their context ends. It counts the
// reads that started.
type holdStore struct {
	store.Store
	allow   int
	open    chan struct{}
	started atomic.Int64
}

func newHoldStore(inner store.Store, allow int) *holdStore {
	return &holdStore{Store: inner, allow: allow, open: make(chan struct{})}
}

func (h *holdStore) Get(ctx context.Context, key string) ([]byte, error) {
	if chunk, ok := strings.CutPrefix(key, "0/raw/c/"); ok {
		h.started.Add(1)
		if n, err := strconv.Atoi(chunk); err == nil && n >= h.allow {
			select {
			case <-h.open:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return h.Store.Get(ctx, key)
}

// waitStable waits until the counter stops changing for a short while.
func waitStable(n *atomic.Int64) int64 {
	last := n.Load()
	for stable := 0; stable < 10; {
		time.Sleep(10 * time.Millisecond)
		if now := n.Load(); now != last {
			last, stable = now, 0
		} else {
			stable++
		}
	}
	return last
}

func TestReadFetchesAheadWithinABound(t *testing.T) {
	values := ramp(12_000)
	hold := newHoldStore(syntheticStore(t, values, 1000), 1)
	c := openSynthetic(t, hold, &Options{CacheBytes: -1,
		MaxConcurrentReads: 3})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	next, stop := iter.Pull2(c.Read(ctx, windowStart, windowEnd,
		&SampleReadOptions{MaxSamples: 1000}))
	defer stop()

	first, err, ok := next()
	if !ok || err != nil || first.First != 0 {
		t.Fatalf("first piece = %+v, %v, %v", first, err, ok)
	}
	// The caller holds piece 0. Three pieces are in flight ahead of it:
	// two that wait on the store and one more that took the place of the
	// piece taken.
	if got := waitStable(&hold.started); got != 4 {
		t.Fatalf("%d chunk reads started while the caller held a piece, "+
			"want 4", got)
	}
	close(hold.open)
	var got []float32
	got = append(got, first.Values...)
	for {
		s, err, ok := next()
		if !ok {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, s.Values...)
	}
	if len(got) != len(values) {
		t.Fatalf("read %d samples, want %d", len(got), len(values))
	}
	for i := range got {
		if !sameFloat32(got[i], values[i]) {
			t.Fatalf("sample %d = %v, want %v", i, got[i], values[i])
		}
	}
}

func TestReadLeavesNoGoroutineAfterBreak(t *testing.T) {
	hold := newHoldStore(syntheticStore(t, ramp(12_000), 1000), 1)
	c := openSynthetic(t, hold, &Options{CacheBytes: -1})
	// Warm up lazily created goroutines before counting.
	for range c.Read(context.Background(), 0, 1000,
		&SampleReadOptions{MaxSamples: 1000}) {
	}
	hold.started.Store(0)
	before := runtime.NumGoroutine()

	pieces := 0
	for s, err := range c.Read(context.Background(), windowStart, windowEnd,
		&SampleReadOptions{MaxSamples: 1000}) {
		if err != nil {
			t.Fatal(err)
		}
		_ = s
		pieces++
		break
	}
	if pieces != 1 {
		t.Fatalf("got %d pieces, want 1", pieces)
	}
	waitForGoroutines(t, before)
	if got := hold.started.Load(); got < 2 {
		t.Errorf("only %d reads started, so none was in flight", got)
	}
}

func TestReadStopsWhenTheContextIsCanceled(t *testing.T) {
	t.Run("before the read", func(t *testing.T) {
		c := openSynthetic(t, syntheticStore(t, ramp(3000), 1000), nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var errs []error
		for s, err := range c.Read(ctx, windowStart, windowEnd, nil) {
			if err == nil {
				t.Errorf("yielded samples %v", s.First)
			}
			errs = append(errs, err)
		}
		if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
			t.Errorf("errors = %v, want one context.Canceled", errs)
		}
	})
	t.Run("between pieces", func(t *testing.T) {
		hold := newHoldStore(syntheticStore(t, ramp(12_000), 1000), 1)
		c := openSynthetic(t, hold, &Options{CacheBytes: -1})
		warm := runtime.NumGoroutine()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pieces := 0
		var errs []error
		for s, err := range c.Read(ctx, windowStart, windowEnd,
			&SampleReadOptions{MaxSamples: 1000}) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if len(errs) > 0 {
				t.Error("a piece followed the error")
			}
			_ = s
			pieces++
			cancel()
		}
		if pieces != 1 || len(errs) != 1 || errs[0] != context.Canceled {
			t.Errorf("got %d pieces and errors %v, want 1 and "+
				"context.Canceled", pieces, errs)
		}
		waitForGoroutines(t, warm)
	})
	t.Run("deadline during a fetch", func(t *testing.T) {
		hold := newHoldStore(syntheticStore(t, ramp(4000), 1000), 0)
		c := openSynthetic(t, hold, &Options{CacheBytes: -1})
		ctx, cancel := context.WithTimeout(context.Background(),
			30*time.Millisecond)
		defer cancel()
		var errs []error
		for _, err := range c.Read(ctx, windowStart, windowEnd,
			&SampleReadOptions{MaxSamples: 1000}) {
			errs = append(errs, err)
		}
		if len(errs) != 1 || !errors.Is(errs[0],
			context.DeadlineExceeded) {
			t.Errorf("errors = %v, want one context.DeadlineExceeded", errs)
		}
	})
}

func TestReadClampsMaxSamples(t *testing.T) {
	s := syntheticStore(t, ramp(100), 1<<20)
	for k := 1; k < 10; k++ {
		s.Delete(fmt.Sprintf("0/raw/c/%d", k))
	}
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		testutil.Node(t, doc, "0/raw")["shape"] = []any{int64(1) << 62}
	})
	c := openSynthetic(t, s, &Options{MaxConcurrentReads: 1})
	for p, err := range c.Read(context.Background(), 0, windowEnd,
		&SampleReadOptions{MaxSamples: math.MaxInt}) {
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
		if len(p.Values) != maxReadElements {
			t.Errorf("first piece holds %d samples, want %d",
				len(p.Values), maxReadElements)
		}
		break
	}
}
