package tszarr

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func TestSpansMatchParity(t *testing.T) {
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Spans {
			got, err := c.Spans(context.Background(), tc.StartUs, tc.EndUs,
				CoarsestLevel, tc.GapUs)
			if err != nil {
				t.Errorf("%s: Spans() error = %v", tc.ID, err)
				continue
			}
			var wantSpans []Span
			for _, s := range tc.Spans {
				wantSpans = append(wantSpans, Span{s[0], s[1]})
			}
			if !slices.Equal(got, wantSpans) {
				t.Errorf("%s: window [%d, %d) gap %d gave %v, want %v",
					tc.ID, tc.StartUs, tc.EndUs, tc.GapUs, got, wantSpans)
			}
		}
	})
}

// TestSpansOfRawSamplesUseCounts checks that a raw read that the counts of
// the finest level guide finds the spans that a read of every sample finds.
func TestSpansOfRawSamplesUseCounts(t *testing.T) {
	ctx := context.Background()
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		guideEverything(c)
		if len(c.levels) == 0 || c.levels[0].count == nil {
			t.Skip("the channel has no counts")
		}
		end, err := c.EndUs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		length := end - c.OffsetUs
		var windows [][2]int64
		for i := range int64(12) {
			start := c.OffsetUs + i*length/12 + 37*i
			for _, width := range []int64{1500, length / 5, length} {
				windows = append(windows, [2]int64{start, start + width})
			}
		}
		levels := c.levels
		for _, w := range windows {
			for _, gap := range []int64{0, 5000} {
				guided, err := c.Spans(ctx, w[0], w[1], 0, gap)
				if err != nil {
					t.Fatal(err)
				}
				c.levels = nil
				plain, err := c.Spans(ctx, w[0], w[1], 0, gap)
				c.levels = levels
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(guided, plain) {
					t.Fatalf("window %v gap %d: guided %v, plain %v", w,
						gap, guided, plain)
				}
			}
		}
	})
}

// spansOf returns the spans of a channel for the whole window.
func spansOf(t *testing.T, c *ContinuousChannel, level int,
	gapUs int64) []Span {
	t.Helper()
	got, err := c.Spans(context.Background(), windowStart, windowEnd, level,
		gapUs)
	if err != nil {
		t.Fatalf("Spans(level %d, gap %d) error = %v", level, gapUs, err)
	}
	return got
}

func TestSpansOfRawSamples(t *testing.T) {
	// ramp holds a NaN at samples 96, 193, and 290 of 1 kHz.
	c := openSynthetic(t, syntheticStore(t, ramp(300), 100), nil)
	tests := []struct {
		name       string
		start, end int64
		gap        int64
		want       []Span
	}{
		{"every stretch", windowStart, windowEnd, 0,
			[]Span{{0, 96_000}, {97_000, 193_000}, {194_000, 290_000},
				{291_000, 300_000}}},
		{"gap of one sample period", windowStart, windowEnd, 1000,
			[]Span{{0, 300_000}}},
		{"gap below one sample period", windowStart, windowEnd, 999,
			[]Span{{0, 96_000}, {97_000, 193_000}, {194_000, 290_000},
				{291_000, 300_000}}},
		{"window inside a stretch", 10_500, 20_500, 0,
			[]Span{{10_500, 20_500}}},
		{"window across a missing sample", 95_500, 97_500, 0,
			[]Span{{95_500, 96_000}, {97_000, 97_500}}},
		{"window on the missing sample", 96_000, 97_000, 0, nil},
		{"window past the end", 400_000, 500_000, 0, nil},
		{"window before the start", -500_000, -1, 0, nil},
		{"empty window", 5000, 5000, 0, nil},
		{"reversed window", 6000, 5000, 0, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Spans(context.Background(), tc.start, tc.end, 0,
				tc.gap)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Errorf("Spans(%d, %d, gap %d) = %v, %v, want %v",
					tc.start, tc.end, tc.gap, got, err, tc.want)
			}
		})
	}
}

func TestSpansOfRawSamplesWithRuns(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/conformance/continuous_runs").
		Continuous()[0]
	tests := []struct {
		name       string
		start, end int64
		gap        int64
		want       []Span
	}{
		{"samples of consecutive runs form one span", windowStart,
			windowEnd, 0, []Span{{0, 1_500_000}, {2_200_400, 4_000_450}}},
		{"gap one below the pause", windowStart, windowEnd, 700_399,
			[]Span{{0, 1_500_000}, {2_200_400, 4_000_450}}},
		{"gap equal to the pause", windowStart, windowEnd, 700_400,
			[]Span{{0, 4_000_450}}},
		{"window across the run boundary", 3_199_500, 3_200_900, 0,
			[]Span{{3_199_500, 3_200_900}}},
		{"window in the pause", 1_600_000, 2_100_000, 0, nil},
		{"window across the pause", 1_499_500, 2_200_900, 0,
			[]Span{{1_499_500, 1_500_000}, {2_200_400, 2_200_900}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Spans(context.Background(), tc.start, tc.end, 0,
				tc.gap)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Errorf("Spans(%d, %d, gap %d) = %v, %v, want %v",
					tc.start, tc.end, tc.gap, got, err, tc.want)
			}
		})
	}
}

// binSpans returns the spans of a level that follow from the raw samples
// of a channel at 1 kHz with offset 0, with a gap of 0 and no window. A bin
// holds data when one of its samples is finite.
func binSpans(values []float32, samplesPerBin, endUs int64) []Span {
	var spans []Span
	width := samplesPerBin * 1000
	for i := int64(0); i*samplesPerBin < int64(len(values)); i++ {
		held := false
		for _, v := range values[i*samplesPerBin : min(int64(len(values)),
			(i+1)*samplesPerBin)] {
			held = held || !math.IsNaN(float64(v))
		}
		if !held {
			continue
		}
		start, stop := i*width, min((i+1)*width, endUs)
		if n := len(spans); n > 0 && spans[n-1].EndUs >= start {
			spans[n-1].EndUs = stop
		} else {
			spans = append(spans, Span{start, stop})
		}
	}
	return spans
}

func TestSpansOfLevelsMatchTheSamples(t *testing.T) {
	for _, name := range []string{"continuous_dropout",
		"continuous_runs"} {
		for _, withoutCount := range []bool{false, true} {
			title := name
			if withoutCount {
				title += " without count"
			}
			t.Run(title, func(t *testing.T) {
				s := fixtureStore(t, name)
				if withoutCount {
					s.EditJSON(t, "zarr.json", func(doc map[string]any) {
						m := testutil.Metadata(t, doc)
						for key := range m {
							if strings.HasSuffix(key, "/count") {
								delete(m, key)
							}
						}
					})
				}
				c := openSynthetic(t, s, nil)
				end, err := c.EndUs(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				_, values, _ := flatten(t, readPieces(t, c, windowStart,
					windowEnd, 0))
				for _, l := range c.Levels() {
					want := binSpans(values, l.SamplesPerBin, end)
					got := spansOf(t, c, l.Number, 0)
					if !slices.Equal(got, want) {
						t.Errorf("withoutCount=%v level %d: got %v, want "+
							"%v", withoutCount, l.Number, got, want)
					}
				}
				coarsest := len(c.Levels())
				if got, want := spansOf(t, c, CoarsestLevel, 0),
					spansOf(t, c, coarsest, 0); !slices.Equal(got, want) {
					t.Errorf("CoarsestLevel gave %v, level %d gave %v", got,
						coarsest, want)
				}
			})
		}
	}
}

func TestSpansOfAChannelWithoutLevels(t *testing.T) {
	c := openSynthetic(t, syntheticStore(t, ramp(200), 100), nil)
	want := []Span{{0, 96_000}, {97_000, 193_000}, {194_000, 200_000}}
	for _, level := range []int{0, CoarsestLevel} {
		if got := spansOf(t, c, level, 0); !slices.Equal(got, want) {
			t.Errorf("level %d: got %v, want %v", level, got, want)
		}
	}
}

func TestSpansOfAnEmptyChannel(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/conformance/continuous_empty").
		Continuous()[0]
	for _, level := range []int{0, CoarsestLevel} {
		if got := spansOf(t, c, level, 0); got != nil {
			t.Errorf("level %d: got %v, want nil", level, got)
		}
	}
}

func TestSpansStayInsideTheChannelAndTheWindow(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	got, err := c.Spans(context.Background(), -5_000_000, 90_000_000, 0, 0)
	if err != nil || !slices.Equal(got, []Span{{0, 30_000_000}}) {
		t.Errorf("Spans() = %v, %v, want [{0 30000000}]", got, err)
	}
	got, err = c.Spans(context.Background(), 1_000_001, 2_000_001, 1, 0)
	if err != nil || !slices.Equal(got, []Span{{1_000_001, 2_000_001}}) {
		t.Errorf("Spans() = %v, %v, want [{1000001 2000001}]", got, err)
	}
}

func TestSpansRejectsBadRequests(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/conformance/continuous_dropout").
		Continuous()[0]
	for _, tc := range []struct {
		name       string
		level, gap int64
	}{
		{"negative gap", 0, -1},
		{"level past the last", 7, 0},
		{"negative level", -2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Spans(context.Background(), windowStart,
				windowEnd, int(tc.level), tc.gap)
			if err == nil || got != nil || errors.Is(err, ErrInvalidBundle) {
				t.Errorf("Spans() = %v, %v, want a request error", got, err)
			}
		})
	}
}

func TestSpansReportsErrors(t *testing.T) {
	t.Run("canceled context", func(t *testing.T) {
		c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := c.Spans(ctx, windowStart, windowEnd, 0, 0); !errors.Is(
			err, context.Canceled) {
			t.Errorf("error = %v, want context.Canceled", err)
		}
	})
	t.Run("store failure", func(t *testing.T) {
		s := &selective{Store: syntheticStore(t, ramp(300), 100),
			fail: map[string]error{"0/raw/c/0": store.ErrForbidden}}
		c := openSynthetic(t, s, nil)
		if _, err := c.Spans(context.Background(), windowStart, windowEnd,
			0, 0); !errors.Is(err, store.ErrForbidden) {
			t.Errorf("error = %v, want store.ErrForbidden", err)
		}
	})
	for _, key := range []string{"0/1/count/c/0", "0/4/count/c/0"} {
		t.Run("store failure on "+key+" in a raw read", func(t *testing.T) {
			s := &failingObjects{Store: fixtureStore(t, "continuous_dropout"),
				fail: map[string]error{key: store.ErrForbidden}}
			c := openSynthetic(t, s, nil)
			guideEverything(c)
			if _, err := c.Spans(context.Background(), windowStart,
				windowEnd, 0, 0); !errors.Is(err, store.ErrForbidden) {
				t.Errorf("error = %v, want store.ErrForbidden", err)
			}
		})
	}
	t.Run("corrupt counts", func(t *testing.T) {
		s := fixtureStore(t, "continuous_dropout")
		s.Set("0/1/count/c/0", []byte{1, 2, 3})
		c := openSynthetic(t, s, nil)
		if _, err := c.Spans(context.Background(), windowStart, windowEnd,
			1, 0); !errors.Is(err, ErrInvalidBundle) {
			t.Errorf("error = %v, want ErrInvalidBundle", err)
		}
	})
	t.Run("broken runs", func(t *testing.T) {
		s := runsStore(t, [][3]int64{{0, 100, 0}})
		c := openSynthetic(t, s, nil)
		if _, err := c.Spans(context.Background(), windowStart, windowEnd,
			0, 0); !errors.Is(err, ErrInvalidBundle) {
			t.Errorf("error = %v, want ErrInvalidBundle", err)
		}
	})
}

// failingObjects fails every kind of read of the objects it lists.
type failingObjects struct {
	store.Store
	fail map[string]error
}

func (s *failingObjects) Get(ctx context.Context, key string) ([]byte,
	error) {
	if err, ok := s.fail[key]; ok {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

func (s *failingObjects) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	if err, ok := s.fail[key]; ok {
		return nil, err
	}
	return s.Store.GetRange(ctx, key, off, n)
}

func (s *failingObjects) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	if err, ok := s.fail[key]; ok {
		return nil, err
	}
	return s.Store.GetSuffix(ctx, key, n)
}

// guideEverything lets every window of the bundle of c use the counts of
// a coarse level.
func guideEverything(c *ContinuousChannel) {
	c.env.guideBytes = 0
}

// levelStore returns the bundle of syntheticStore with levels of the given
// widths, each holding minmax and count in uncompressed chunks of 64 bins.
func levelStore(t *testing.T, values []float32,
	widths []int64) *testutil.MemStore {
	t.Helper()
	const chunk = 64
	s := syntheticStore(t, values, 100)
	array := func(shape []any, dtype string, fill any) map[string]any {
		chunks := append([]any{chunk}, shape[1:]...)
		return map[string]any{
			"zarr_format": 3, "node_type": "array", "shape": shape,
			"data_type": dtype, "fill_value": fill,
			"chunk_grid": map[string]any{"name": "regular",
				"configuration": map[string]any{"chunk_shape": chunks}},
			"chunk_key_encoding": map[string]any{"name": "default",
				"configuration": map[string]any{"separator": "/"}},
			"codecs": []any{map[string]any{"name": "bytes",
				"configuration": map[string]any{"endian": "little"}}},
			"attributes": map[string]any{}, "storage_transformers": []any{},
		}
	}
	type member struct {
		counts  []uint32
		minmax  []float32
		numBins int
	}
	members := make([]member, len(widths))
	for k, width := range widths {
		bins := (len(values) + int(width) - 1) / int(width)
		m := member{counts: make([]uint32, bins),
			minmax: make([]float32, 2*bins), numBins: bins}
		for i := range bins {
			lo, hi := float32(math.Inf(1)), float32(math.Inf(-1))
			for _, v := range values[i*int(width) : min(len(values),
				(i+1)*int(width))] {
				if isFinite(v) {
					m.counts[i]++
					lo, hi = min(lo, v), max(hi, v)
				}
			}
			if m.counts[i] == 0 {
				lo, hi = float32(math.NaN()), float32(math.NaN())
			}
			m.minmax[2*i], m.minmax[2*i+1] = lo, hi
		}
		members[k] = m
	}
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		nodes := testutil.Metadata(t, doc)
		for k, width := range widths {
			name := fmt.Sprintf("0/%d", k+1)
			nodes[name] = map[string]any{"zarr_format": 3,
				"node_type": "group", "attributes": map[string]any{
					"tsz": map[string]any{"period_us": width * 1000}}}
			bins := members[k].numBins
			nodes[name+"/count"] = array([]any{bins}, "uint32", 0)
			minmax := array([]any{bins, 2}, "float32", "NaN")
			minmax["dimension_names"] = []any{"time", nil}
			nodes[name+"/minmax"] = minmax
		}
	})
	for k := range widths {
		m := members[k]
		for i := 0; i*chunk < m.numBins; i++ {
			var counts, minmax []byte
			for j := i * chunk; j < (i+1)*chunk; j++ {
				var count uint32
				pair := []float32{float32(math.NaN()), float32(math.NaN())}
				if j < m.numBins {
					count = m.counts[j]
					pair = m.minmax[2*j : 2*j+2]
				}
				counts = binary.LittleEndian.AppendUint32(counts, count)
				for _, v := range pair {
					minmax = binary.LittleEndian.AppendUint32(minmax,
						math.Float32bits(v))
				}
			}
			s.Set(fmt.Sprintf("0/%d/count/c/%d", k+1, i), counts)
			s.Set(fmt.Sprintf("0/%d/minmax/c/%d/0", k+1, i), minmax)
		}
	}
	return s
}

// TestSpansOfRawSamplesWalkCoarseLevels checks that raw spans guided by
// coarse levels equal the spans of a read of every sample, over random
// patterns of finite and missing samples.
func TestSpansOfRawSamplesWalkCoarseLevels(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	widths := []int64{4, 16, 64, 256, 1024}
	for trial := range 12 {
		n := 3000 + rng.IntN(9000)
		values := make([]float32, n)
		for i := range values {
			values[i] = float32(i)
		}
		// Long stretches of NaN, and lone NaN samples.
		for range rng.IntN(6) {
			from := rng.IntN(n)
			for i := from; i < min(n, from+rng.IntN(2500)); i++ {
				values[i] = float32(math.NaN())
			}
		}
		for range rng.IntN(5) {
			values[rng.IntN(n)] = float32(math.NaN())
		}
		if trial == 0 {
			clear(values)
		}
		c := openSynthetic(t, levelStore(t, values, widths), nil)
		guideEverything(c)
		if got := len(c.levels); got != len(widths) {
			t.Fatalf("channel has %d levels, want %d", got, len(widths))
		}
		for range 25 {
			start := int64(rng.IntN(n)-100) * 1000
			end := start + int64(rng.IntN(n))*1000
			gap := int64(rng.IntN(3)) * 3000
			guided, err := c.Spans(ctx, start, end, 0, gap)
			if err != nil {
				t.Fatal(err)
			}
			levels := c.levels
			c.levels = nil
			plain, err := c.Spans(ctx, start, end, 0, gap)
			c.levels = levels
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(guided, plain) {
				t.Fatalf("trial %d window [%d, %d) gap %d: guided %v, "+
					"plain %v", trial, start, end, gap, guided, plain)
			}
		}
	}
}

func TestSpansOfRawSamplesReadOnlyTheCoarseCounts(t *testing.T) {
	values := make([]float32, 8192)
	for i := range values {
		values[i] = float32(i)
	}
	counting := testutil.NewCountingStore(levelStore(t, values,
		[]int64{4, 16, 64, 256, 1024}))
	c := openSynthetic(t, counting, nil)
	guideEverything(c)
	counting.Reset()
	got := spansOf(t, c, 0, 0)
	if want := []Span{{0, 8_192_000}}; !slices.Equal(got, want) {
		t.Errorf("Spans() = %v, want %v", got, want)
	}
	for _, r := range counting.Requests() {
		if !strings.HasPrefix(r.Key, "0/5/count/") {
			t.Errorf("request %v reads beyond the counts of level 5", r)
		}
	}
	if counting.Len() == 0 {
		t.Error("the read made no request")
	}
}

func TestSpansOfShortWindowsSkipTheCoarseCounts(t *testing.T) {
	values := make([]float32, 8192)
	for i := range values {
		values[i] = float32(i)
	}
	counting := testutil.NewCountingStore(levelStore(t, values,
		[]int64{4, 16, 64, 256, 1024}))
	c := openSynthetic(t, counting, nil)
	counting.Reset()
	spansOf(t, c, 0, 0)
	for _, r := range counting.Requests() {
		if strings.Contains(r.Key, "/count/") &&
			!strings.HasPrefix(r.Key, "0/1/count/") {
			t.Errorf("request %v reads counts beyond level 1", r)
		}
	}
}
