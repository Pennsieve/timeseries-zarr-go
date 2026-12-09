package tszarr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

// levelData is every bin of a read, joined.
type levelData struct {
	first          int64
	min, max       []float32
	mean, variance []float32
	count          []uint32
	times          []float64
	batches        int
}

// readLevel reads a window of a level and joins the batches. It checks that
// the batches follow each other and hold the same members.
func readLevel(t *testing.T, c *ContinuousChannel, level int, startUs,
	endUs int64, opts *LevelReadOptions) levelData {
	t.Helper()
	var d levelData
	for b, err := range c.ReadLevel(context.Background(), level, startUs,
		endUs, opts) {
		if err != nil {
			t.Fatalf("ReadLevel(%d, %d, %d) error = %v", level, startUs,
				endUs, err)
		}
		if d.batches == 0 {
			d.first = b.First
		} else if want := d.first + int64(len(d.min)); b.First != want {
			t.Fatalf("batch %d starts at bin %d, want %d", d.batches,
				b.First, want)
		}
		if len(b.Max) != len(b.Min) || (b.Mean != nil &&
			len(b.Mean) != len(b.Min)) || (b.Var != nil &&
			len(b.Var) != len(b.Min)) || (b.Count != nil &&
			len(b.Count) != len(b.Min)) {
			t.Fatalf("batch %d has columns of different lengths", d.batches)
		}
		for k := range b.Min {
			d.times = append(d.times, b.TimeUs(k))
		}
		d.min = append(d.min, b.Min...)
		d.max = append(d.max, b.Max...)
		d.mean = append(d.mean, b.Mean...)
		d.variance = append(d.variance, b.Var...)
		d.count = append(d.count, b.Count...)
		d.batches++
	}
	return d
}

// withinRelative reports whether got is want, or within 2^-20 of it
// relative to want. NaN matches NaN.
func withinRelative(got, want float64) bool {
	if math.IsNaN(want) || math.IsNaN(got) {
		return math.IsNaN(want) && math.IsNaN(got)
	}
	return math.Abs(got-want) <= math.Ldexp(math.Abs(want), -20)
}

func TestLevelsMatchManifest(t *testing.T) {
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
				levels := cc.Levels()
				if len(levels) != len(want.Levels) {
					t.Fatalf("channel %d has %d levels, want %d",
						want.Index, len(levels), len(want.Levels))
				}
				for i, w := range want.Levels {
					got := levels[i]
					members := slices.Clone(got.Members)
					slices.Sort(members)
					wantMembers := slices.Clone(w.Members)
					slices.Sort(wantMembers)
					if got.Number != w.Level || got.SamplesPerBin !=
						w.SamplesPerBin || got.PeriodUs != w.PeriodUs ||
						got.Bins != w.Bins ||
						!slices.Equal(members, wantMembers) {
						t.Errorf("channel %d level %d = %+v, want %+v",
							want.Index, w.Level, got, w)
					}
				}
			}
		})
	}
}

func TestReadLevelMatchesManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if strings.HasPrefix(name, "invalid/") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			for _, want := range fixture.Channels {
				c, _ := b.Channel(want.Index)
				cc, ok := c.(*ContinuousChannel)
				if !ok {
					continue
				}
				for _, w := range want.Levels {
					d := readLevel(t, cc, w.Level, windowStart, windowEnd,
						&LevelReadOptions{MaxBins: 300})
					if int64(len(d.min)) != w.Bins {
						t.Fatalf("channel %d level %d: read %d bins, "+
							"want %d", want.Index, w.Level, len(d.min),
							w.Bins)
					}
					for _, v := range w.BinValues {
						checkBin(t, want.Index, w.Level, w.Members, v, &d)
					}
				}
			}
		})
	}
}

func checkBin(t *testing.T, channel, level int, members []string,
	want testutil.ManifestBinValues, d *levelData) {
	t.Helper()
	i := want.Index
	where := func(what string) string {
		return fmt.Sprintf("channel %d level %d bin %d %s", channel, level,
			i, what)
	}
	if !sameFloat32(d.min[i], float32(want.Min)) {
		t.Errorf("%s = %v, want %v", where("min"), d.min[i], want.Min)
	}
	if !sameFloat32(d.max[i], float32(want.Max)) {
		t.Errorf("%s = %v, want %v", where("max"), d.max[i], want.Max)
	}
	if d.count != nil && int64(d.count[i]) != want.Count {
		t.Errorf("%s = %d, want %d", where("count"), d.count[i], want.Count)
	}
	checkStatistic(t, where("mean"), d.mean, i, want.Mean, members, memberMean)
	checkStatistic(t, where("var"), d.variance, i, want.Var, members,
		memberVar)
}

// checkStatistic compares a float member of a read with the golden. A null
// in the golden is NaN when the level holds the member.
func checkStatistic(t *testing.T, where string, got []float32, i int64,
	want *testutil.Float, members []string, name string) {
	t.Helper()
	held := slices.Contains(members, name)
	if held != (got != nil) {
		t.Errorf("%s: the read holds the member = %v, want %v", where,
			got != nil, held)
		return
	}
	if !held {
		return
	}
	w := math.NaN()
	if want != nil {
		w = float64(*want)
	}
	if !withinRelative(float64(got[i]), w) {
		t.Errorf("%s = %v, want %v", where, got[i], w)
	}
}

func TestReadLevelMatchesParity(t *testing.T) {
	rowLimit := testutil.LoadParity(t).RowLimit
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Cases {
			if tc.Level == 0 {
				continue
			}
			for _, maxBins := range []int{0, 997} {
				d := readLevel(t, c, tc.Level, tc.StartUs, tc.EndUs,
					&LevelReadOptions{MaxBins: maxBins})
				if int64(len(d.min)) != tc.Len || (tc.Len > 0 &&
					d.first != tc.First) {
					t.Errorf("%s: read %d bins from %d, want %d from %d",
						tc.ID, len(d.min), d.first, tc.Len, tc.First)
					continue
				}
				checkColumn(t, tc, "min", rowLimit, d.min, sameFloat32)
				checkColumn(t, tc, "max", rowLimit, d.max, sameFloat32)
				for _, m := range []struct {
					name string
					got  []float32
				}{{"mean", d.mean}, {"var", d.variance}} {
					if (m.got != nil) != (tc.Rows[m.name] != nil) &&
						tc.Len > 0 {
						t.Errorf("%s: %s present = %v, golden has it = %v",
							tc.ID, m.name, m.got != nil,
							tc.Rows[m.name] != nil)
					} else if m.got != nil {
						checkColumn(t, tc, m.name, rowLimit, m.got,
							sameFloat32)
					}
				}
				checkCounts(t, tc, rowLimit, d.count)
				if tc.TimeUs0 == nil {
					if len(d.times) > 0 {
						t.Errorf("%s: golden has no first time for %d bins",
							tc.ID, len(d.times))
					}
				} else if !sameFloat64(d.times[0], *tc.TimeUs0) {
					t.Errorf("%s: first time = %v, want %v", tc.ID,
						d.times[0], *tc.TimeUs0)
				}
			}
		}
	})
}

// checkCounts compares the count column of a golden case with the counts
// of a read.
func checkCounts(t *testing.T, tc *testutil.ParityCase, rowLimit int,
	got []uint32) {
	t.Helper()
	head := testutil.Column[int64](t, tc, "count", false)
	tail := testutil.Column[int64](t, tc, "count", true)
	if got == nil {
		if (head != nil || tail != nil) && tc.Len > 0 {
			t.Errorf("%s: golden has counts and the read has none", tc.ID)
		}
		return
	}
	wantHead, wantTail := len(got), 0
	if len(got) > rowLimit {
		wantHead, wantTail = rowLimit/2, rowLimit/2
	}
	if len(head) != wantHead || len(tail) != wantTail {
		t.Errorf("%s: golden count has %d head and %d tail rows, want %d "+
			"and %d", tc.ID, len(head), len(tail), wantHead, wantTail)
		return
	}
	for i, w := range head {
		if int64(got[i]) != w {
			t.Errorf("%s: count[%d] = %d, want %d", tc.ID, i, got[i], w)
			return
		}
	}
	for i, w := range tail {
		if j := len(got) - len(tail) + i; int64(got[j]) != w {
			t.Errorf("%s: count[%d] = %d, want %d", tc.ID, j, got[j], w)
			return
		}
	}
}

func TestLevelFor(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/sample.zarr")
	c := b.Continuous()[0]
	// Levels 1, 2, and 3 hold 7500, 1875, and 469 bins of 4000, 16000, and
	// 64000 us over the 30 s of the channel.
	tests := []struct {
		name       string
		start, end int64
		bins       int64
		want       int
	}{
		{"one bin takes the coarsest level", windowStart, windowEnd, 1, 3},
		{"bins below 1 count as 1", windowStart, windowEnd, 0, 3},
		{"negative bins count as 1", windowStart, windowEnd, -5, 3},
		{"exactly the coarsest level", windowStart, windowEnd, 469, 3},
		{"one above the coarsest level", windowStart, windowEnd, 470, 2},
		{"middle level", windowStart, windowEnd, 1000, 2},
		{"the finest level", windowStart, windowEnd, 7500, 1},
		{"more bins than level 1 holds", windowStart, windowEnd, 7501, 0},
		{"half the channel, coarsest", 0, 15_000_000, 235, 3},
		{"half the channel, middle", 0, 15_000_000, 236, 2},
		{"half the channel, finest", 0, 15_000_000, 3750, 1},
		{"half the channel, raw", 0, 15_000_000, 3751, 0},
		{"empty window", 5, 5, 1, 0},
		{"reversed window", 9, 5, 1, 0},
		{"window past the end", 40_000_000, 50_000_000, 1, 0},
		{"window before the start", -50_000_000, -40_000_000, 1, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := c.LevelFor(tc.start, tc.end, tc.bins); got != tc.want {
				t.Errorf("LevelFor(%d, %d, %d) = %d, want %d", tc.start,
					tc.end, tc.bins, got, tc.want)
			}
		})
	}
	t.Run("channel without levels", func(t *testing.T) {
		s := syntheticStore(t, ramp(100), 50)
		if got := openSynthetic(t, s, nil).LevelFor(windowStart, windowEnd,
			1); got != 0 {
			t.Errorf("LevelFor() = %d, want 0", got)
		}
	})
}

func TestLevelsReturnsACopy(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	levels := c.Levels()
	levels[0].Members[0] = "x"
	levels[0].Number = 9
	again := c.Levels()
	if again[0].Number != 1 || again[0].Members[0] != "minmax" {
		t.Errorf("Levels() changed after a caller edit: %+v", again[0])
	}
	if got := openSynthetic(t, syntheticStore(t, ramp(100), 50),
		nil).Levels(); got != nil {
		t.Errorf("Levels() of a channel without levels = %v, want nil", got)
	}
}

func TestReadLevelBatches(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	whole := readLevel(t, c, 1, windowStart, windowEnd, nil)
	if whole.batches != 1 || len(whole.min) != 7500 {
		t.Fatalf("default read: %d batches of %d bins, want 1 of 7500",
			whole.batches, len(whole.min))
	}
	for _, limit := range []int{1, 7, 1000, 7500, 9000} {
		d := readLevel(t, c, 1, windowStart, windowEnd,
			&LevelReadOptions{MaxBins: limit})
		if want := (7500 + limit - 1) / limit; d.batches != want {
			t.Errorf("MaxBins %d: %d batches, want %d", limit, d.batches,
				want)
		}
		if !slices.Equal(d.min, whole.min) ||
			!slices.Equal(d.count, whole.count) ||
			!slices.Equal(d.times, whole.times) {
			t.Errorf("MaxBins %d: the joined batches differ from one read",
				limit)
		}
	}
	for _, limit := range []int{0, -1} {
		if d := readLevel(t, c, 1, windowStart, windowEnd,
			&LevelReadOptions{MaxBins: limit}); d.batches != 1 {
			t.Errorf("MaxBins %d: %d batches, want 1", limit, d.batches)
		}
	}
}

func TestReadLevelWindows(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	tests := []struct {
		name       string
		start, end int64
		first, n   int64
	}{
		{"whole channel", windowStart, windowEnd, 0, 7500},
		{"window inside a bin", 4001, 4002, 1, 1},
		{"window across two bins", 3999, 4001, 0, 2},
		{"end on a bin boundary", 0, 8000, 0, 2},
		{"start on a bin boundary", 8000, 16_000, 2, 2},
		{"end of the channel", 29_990_000, windowEnd, 7497, 3},
		{"empty window", 4000, 4000, 1, 0},
		{"reversed window", 8000, 4000, 2, 0},
		{"before the channel", -9000, -1, 0, 0},
		{"after the channel", 31_000_000, 32_000_000, 7500, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := readLevel(t, c, 1, tc.start, tc.end, nil)
			if int64(len(d.min)) != tc.n || (tc.n > 0 &&
				d.first != tc.first) {
				t.Errorf("read %d bins from %d, want %d from %d",
					len(d.min), d.first, tc.n, tc.first)
			}
			if tc.n == 0 && d.batches != 0 {
				t.Errorf("an empty window yielded %d batches", d.batches)
			}
		})
	}
}

func TestReadLevelMembers(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/conformance/continuous_dc_offset").
		Continuous()[0]
	tests := []struct {
		name                string
		members             []string
		mean, variance, cnt bool
	}{
		{"every member", nil, true, true, true},
		{"empty list", []string{}, false, false, false},
		{"mean only", []string{"mean"}, true, false, false},
		{"var and count", []string{"var", "count"}, false, true, true},
		{"minmax named", []string{"minmax"}, false, false, false},
		{"repeated name", []string{"mean", "mean"}, true, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := readLevel(t, c, 2, windowStart, windowEnd,
				&LevelReadOptions{Members: tc.members})
			if (d.mean != nil) != tc.mean || (d.variance != nil) !=
				tc.variance || (d.count != nil) != tc.cnt ||
				len(d.min) != 256 {
				t.Errorf("mean=%v var=%v count=%v over %d bins, want "+
					"%v %v %v over 256", d.mean != nil, d.variance != nil,
					d.count != nil, len(d.min), tc.mean, tc.variance,
					tc.cnt)
			}
		})
	}
}

func TestReadLevelRejectsBadRequests(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/conformance/continuous_30khz").
		Continuous()[0]
	tests := []struct {
		name  string
		level int
		opts  *LevelReadOptions
	}{
		{"level 0", 0, nil},
		{"negative level", -1, nil},
		{"level past the last", 7, nil},
		{"unknown member", 1, &LevelReadOptions{Members: []string{"x"}}},
		{"member the level lacks", 1,
			&LevelReadOptions{Members: []string{"var"}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var errs []error
			for b, err := range c.ReadLevel(context.Background(), tc.level,
				windowStart, windowEnd, tc.opts) {
				if err == nil {
					t.Errorf("yielded bins from %d", b.First)
				}
				errs = append(errs, err)
			}
			if len(errs) != 1 || errs[0] == nil ||
				errors.Is(errs[0], ErrInvalidBundle) {
				t.Errorf("errors = %v, want one request error", errs)
			}
		})
	}
}

func TestReadLevelOwnsItsSlices(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	for b := range c.ReadLevel(context.Background(), 1, 0, 80_000, nil) {
		for i := range b.Min {
			b.Min[i], b.Count[i] = -1, 99
		}
	}
	d := readLevel(t, c, 1, 0, 80_000, nil)
	if d.min[0] == -1 || d.count[0] == 99 {
		t.Error("changing a yielded slice changed a later read")
	}
}

func TestReadLevelStopsEarly(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	for range c.ReadLevel(context.Background(), 1, 0, 1000, nil) {
	}
	before := runtime.NumGoroutine()
	batches := 0
	for b, err := range c.ReadLevel(context.Background(), 1, windowStart,
		windowEnd, &LevelReadOptions{MaxBins: 100}) {
		if err != nil {
			t.Fatal(err)
		}
		_ = b
		batches++
		break
	}
	if batches != 1 {
		t.Fatalf("got %d batches, want 1", batches)
	}
	waitForGoroutines(t, before)
}

func TestReadLevelStopsWhenTheContextIsCanceled(t *testing.T) {
	c := openDir(t, testutil.Testdata(t)+"/sample.zarr").Continuous()[0]
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var errs []error
	for b, err := range c.ReadLevel(ctx, 1, windowStart, windowEnd, nil) {
		if err == nil {
			t.Errorf("yielded bins from %d", b.First)
		}
		errs = append(errs, err)
	}
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
		t.Errorf("errors = %v, want one context.Canceled", errs)
	}
}

func TestReadLevelReportsErrors(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T, s *testutil.MemStore) store.Store
		want error
	}{
		{"store failure", func(t *testing.T,
			s *testutil.MemStore) store.Store {
			return &selective{Store: s, fail: map[string]error{
				"0/1/count/c/0": store.ErrForbidden,
			}}
		}, store.ErrForbidden},
		{"corrupt count chunk", func(t *testing.T,
			s *testutil.MemStore) store.Store {
			s.Set("0/1/count/c/0", []byte{1, 2, 3})
			return s
		}, ErrInvalidBundle},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := fixtureStore(t, "continuous_30khz")
			c := openSynthetic(t, tc.run(t, mem), nil)
			var got error
			for _, err := range c.ReadLevel(context.Background(), 1,
				windowStart, windowEnd, nil) {
				if err != nil {
					got = err
				}
			}
			if !errors.Is(got, tc.want) {
				t.Errorf("error = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOpenRejectsBrokenLevels(t *testing.T) {
	level := func(t *testing.T, d map[string]any, n string) map[string]any {
		attrs := testutil.Node(t, d, "0/"+n)["attributes"]
		return attrs.(map[string]any)["tsz"].(map[string]any)
	}
	tests := []struct {
		name string
		edit func(t *testing.T, d map[string]any)
	}{
		{"level stored as an array", func(t *testing.T, d map[string]any) {
			m := testutil.Metadata(t, d)
			m["0/7"] = m["0/1/minmax"]
		}},
		{"gap in the level numbers", func(t *testing.T, d map[string]any) {
			m := testutil.Metadata(t, d)
			m["0/8"] = m["0/1"]
		}},
		{"missing period", func(t *testing.T, d map[string]any) {
			delete(level(t, d, "1"), "period_us")
		}},
		{"period of 0", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 0
		}},
		{"period as a string", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = "133.3"
		}},
		{"period of one sample", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 33.333333333333336
		}},
		{"period off the sample grid", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 150
		}},
		{"period too wide", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 1e30
		}},
		{"level 2 not a multiple of level 1", func(t *testing.T,
			d map[string]any) {
			level(t, d, "2")["period_us"] = 200
		}},
		{"level 2 equal to level 1", func(t *testing.T, d map[string]any) {
			level(t, d, "2")["period_us"] = 133.33333333333334
		}},
		{"missing minmax", func(t *testing.T, d map[string]any) {
			delete(testutil.Metadata(t, d), "0/2/minmax")
		}},
		{"minmax of the wrong shape", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "0/2/minmax")["shape"] = []any{375, 3}
		}},
		{"mean of the wrong shape", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "0/2/mean")["shape"] = []any{374}
		}},
		{"count of floats", func(t *testing.T, d map[string]any) {
			count := testutil.Node(t, d, "0/2/count")
			count["data_type"] = "float32"
			count["fill_value"] = "NaN"
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureStore(t, "continuous_30khz")
			s.EditJSON(t, "zarr.json", func(doc map[string]any) {
				tc.edit(t, doc)
			})
			_, err := Open(context.Background(), s, nil)
			if !errors.Is(err, ErrInvalidBundle) {
				t.Fatalf("Open() error = %v, want ErrInvalidBundle", err)
			}
		})
	}
}

func TestReadLevelClampsMaxBins(t *testing.T) {
	const bins = int64(1) << 40
	s := fixtureStore(t, "continuous_30khz")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		m := testutil.Metadata(t, doc)
		for name := range m {
			for _, n := range []string{"2", "3", "4", "5", "6"} {
				if name == "0/"+n || strings.HasPrefix(name, "0/"+n+"/") {
					delete(m, name)
				}
			}
		}
		testutil.Node(t, doc, "0/raw")["shape"] = []any{4 * bins}
		testutil.Node(t, doc, "0/1/minmax")["shape"] = []any{bins, 2}
		for _, name := range []string{"mean", "var", "count"} {
			if _, ok := m["0/1/"+name]; ok {
				testutil.Node(t, doc, "0/1/"+name)["shape"] = []any{bins}
			}
		}
	})
	b, err := Open(context.Background(), s, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := b.Continuous()[0]
	opts := &LevelReadOptions{Members: []string{}, MaxBins: math.MaxInt}
	for bins, err := range c.ReadLevel(context.Background(), 1, 0,
		windowEnd, opts) {
		if err != nil {
			t.Fatalf("ReadLevel() error = %v", err)
		}
		if len(bins.Min) != maxReadElements/2 {
			t.Errorf("first batch holds %d bins, want %d", len(bins.Min),
				maxReadElements/2)
		}
		break
	}
}
