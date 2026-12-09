package tszarr

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

// countRows returns the counts of a read as rows of one slice per bin.
func countRows(c Counts) [][]uint32 {
	var rows [][]uint32
	for i := range c.Len() {
		rows = append(rows, c.Count[i*c.NumLabels:(i+1)*c.NumLabels])
	}
	return rows
}

func TestCountLevelsMatchManifest(t *testing.T) {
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
				e, ok := c.(*EventChannel)
				if !ok {
					continue
				}
				checkCountLevels(t, e, want)
			}
		})
	}
}

func checkCountLevels(t *testing.T, e *EventChannel,
	want *testutil.ManifestChannel) {
	t.Helper()
	levels := e.CountLevels()
	if len(levels) != len(want.CountLevels) {
		t.Fatalf("channel %d has %d count levels, want %d", want.Index,
			len(levels), len(want.CountLevels))
	}
	labels, err := e.NumLabels(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for i, w := range want.CountLevels {
		l := levels[i]
		if l.Number != w.Level || l.PeriodUs != w.PeriodUs ||
			l.OffsetUs != w.OffsetUs || l.Bins != w.Bins ||
			l.NumLabels != labels {
			t.Errorf("count level %d = %+v, want %+v with %d labels",
				w.Level, l, w, labels)
		}
		got, err := e.ReadCounts(context.Background(), w.Level,
			math.MinInt64, math.MaxInt64)
		if err != nil {
			t.Fatal(err)
		}
		if int64(got.Len()) != w.Bins || got.First != 0 {
			t.Fatalf("count level %d: read %d bins from %d, want %d from 0",
				w.Level, got.Len(), got.First, w.Bins)
		}
		for j, row := range countRows(got) {
			for k, v := range row {
				if int64(v) != w.Count[j][k] {
					t.Errorf("count level %d bin %d label %d = %d, want %d",
						w.Level, j, k, v, w.Count[j][k])
				}
			}
		}
		if !slices.Equal(got.LabelNames, e.LabelNames) {
			t.Errorf("LabelNames = %v, want %v", got.LabelNames,
				e.LabelNames)
		}
	}
}

func TestReadCountsMatchesParity(t *testing.T) {
	rowLimit := testutil.LoadParity(t).RowLimit
	eachParityEvent(t, func(t *testing.T, e *EventChannel,
		want *testutil.ParityChannel) {
		levels := e.CountLevels()
		if len(levels) != len(want.CountLevels) {
			t.Fatalf("%d count levels, want %d", len(levels),
				len(want.CountLevels))
		}
		for i, w := range want.CountLevels {
			l := levels[i]
			if l.Number != w.Level || l.PeriodUs != w.PeriodUs ||
				l.OffsetUs != w.OffsetUs || l.Bins != w.Bins ||
				l.NumLabels != w.NumLabels {
				t.Errorf("count level %d = %+v, want %+v", w.Level, l, w)
			}
		}
		for _, tc := range want.Cases {
			if tc.Level == 0 || !strings.HasPrefix(tc.ID, "C") {
				continue
			}
			got, err := e.ReadCounts(context.Background(), tc.Level,
				tc.StartUs, tc.EndUs)
			if err != nil {
				t.Errorf("%s: ReadCounts() error = %v", tc.ID, err)
				continue
			}
			if int64(got.Len()) != tc.Len || got.First != tc.First ||
				float64(got.PeriodUs) != tc.PeriodUs {
				t.Errorf("%s: read %d bins from %d of period %d, want %d "+
					"from %d of period %v", tc.ID, got.Len(), got.First,
					got.PeriodUs, tc.Len, tc.First, tc.PeriodUs)
				continue
			}
			checkRows(t, tc, "count", rowLimit, countRows(got),
				func(a []uint32, b []int) bool {
					return slices.EqualFunc(a, b, func(x uint32, y int) bool {
						return int(x) == y
					})
				})
			switch {
			case tc.TimeUs0 == nil && got.Len() > 0:
				t.Errorf("%s: golden has no first time for %d bins", tc.ID,
					got.Len())
			case tc.TimeUs0 != nil && !sameFloat64(got.TimeUs(0),
				*tc.TimeUs0):
				t.Errorf("%s: first time = %v, want %v", tc.ID,
					got.TimeUs(0), *tc.TimeUs0)
			}
		}
	})
}

func TestReadCountsWindows(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	// Level 1 has 24 bins of 16000 us from -48000.
	tests := []struct {
		name       string
		start, end int64
		first, n   int64
	}{
		{"whole level", math.MinInt64, math.MaxInt64, 0, 24},
		{"window inside a bin", -47_000, -46_000, 0, 1},
		{"window across two bins", -49_000, -47_000, 0, 1},
		{"window on a bin boundary", -32_000, 0, 1, 2},
		{"empty window", 0, 0, 3, 0},
		{"reversed window", 0, -32_000, 3, 0},
		{"before the level", -500_000, -400_000, 0, 0},
		{"after the level", 400_000, 500_000, 24, 0},
		{"last bin", 320_000, 336_000, 23, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := e.ReadCounts(context.Background(), 1, tc.start,
				tc.end)
			if err != nil || int64(got.Len()) != tc.n || (tc.n > 0 &&
				got.First != tc.first) {
				t.Errorf("ReadCounts(%d, %d) = %d bins from %d, %v, want "+
					"%d from %d", tc.start, tc.end, got.Len(), got.First,
					err, tc.n, tc.first)
			}
		})
	}
}

func TestCountsTimeUs(t *testing.T) {
	c := Counts{First: 2, PeriodUs: 16_000, OffsetUs: -48_000, NumLabels: 1,
		Count: make([]uint32, 3)}
	for k, want := range []float64{-16_000, 0, 16_000} {
		if got := c.TimeUs(k); got != want {
			t.Errorf("TimeUs(%d) = %v, want %v", k, got, want)
		}
	}
	if (&Counts{}).Len() != 0 {
		t.Error("Len() of an empty Counts is not 0")
	}
}

func TestCountLevelsReturnsACopy(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	levels := e.CountLevels()
	levels[0].PeriodUs = 1
	if again := e.CountLevels(); again[0].PeriodUs != 16_000 {
		t.Errorf("PeriodUs = %d after a caller edit, want 16000",
			again[0].PeriodUs)
	}
	got, err := e.ReadCounts(context.Background(), 1, math.MinInt64,
		math.MaxInt64)
	if err != nil || got.Len() != 24 {
		t.Errorf("ReadCounts() = %d bins, %v, want 24", got.Len(), err)
	}
	if e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_empty"); e.CountLevels() !=
		nil {
		t.Error("a channel without count levels returned some")
	}
}

func TestCountLevelFor(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	// With both bounds open the window is [-40000, 328401). The levels hold
	// 24, 7, and 3 bins of it.
	tests := []struct {
		name       string
		start, end int64
		bins       int64
		want       int
	}{
		{"open window, 1 bin", math.MinInt64, math.MaxInt64, 1, 3},
		{"open window, 3 bins", math.MinInt64, math.MaxInt64, 3, 3},
		{"open window, 4 bins", math.MinInt64, math.MaxInt64, 4, 2},
		{"open window, 7 bins", math.MinInt64, math.MaxInt64, 7, 2},
		{"open window, 8 bins", math.MinInt64, math.MaxInt64, 8, 1},
		{"open window, 24 bins", math.MinInt64, math.MaxInt64, 24, 1},
		{"open window, 25 bins", math.MinInt64, math.MaxInt64, 25, 0},
		{"bins below 1", math.MinInt64, math.MaxInt64, 0, 3},
		{"negative bins", math.MinInt64, math.MaxInt64, -4, 3},
		{"given bounds", -48_000, -48_000 + 8*16_000, 8, 1},
		{"given bounds, one more bin", -48_000, -48_000 + 8*16_000, 9, 0},
		{"open start, 1 bin", math.MinInt64, 0, 1, 3},
		{"open start, 3 bins", math.MinInt64, 0, 3, 1},
		{"open start, 4 bins", math.MinInt64, 0, 4, 0},
		{"open start before the first event", math.MinInt64, -100_000, 1,
			0},
		{"open end, 2 bins", 0, math.MaxInt64, 2, 3},
		{"open end, 3 bins", 0, math.MaxInt64, 3, 2},
		{"open end, 22 bins", 0, math.MaxInt64, 22, 0},
		{"open end past the first event", 400_000, math.MaxInt64, 1, 0},
		{"empty window", 5, 5, 1, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := e.CountLevelFor(context.Background(), tc.start,
				tc.end, tc.bins)
			if err != nil || got != tc.want {
				t.Errorf("CountLevelFor(%d, %d, %d) = %d, %v, want %d",
					tc.start, tc.end, tc.bins, got, err, tc.want)
			}
		})
	}
}

func TestCountLevelForWithoutEventsOrLevels(t *testing.T) {
	sample := openDir(t, testutil.Testdata(t)+"/sample.zarr").Events()
	tests := []struct {
		name string
		e    *EventChannel
	}{
		{"no events", eventChannelOf(t,
			testutil.Testdata(t)+"/conformance/events_empty")},
		// Channel 5 of the sample bundle has events and no count levels.
		{"no count levels", sample[1]},
	}
	for _, tc := range tests {
		got, err := tc.e.CountLevelFor(context.Background(), math.MinInt64,
			math.MaxInt64, 1)
		if err != nil || got != 0 {
			t.Errorf("%s: CountLevelFor() = %d, %v, want 0", tc.name, got,
				err)
		}
	}
}

func TestCountLevelForReadsOnlyForOpenBounds(t *testing.T) {
	counting := testutil.NewCountingStore(fixtureStore(t,
		"events_all_columns"))
	e := openEvents(t, counting, nil)
	counting.Reset()
	if _, err := e.CountLevelFor(context.Background(), 0, 100_000,
		1); err != nil || counting.Len() != 0 {
		t.Errorf("finite bounds: error %v with %d requests, want none", err,
			counting.Len())
	}
	if _, err := e.CountLevelFor(context.Background(), math.MinInt64,
		math.MaxInt64, 1); err != nil || counting.Len() == 0 {
		t.Errorf("open bounds: error %v with %d requests, want some", err,
			counting.Len())
	}
}

func TestReadCountsRejectsBadRequests(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	for _, level := range []int{0, -1, 4} {
		_, err := e.ReadCounts(context.Background(), level, 0, 10)
		if err == nil || errors.Is(err, ErrInvalidBundle) {
			t.Errorf("level %d: error = %v, want a request error", level,
				err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.ReadCounts(ctx, 1, 0, 10); !errors.Is(err,
		context.Canceled) {
		t.Errorf("canceled context: error = %v", err)
	}
}

// failingKey fails every kind of read of one key.
type failingKey struct {
	store.Store
	key string
	err error
}

func (f *failingKey) Get(ctx context.Context, key string) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.Get(ctx, key)
}

func (f *failingKey) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.GetRange(ctx, key, off, n)
}

func (f *failingKey) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.GetSuffix(ctx, key, n)
}

func TestReadCountsReportsErrors(t *testing.T) {
	t.Run("store failure", func(t *testing.T) {
		s := &failingKey{Store: fixtureStore(t, "events_all_columns"),
			key: "9/1/count/c/0/0", err: store.ErrForbidden}
		e := openEvents(t, s, nil)
		if _, err := e.ReadCounts(context.Background(), 1, math.MinInt64,
			math.MaxInt64); !errors.Is(err, store.ErrForbidden) {
			t.Errorf("error = %v, want ErrForbidden", err)
		}
	})
	t.Run("corrupt counts", func(t *testing.T) {
		s := fixtureStore(t, "events_all_columns")
		s.Set("9/1/count/c/0/0", []byte{1, 2, 3})
		e := openEvents(t, s, nil)
		if _, err := e.ReadCounts(context.Background(), 1, math.MinInt64,
			math.MaxInt64); !errors.Is(err, ErrInvalidBundle) {
			t.Errorf("error = %v, want ErrInvalidBundle", err)
		}
	})
}

func TestOpenRejectsBrokenCountLevels(t *testing.T) {
	level := func(t *testing.T, d map[string]any, n string) map[string]any {
		attrs := testutil.Node(t, d, "9/"+n)["attributes"]
		return attrs.(map[string]any)["tsz"].(map[string]any)
	}
	tszOf := func(t *testing.T, d map[string]any) map[string]any {
		attrs := testutil.Node(t, d, "9")["attributes"].(map[string]any)
		return attrs["tsz"].(map[string]any)
	}
	tests := []struct {
		name string
		edit func(t *testing.T, d map[string]any)
	}{
		{"count level stored as an array", func(t *testing.T,
			d map[string]any) {
			m := testutil.Metadata(t, d)
			m["9/4"] = m["9/1/count"]
		}},
		{"gap in the level numbers", func(t *testing.T, d map[string]any) {
			m := testutil.Metadata(t, d)
			m["9/5"] = m["9/1"]
		}},
		{"missing period", func(t *testing.T, d map[string]any) {
			delete(level(t, d, "1"), "period_us")
		}},
		{"period of 0", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 0
		}},
		{"fractional period", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = 16000.5
		}},
		{"period as a string", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["period_us"] = "16000"
		}},
		{"offset that is not a multiple of the period", func(t *testing.T,
			d map[string]any) {
			level(t, d, "1")["offset_us"] = -47_999
		}},
		{"offset past the time limit", func(t *testing.T, d map[string]any) {
			level(t, d, "1")["offset_us"] = int64(-9007199254740992)
		}},
		{"level 2 not a multiple of level 1", func(t *testing.T,
			d map[string]any) {
			level(t, d, "2")["period_us"] = 40_000
		}},
		{"level 2 equal to level 1", func(t *testing.T, d map[string]any) {
			level(t, d, "2")["period_us"] = 16_000
		}},
		{"missing count", func(t *testing.T, d map[string]any) {
			delete(testutil.Metadata(t, d), "9/2/count")
		}},
		{"count of rank 1", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "9/2/count")["shape"] = []any{7}
		}},
		{"count of floats", func(t *testing.T, d map[string]any) {
			node := testutil.Node(t, d, "9/2/count")
			node["data_type"] = "float32"
			node["fill_value"] = "NaN"
		}},
		{"count with a column too many", func(t *testing.T,
			d map[string]any) {
			testutil.Node(t, d, "9/1/count")["shape"] = []any{24, 4}
		}},
		{"level 2 with other columns than level 1", func(t *testing.T,
			d map[string]any) {
			delete(tszOf(t, d), "label_names")
			testutil.Node(t, d, "9/2/count")["shape"] = []any{7, 4}
		}},
		{"waveform_mean rows differ from count level 1", func(t *testing.T,
			d map[string]any) {
			delete(tszOf(t, d), "label_names")
			testutil.Node(t, d, "9/waveform_mean")["shape"] = []any{4, 8}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureStore(t, "events_all_columns")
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

func TestReadCountsRejectsAnOversizedWindow(t *testing.T) {
	tests := []struct {
		name string
		bins int64
	}{
		{"one bin over the limit", maxReadElements/3 + 1},
		{"bins that exhaust memory", 1 << 40},
		{"bins whose element count wraps", 1 << 62},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := fixtureStore(t, "events_all_columns")
			s.EditJSON(t, "zarr.json", func(doc map[string]any) {
				node := testutil.Node(t, doc, "9/1/count")
				node["shape"] = []any{tt.bins, 3}
			})
			e := openEvents(t, s, nil)
			got, err := e.ReadCounts(context.Background(), 1, math.MinInt64,
				math.MaxInt64)
			if err == nil || got.Count != nil ||
				!strings.Contains(err.Error(), "more than") {
				t.Errorf("ReadCounts() = %d counts, %v, want an error "+
					"about too many elements", len(got.Count), err)
			}
		})
	}
}

func TestOpenAcceptsCountLevelsWithoutLabelNames(t *testing.T) {
	s := fixtureStore(t, "events_all_columns")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		attrs := testutil.Node(t, doc, "9")["attributes"].(map[string]any)
		delete(attrs["tsz"].(map[string]any), "label_names")
	})
	e := openEvents(t, s, nil)
	if n, err := e.NumLabels(context.Background()); err != nil || n != 2 {
		t.Errorf("NumLabels() = %d, %v, want 2", n, err)
	}
}
