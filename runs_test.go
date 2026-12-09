package tszarr

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func TestRunsMatchTheManifest(t *testing.T) {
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
				got, err := cc.Runs(context.Background())
				if err != nil {
					t.Fatalf("channel %d: Runs() error = %v", want.Index,
						err)
				}
				if len(got) != len(want.Runs) {
					t.Fatalf("channel %d: Runs() = %v, want %v", want.Index,
						got, want.Runs)
				}
				for i, run := range got {
					w := want.Runs[i]
					if run.FirstSample != w[0] || run.NumSamples != w[1] ||
						run.TimeUs != w[2] {
						t.Errorf("channel %d: Runs()[%d] = %+v, want %v",
							want.Index, i, run, w)
					}
				}
			}
		})
	}
}

func TestRunsReturnsACopy(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/conformance/continuous_runs")
	c := b.Continuous()[0]
	first, err := c.Runs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	first[0].NumSamples = -1
	second, err := c.Runs(context.Background())
	if err != nil || second[0].NumSamples != 1500 {
		t.Errorf("Runs() = %v, %v after a change to an earlier result",
			second, err)
	}
}

// runsStore returns the continuous_runs fixture with its runs array
// replaced by an uncompressed array that holds rows.
func runsStore(t *testing.T, rows [][3]int64) *testutil.MemStore {
	t.Helper()
	s := fixtureStore(t, "continuous_runs")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		node := testutil.Node(t, doc, "0/runs")
		node["shape"] = []any{len(rows), 3}
		node["chunk_grid"] = map[string]any{
			"name": "regular",
			"configuration": map[string]any{
				"chunk_shape": []any{len(rows), 3},
			},
		}
		node["codecs"] = []any{map[string]any{
			"name":          "bytes",
			"configuration": map[string]any{"endian": "little"},
		}}
	})
	data := make([]byte, 0, len(rows)*24)
	for _, row := range rows {
		for _, v := range row {
			data = binary.LittleEndian.AppendUint64(data, uint64(v))
		}
	}
	s.Set("0/runs/c/0/0", data)
	return s
}

func TestRunsRejectBrokenTables(t *testing.T) {
	tests := []struct {
		name string
		rows [][3]int64
		want string
	}{
		{"row 0 does not start at sample 0",
			[][3]int64{{1, 1499, 0}, {2200, 1000, 2200400},
				{3200, 800, 3200450}}, "runs row 0"},
		{"row 0 time differs from offset_us",
			[][3]int64{{0, 1500, 5}, {2200, 1000, 2200400},
				{3200, 800, 3200450}}, "runs row 0"},
		{"a run has no samples",
			[][3]int64{{0, 1500, 0}, {2200, 0, 2200400},
				{3200, 800, 3200450}}, "runs row 1 holds 0 samples"},
		{"first samples do not ascend",
			[][3]int64{{0, 1500, 0}, {0, 1000, 2200400},
				{3200, 800, 3200450}}, "column 0 must ascend"},
		{"times do not ascend",
			[][3]int64{{0, 1500, 0}, {2200, 1000, 0},
				{3200, 800, 3200450}}, "column 2 must ascend"},
		{"a run starts inside the previous run",
			[][3]int64{{0, 1500, 0}, {1000, 2200, 1000000},
				{3200, 800, 3200450}}, "inside run 0"},
		{"the last run stops before the end of raw",
			[][3]int64{{0, 1500, 0}, {2200, 1000, 2200400},
				{3200, 700, 3200450}}, "must end at the end of raw"},
		{"the last run runs past the end of raw",
			[][3]int64{{0, 1500, 0}, {2200, 1000, 2200400},
				{3200, 801, 3200450}}, "must end at the end of raw"},
		{"a run end overflows",
			[][3]int64{{0, 1500, 0}, {2200, math.MaxInt64, 2200400}},
			"must end at the end of raw"},
		{"a run time is a sample period from the grid",
			[][3]int64{{0, 1500, 0}, {2200, 1000, 2201000},
				{3200, 800, 3200450}}, "one sample period"},
		{"a run time is a sample period before the grid",
			[][3]int64{{0, 1500, 0}, {2200, 1000, 2199000},
				{3200, 800, 3200450}}, "one sample period"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, err := Open(context.Background(), runsStore(t, tc.rows), nil)
			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}
			c := b.Continuous()[0]
			for range 2 {
				_, err = c.Runs(context.Background())
				if !errors.Is(err, ErrInvalidBundle) ||
					!strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Runs() error = %v, want ErrInvalidBundle "+
						"with %q", err, tc.want)
				}
				if _, err := c.EndUs(context.Background()); err == nil {
					t.Error("EndUs() succeeded on a broken table")
				}
				_, _, err := c.IndexRange(context.Background(), 0, 1000)
				if !errors.Is(err, ErrInvalidBundle) {
					t.Errorf("IndexRange() error = %v, want ErrInvalidBundle",
						err)
				}
			}
		})
	}
}

func TestCheckRunsRules(t *testing.T) {
	// Each table is valid for a channel at 1 kHz with offset 0.
	const rate = 1000.0
	tests := []struct {
		name       string
		rows       []Run
		numSamples int64
		want       string
	}{
		{"one run covers the channel", []Run{{0, 20, 0}}, 20, ""},
		{"a pause shorter than a sample leaves a grid gap",
			[]Run{{0, 10, 0}, {10, 10, 10300}}, 20, ""},
		{"a run starts early on the grid",
			[]Run{{0, 10, 0}, {12, 10, 11800}}, 22, ""},
		{"a run starts at the end of the previous one",
			[]Run{{0, 10, 0}, {10, 10, 10000}}, 20, ""},
		{"a run starts before the previous one ends in time",
			[]Run{{0, 10, 0}, {10, 10, 9999}}, 20,
			"before the samples of run 0 end"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkRuns("channel 0", tc.rows, 0, rate, tc.numSamples)
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("checkRuns() error = %v, want none", err)
			case tc.want != "" && (err == nil ||
				!strings.Contains(err.Error(), tc.want)):
				t.Errorf("checkRuns() error = %v, want %q", err, tc.want)
			case err != nil && !errors.Is(err, ErrInvalidBundle):
				t.Errorf("error %v does not match ErrInvalidBundle", err)
			}
		})
	}
}

func TestCheckRunsEvaluatesBoundsInBinary64(t *testing.T) {
	// At 30 kHz the sample period is 33.333... us. A time one microsecond
	// below the period from the grid time passes, and one above fails.
	rows := func(time int64) []Run {
		return []Run{{0, 3, 0}, {3, 3, time}}
	}
	if err := checkRuns("channel 0", rows(133), 0, 30000, 6); err != nil {
		t.Errorf("a time 33 us from the grid time: %v", err)
	}
	if err := checkRuns("channel 0", rows(66), 0, 30000, 6); err == nil {
		t.Error("a time 34 us before the grid time passed")
	}
}

func TestRunsReadFailureIsNotCached(t *testing.T) {
	mem := runsStore(t, [][3]int64{{0, 1500, 0}, {2200, 1000, 2200400},
		{3200, 800, 3200450}})
	flaky := &flakyRuns{Store: mem, failures: 1}
	b, err := Open(context.Background(), flaky, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := b.Continuous()[0]
	if _, err := c.Runs(context.Background()); !errors.Is(err,
		store.ErrForbidden) {
		t.Fatalf("first Runs() error = %v, want ErrForbidden", err)
	}
	if errors.Is(err, ErrInvalidBundle) {
		t.Error("a store failure matches ErrInvalidBundle")
	}
	rows, err := c.Runs(context.Background())
	if err != nil || len(rows) != 3 {
		t.Fatalf("second Runs() = %v, %v, want 3 runs", rows, err)
	}
}

// flakyRuns fails the first reads of the runs array.
type flakyRuns struct {
	store.Store
	failures int
}

func (f *flakyRuns) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, "0/runs/") && f.failures > 0 {
		f.failures--
		return nil, store.ErrForbidden
	}
	return f.Store.Get(ctx, key)
}

func TestRunsAreReadOnce(t *testing.T) {
	counting := testutil.NewCountingStore(fixtureStore(t, "continuous_runs"))
	b, err := Open(context.Background(), counting, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := b.Continuous()[0]
	if got := counting.ByKey("0/runs/c/0/0"); len(got) != 0 {
		t.Fatalf("Open() read the runs array: %v", got)
	}
	for range 3 {
		if _, err := c.Runs(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.EndUs(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.IndexRange(context.Background(), 0, 10); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(counting.ByKey("0/runs/c/0/0")); got != 1 {
		t.Fatalf("got %d requests for the runs array, want 1: %v", got,
			counting.Requests())
	}
	first := counting.Len()
	if _, err := c.Runs(context.Background()); err != nil {
		t.Fatal(err)
	}
	if counting.Len() != first {
		t.Errorf("a repeated Runs() sent %d requests", counting.Len()-first)
	}
}

func TestRunsNilWithoutRunsArray(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/conformance/continuous_30khz")
	c := b.Continuous()[0]
	rows, err := c.Runs(context.Background())
	if rows != nil || err != nil {
		t.Errorf("Runs() = %v, %v, want nil", rows, err)
	}
}

func TestRunsHonorContext(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/conformance/continuous_runs")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := b.Continuous()[0]
	if _, err := c.Runs(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Runs() error = %v, want context.Canceled", err)
	}
	// The canceled call did not poison the channel.
	if _, err := c.Runs(context.Background()); err != nil {
		t.Errorf("Runs() after a canceled call: %v", err)
	}
}

func TestRunsLimit(t *testing.T) {
	s := fixtureStore(t, "continuous_runs")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		node := testutil.Node(t, doc, "0/runs")
		node["shape"] = []any{int64(1) << 40, 3}
	})
	b, err := Open(context.Background(), s, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.Continuous()[0].Runs(context.Background())
	if !errors.Is(err, ErrInvalidBundle) {
		t.Errorf("Runs() error = %v, want ErrInvalidBundle", err)
	}
}

// sampleTime returns the exact start time of sample i of a channel with
// runs.
func sampleTime(i, offset int64, period *big.Rat, rows []Run) *big.Rat {
	for _, r := range rows {
		if i >= r.FirstSample && i < r.endSample() {
			at := new(big.Rat).Mul(period, new(big.Rat).SetInt64(
				i-r.FirstSample))
			return at.Add(at, new(big.Rat).SetInt64(r.TimeUs))
		}
	}
	at := new(big.Rat).Mul(period, new(big.Rat).SetInt64(i))
	return at.Add(at, new(big.Rat).SetInt64(offset))
}

// bruteRunRange finds the samples that overlap [start, end) by testing each
// one. Its sample times must not decrease.
func bruteRunRange(start, end, offset int64, period *big.Rat, rows []Run,
	length int64) (first, stop int64) {
	s := new(big.Rat).SetInt64(start)
	e := new(big.Rat).SetInt64(end)
	first, stop = length, length
	for i := int64(0); i < length; i++ {
		begin := sampleTime(i, offset, period, rows)
		finish := new(big.Rat).Add(begin, period)
		if first == length && finish.Cmp(s) > 0 {
			first = i
		}
		if begin.Cmp(e) >= 0 {
			stop = i
			break
		}
	}
	if end <= start {
		return first, first
	}
	return first, max(stop, first)
}

func TestRunIndexRangeMatchesBruteForce(t *testing.T) {
	tests := []struct {
		name   string
		rate   float64
		offset int64
		rows   []Run
		length int64
	}{
		{"1 kHz with pauses", 1000, 0, []Run{{0, 15, 0}, {22, 10, 22400},
			{32, 8, 32450}}, 40},
		{"pause shorter than a sample", 1000, 0, []Run{{0, 10, 0},
			{10, 10, 10300}}, 20},
		{"pause with a grid gap", 1000, 0, []Run{{0, 10, 0},
			{11, 10, 11200}}, 21},
		{"30 kHz", 30000, -5, []Run{{0, 20, -5}, {26, 20, 867},
			{50, 10, 1672}}, 60},
		{"24414.0625 Hz", 24414.0625, 100, []Run{{0, 30, 100},
			{34, 30, 1494}}, 64},
		{"one run", 1000, 250, []Run{{0, 12, 250}}, 12},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			period := entryPeriod(tc.rate, 1)
			if err := checkRuns("test", tc.rows, tc.offset, tc.rate,
				tc.length); err != nil {
				t.Fatalf("the table is invalid: %v", err)
			}
			var starts []int64
			for i := int64(-2); i <= tc.length+2; i++ {
				at, _ := sampleTime(i, tc.offset, period, tc.rows).
					Float64()
				for d := int64(-2); d <= 2; d++ {
					starts = append(starts, int64(math.Round(at))+d)
				}
			}
			for _, start := range starts {
				for _, width := range []int64{0, 1, 2, 5, 40, 90} {
					end := start + width
					first, stop := runIndexRange(start, end, tc.offset,
						tc.rows, period, tc.length)
					wantFirst, wantStop := bruteRunRange(start, end,
						tc.offset, period, tc.rows, tc.length)
					if first != wantFirst || stop != wantStop {
						t.Fatalf("[%d, %d) = [%d, %d), want [%d, %d)",
							start, end, first, stop, wantFirst, wantStop)
					}
				}
			}
		})
	}
}

func TestRunIndexRangeEdges(t *testing.T) {
	rows := []Run{{0, 1500, 0}, {2200, 1000, 2200400}, {3200, 800, 3200450}}
	period := entryPeriod(1000, 1)
	tests := []struct {
		name                string
		start, end          int64
		wantFirst, wantStop int64
	}{
		{"whole channel", 0, 4000450, 0, 4000},
		{"extreme bounds", math.MinInt64, math.MaxInt64, 0, 4000},
		{"before the channel", -5000, 0, 0, 0},
		{"past the channel", 4000450, 5000000, 4000, 4000},
		{"gap samples between runs", 1500000, 2200000, 1500, 2200},
		{"window inside the pause", 1600000, 1700000, 1600, 1700},
		{"empty window at a run start", 2200400, 2200400, 2200, 2200},
		{"window ending at a run start excludes it", 2199000, 2200400,
			2199, 2200},
		{"window starting inside the first sample of a run", 2200500,
			2200600, 2200, 2201},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			first, stop := runIndexRange(tc.start, tc.end, 0, rows, period,
				4000)
			if first != tc.wantFirst || stop != tc.wantStop {
				t.Errorf("runIndexRange() = [%d, %d), want [%d, %d)", first,
					stop, tc.wantFirst, tc.wantStop)
			}
		})
	}
}

func TestEndUs(t *testing.T) {
	tests := []struct {
		name    string
		fixture string
		want    int64
	}{
		{"channel with runs ends at its last run", "continuous_runs",
			4000450},
		{"channel at 30 kHz rounds up", "continuous_30khz", 200000},
		{"channel at 24414.0625 Hz", "continuous_24414hz", 204800},
		{"channel without samples", "continuous_empty", 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := openDir(t, testutil.Testdata(t)+"/conformance/"+tc.fixture)
			got, err := b.Continuous()[0].EndUs(context.Background())
			if err != nil || got != tc.want {
				t.Errorf("EndUs() = %d, %v, want %d", got, err, tc.want)
			}
		})
	}
	t.Run("offset is added", func(t *testing.T) {
		s := fixtureStore(t, "continuous_30khz")
		s.EditJSON(t, "zarr.json", func(doc map[string]any) {
			tsz := testutil.Node(t, doc, "0")["attributes"].(map[string]any)
			tsz["tsz"].(map[string]any)["offset_us"] = -1000
		})
		b, err := Open(context.Background(), s, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.Continuous()[0].EndUs(context.Background())
		if err != nil || got != 199000 {
			t.Errorf("EndUs() = %d, %v, want 199000", got, err)
		}
	})
}

func TestIndexRangeOfAChannelWithoutRuns(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/conformance/continuous_30khz")
	c := b.Continuous()[0]
	// Sample i starts at i * 1e6 / 30000 us, so sample 3 starts at 100 us
	// and sample 1 spans [33.3, 66.7).
	tests := []struct {
		start, end          int64
		wantFirst, wantStop int64
	}{
		{0, 100, 0, 3},
		{34, 100, 1, 3},
		{100, 100, 3, 3},
		{math.MinInt64, math.MaxInt64, 0, 6000},
		{200000, 300000, 6000, 6000},
	}
	for _, tc := range tests {
		first, stop, err := c.IndexRange(context.Background(), tc.start,
			tc.end)
		if err != nil || first != tc.wantFirst || stop != tc.wantStop {
			t.Errorf("IndexRange(%d, %d) = [%d, %d), %v, want [%d, %d)",
				tc.start, tc.end, first, stop, err, tc.wantFirst,
				tc.wantStop)
		}
	}
}
