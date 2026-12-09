package tszarr

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
)

// readWaveforms reads a window with waveforms and joins the batches. It
// checks that each batch holds a whole number of rows of the same count as
// its events.
func readWaveforms(t *testing.T, e *EventChannel, startUs, endUs int64,
	maxEvents int) (times []int64, waveforms []float32, batches int) {
	t.Helper()
	for b, err := range e.Read(context.Background(), startUs, endUs,
		&EventReadOptions{MaxEvents: maxEvents, Waveforms: true}) {
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
		if len(b.Waveforms) != len(b.TimesUs)*e.Waveform.Samples {
			t.Fatalf("batch %d: %d events and %d waveform values of %d "+
				"samples", batches, len(b.TimesUs), len(b.Waveforms),
				e.Waveform.Samples)
		}
		times = append(times, b.TimesUs...)
		waveforms = append(waveforms, b.Waveforms...)
		batches++
	}
	return times, waveforms, batches
}

// flattenFloats returns rows of the manifest as float32 values.
func flattenFloats(rows [][]testutil.Float) []float32 {
	var out []float32
	for _, row := range rows {
		for _, v := range row {
			out = append(out, float32(v))
		}
	}
	return out
}

func sameFloats(a, b []float32) bool {
	return slices.EqualFunc(a, b, sameFloat32)
}

func TestWaveformsMatchManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range []string{"events_all_columns", "events_empty"} {
		fixture := manifest.Fixtures[name]
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			for _, want := range fixture.Channels {
				c, _ := b.Channel(want.Index)
				e, ok := c.(*EventChannel)
				if !ok {
					continue
				}
				w := want.Waveform
				if !e.HasWaveforms || !e.HasWaveformMean || e.Waveform == nil {
					t.Fatalf("channel %d lacks waveforms", want.Index)
				}
				if *e.Waveform != (WaveformInfo{Samples: w.Samples,
					PeriodUs: w.PeriodUs, EventSample: w.EventSample}) {
					t.Errorf("Waveform = %+v, want %+v", *e.Waveform, w)
				}
				_, got, _ := readWaveforms(t, e, math.MinInt64, math.MaxInt64,
					5)
				if want := flattenFloats(w.Waveforms); !sameFloats(got,
					want) {
					t.Errorf("waveforms = %v, want %v", got, want)
				}
				mean, err := e.WaveformMean(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				wantMean := flattenFloats(w.WaveformMean)
				if len(mean) != len(wantMean) {
					t.Fatalf("waveform_mean has %d values, want %d",
						len(mean), len(wantMean))
				}
				for i, v := range wantMean {
					if !withinRelative(float64(mean[i]), float64(v)) {
						t.Errorf("waveform_mean[%d] = %v, want %v", i,
							mean[i], v)
					}
				}
			}
		})
	}
}

func TestWaveformsOfEventsInAWindow(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	fixture := manifest.Fixtures["events_all_columns"]
	want := fixture.Channels[9]
	e := openDir(t, fixture.Dir(t)).Events()[0]
	rows := flattenFloats(want.Waveform.Waveforms)
	p := want.Waveform.Samples
	for _, w := range [][2]int64{{100_000, 400_000}, {-50_000, 0},
		{300_000, 300_001}, {math.MinInt64, math.MaxInt64}, {0, 1}} {
		times, got, _ := readWaveforms(t, e, w[0], w[1], 4)
		var wantRows []float32
		var wantTimes []int64
		for _, i := range eventsInWindow(want.Events, want.Durations, w[0],
			w[1]) {
			wantRows = append(wantRows, rows[i*p:(i+1)*p]...)
			wantTimes = append(wantTimes, want.Events[i])
		}
		if !slices.Equal(times, wantTimes) || !sameFloats(got, wantRows) {
			t.Errorf("window %v: %d events, want %d", w, len(times),
				len(wantTimes))
		}
	}
}

func TestEventReadWithoutWaveformsLeavesThemOut(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	for _, opts := range []*EventReadOptions{nil, {}, {Waveforms: false}} {
		for b, err := range e.Read(context.Background(), math.MinInt64,
			math.MaxInt64, opts) {
			if err != nil || b.Waveforms != nil {
				t.Fatalf("batch = %v, error = %v, want no waveforms",
					b.Waveforms, err)
			}
		}
	}
}

func TestEventReadOfWaveformsOnAChannelWithoutThem(t *testing.T) {
	e := eventChannelOf(t, testutil.Testdata(t)+"/sample.zarr")
	if e.HasWaveforms || !e.HasWaveformMean || e.Waveform == nil {
		t.Fatalf("HasWaveforms = %v, HasWaveformMean = %v, Waveform = %v",
			e.HasWaveforms, e.HasWaveformMean, e.Waveform)
	}
	n := 0
	for b, err := range e.Read(context.Background(), 0, 1_000_000,
		&EventReadOptions{Waveforms: true}) {
		if err != nil || b.Waveforms != nil {
			t.Fatalf("waveforms = %v, error = %v", b.Waveforms, err)
		}
		n += len(b.TimesUs)
	}
	if n == 0 {
		t.Error("the window holds no events")
	}
	mean, err := e.WaveformMean(context.Background())
	if err != nil || len(mean) != 3*e.Waveform.Samples {
		t.Errorf("WaveformMean() = %d values, %v, want 3 rows of %d",
			len(mean), err, e.Waveform.Samples)
	}
}

func TestWaveformMeanOfAChannelWithoutIt(t *testing.T) {
	e := openEvents(t, eventBundle(t, eventData{times: []int64{1, 2}}), nil)
	mean, err := e.WaveformMean(context.Background())
	if mean != nil || err != nil || e.Waveform != nil || e.HasWaveforms ||
		e.HasWaveformMean {
		t.Errorf("WaveformMean() = %v, %v with Waveform %v, want nil", mean,
			err, e.Waveform)
	}
}

func TestEventReadBoundsWaveformsPerBatch(t *testing.T) {
	const samples = 500_000
	data := eventData{
		times:     []int64{1, 2, 3, 4, 5},
		snippets:  samples,
		waveforms: make([]float32, 5*samples),
		chunk:     2,
	}
	for i := range data.waveforms {
		data.waveforms[i] = float32(i / samples)
	}
	e := openEvents(t, eventBundle(t, data), nil)
	var sizes []int
	var got []float32
	for b, err := range e.Read(context.Background(), 0, 10,
		&EventReadOptions{Waveforms: true}) {
		if err != nil {
			t.Fatal(err)
		}
		if len(b.Waveforms) > DefaultMaxSamples {
			t.Errorf("a batch holds %d waveform values, above %d",
				len(b.Waveforms), DefaultMaxSamples)
		}
		sizes = append(sizes, len(b.TimesUs))
		got = append(got, b.Waveforms...)
	}
	if !slices.Equal(sizes, []int{2, 2, 1}) || !sameFloats(got,
		data.waveforms) {
		t.Errorf("batches of %v events, want [2 2 1] with every waveform",
			sizes)
	}
}

func TestEventReadDoesNotFetchWaveformsUnlessAsked(t *testing.T) {
	data := eventData{times: []int64{1, 2, 3}, snippets: 4,
		waveforms: make([]float32, 12)}
	counting := testutil.NewCountingStore(eventBundle(t, data))
	e := openEvents(t, counting, nil)
	counting.Reset()
	readEvents(t, e, 0, 10, nil)
	for _, r := range counting.Requests() {
		if r.Key == "9/waveforms/c/0/0" {
			t.Errorf("a read without waveforms sent %v", r)
		}
	}
	counting.Reset()
	readWaveforms(t, e, 0, 10, 0)
	if got := counting.ByKey("9/waveforms/c/0/0"); len(got) == 0 {
		t.Errorf("a read with waveforms sent no request for them: %v",
			counting.Requests())
	}
}

func TestWaveformInfoTimeUs(t *testing.T) {
	w := WaveformInfo{Samples: 8, PeriodUs: 33.333333333333336,
		EventSample: 2}
	for k, want := range []float64{-66.66666666666667, -33.333333333333336,
		0, 33.333333333333336, 66.66666666666667} {
		if got := w.TimeUs(k); got != want {
			t.Errorf("TimeUs(%d) = %v, want %v", k, got, want)
		}
	}
}

func TestOpenRejectsBrokenWaveforms(t *testing.T) {
	timing := func(t *testing.T, d map[string]any, name string) map[string]any {
		attrs := testutil.Node(t, d, "9/"+name)["attributes"]
		return attrs.(map[string]any)["tsz"].(map[string]any)
	}
	tests := []struct {
		name string
		edit func(t *testing.T, d map[string]any)
	}{
		{"waveforms of rank 1", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "9/waveforms")["shape"] = []any{24}
		}},
		{"waveforms of the wrong length", func(t *testing.T,
			d map[string]any) {
			testutil.Node(t, d, "9/waveforms")["shape"] = []any{23, 8}
		}},
		{"waveforms of integers", func(t *testing.T, d map[string]any) {
			node := testutil.Node(t, d, "9/waveforms")
			node["data_type"] = "int64"
			node["fill_value"] = 0
		}},
		{"waveforms without period_us", func(t *testing.T, d map[string]any) {
			delete(timing(t, d, "waveforms"), "period_us")
		}},
		{"waveforms with period_us 0", func(t *testing.T, d map[string]any) {
			timing(t, d, "waveforms")["period_us"] = 0
		}},
		{"waveforms without tsz", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "9/waveforms")["attributes"] =
				map[string]any{}
		}},
		{"event_sample at the sample count", func(t *testing.T,
			d map[string]any) {
			timing(t, d, "waveforms")["event_sample"] = 8
			timing(t, d, "waveform_mean")["event_sample"] = 8
		}},
		{"negative event_sample", func(t *testing.T, d map[string]any) {
			timing(t, d, "waveforms")["event_sample"] = -1
		}},
		{"fractional event_sample", func(t *testing.T, d map[string]any) {
			timing(t, d, "waveforms")["event_sample"] = 1.5
		}},
		{"waveform_mean with another period", func(t *testing.T,
			d map[string]any) {
			timing(t, d, "waveform_mean")["period_us"] = 40
		}},
		{"waveform_mean with another event_sample", func(t *testing.T,
			d map[string]any) {
			timing(t, d, "waveform_mean")["event_sample"] = 3
		}},
		{"waveform_mean with another sample count", func(t *testing.T,
			d map[string]any) {
			testutil.Node(t, d, "9/waveform_mean")["shape"] = []any{3, 9}
		}},
		{"waveform_mean with a row too many", func(t *testing.T,
			d map[string]any) {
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

func TestOpenAcceptsWaveformMeanWithoutWaveforms(t *testing.T) {
	data := eventData{
		times:      []int64{1, 2, 3},
		labels:     []uint16{0, 1, 0},
		labelNames: []string{"a", "b"},
		snippets:   4,
		mean:       []float32{1, 2, 3, 4, 5, 6, 7, 8},
		meanRows:   2,
	}
	e := openEvents(t, eventBundle(t, data), nil)
	mean, err := e.WaveformMean(context.Background())
	if err != nil || !sameFloats(mean, data.mean) {
		t.Errorf("WaveformMean() = %v, %v, want %v", mean, err, data.mean)
	}
	if e.HasWaveforms || !e.HasWaveformMean || *e.Waveform !=
		(WaveformInfo{Samples: 4, PeriodUs: 25, EventSample: 1}) {
		t.Errorf("HasWaveforms = %v, Waveform = %+v", e.HasWaveforms,
			e.Waveform)
	}
}

func TestWaveformMeanRejectsAnOversizedArray(t *testing.T) {
	const samples = 8
	tests := []struct {
		name string
		rows int64
	}{
		{"one row over the limit", maxReadElements/samples + 1},
		{"rows that exhaust memory", 1 << 50},
		{"rows whose element count wraps", 1 << 61},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := eventBundle(t, eventData{
				times:    []int64{1, 2},
				snippets: samples,
				mean:     []float32{1, 2, 3, 4, 5, 6, 7, 8},
				meanRows: 1,
			})
			s.EditJSON(t, "zarr.json", func(doc map[string]any) {
				node := testutil.Metadata(t, doc)["9/waveform_mean"]
				node.(map[string]any)["shape"] = []any{tt.rows, samples}
			})
			e := openEvents(t, s, nil)
			mean, err := e.WaveformMean(context.Background())
			if err == nil || mean != nil ||
				!strings.Contains(err.Error(), "more than") {
				t.Errorf("WaveformMean() = %d values, %v, want an error "+
					"about too many elements", len(mean), err)
			}
		})
	}
}

func TestWaveformMeanOfALabelWithoutEvents(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	if slices.Contains(got.labels, 2) {
		t.Fatal("the fixture has an event with label 2")
	}
	mean, err := e.WaveformMean(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p := e.Waveform.Samples
	for k, v := range mean[2*p:] {
		if !math.IsNaN(float64(v)) {
			t.Errorf("label 2 sample %d = %v, want NaN", k, v)
		}
	}
	if math.IsNaN(float64(mean[0])) {
		t.Error("label 0 has events and sample 0 is NaN")
	}
}
