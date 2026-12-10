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
	t.Run("store failure on the counts of a raw read", func(t *testing.T) {
		s := &selective{Store: fixtureStore(t, "continuous_dropout"),
			fail: map[string]error{"0/1/count/c/0": store.ErrForbidden}}
		c := openSynthetic(t, s, nil)
		if _, err := c.Spans(context.Background(), windowStart, windowEnd,
			0, 0); !errors.Is(err, store.ErrForbidden) {
			t.Errorf("error = %v, want store.ErrForbidden", err)
		}
	})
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
