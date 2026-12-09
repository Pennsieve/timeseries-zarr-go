package tszarr

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
)

// parityChannel returns the continuous channel that a golden channel
// describes, and checks the attributes the golden records.
func parityChannel(t *testing.T, b *Bundle,
	want *testutil.ParityChannel) *ContinuousChannel {
	t.Helper()
	got, ok := b.Channel(want.Index)
	if !ok {
		t.Fatalf("channel %d is missing", want.Index)
	}
	c, ok := got.(*ContinuousChannel)
	if !ok {
		t.Fatalf("channel %d has type %T, want *ContinuousChannel",
			want.Index, got)
	}
	if c.ID != want.ID || c.RateHz != want.RateHz ||
		c.OffsetUs != want.OffsetUs || c.NumSamples != want.NumSamples {
		t.Fatalf("channel %d: id %q rate %v offset %d samples %d, want "+
			"%q %v %d %d", want.Index, c.ID, c.RateHz, c.OffsetUs,
			c.NumSamples, want.ID, want.RateHz, want.OffsetUs,
			want.NumSamples)
	}
	return c
}

// eachParityChannel runs fn for every continuous channel of every bundle
// of the golden, as a subtest named for the bundle and the channel.
func eachParityChannel(t *testing.T, fn func(t *testing.T,
	c *ContinuousChannel, want *testutil.ParityChannel)) {
	t.Helper()
	parity := testutil.LoadParity(t)
	for _, name := range parity.SortedNames() {
		pb := parity.Bundles[name]
		b := openDir(t, pb.Dir(t))
		for _, want := range pb.Channels {
			if want.Kind != "continuous" {
				continue
			}
			t.Run(fmt.Sprintf("%s/%s", name, want.ID), func(t *testing.T) {
				fn(t, parityChannel(t, b, want), want)
			})
		}
	}
}

// parityGrid returns the width in samples and the length of the grid that
// a case reads.
func parityGrid(want *testutil.ParityChannel,
	tc *testutil.ParityCase) (samplesPerBin, length int64) {
	if tc.Level == 0 {
		return 1, want.NumSamples
	}
	level := want.Levels[tc.Level-1]
	return level.SamplesPerBin, level.Bins
}

func TestParityGridRanges(t *testing.T) {
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Cases {
			if tc.Level == 0 && want.Runs != nil {
				continue
			}
			samplesPerBin, length := parityGrid(want, tc)
			period := entryPeriod(c.RateHz, samplesPerBin)
			first, stop := indexRange(tc.StartUs, tc.EndUs, c.OffsetUs,
				period, length)
			if first != tc.First || stop-first != tc.Len {
				t.Errorf("%s: window [%d, %d) gave [%d, %d), want first "+
					"%d and %d entries", tc.ID, tc.StartUs, tc.EndUs,
					first, stop, tc.First, tc.Len)
			}
			spec := gridTimeUs(tc.First, c.OffsetUs, c.RateHz, samplesPerBin)
			if math.Float64bits(spec) != math.Float64bits(tc.SpecStartUs) {
				t.Errorf("%s: grid time of entry %d is %v, want %v", tc.ID,
					tc.First, spec, tc.SpecStartUs)
			}
			if tc.TimeUs0 != nil && math.Float64bits(spec) !=
				math.Float64bits(*tc.TimeUs0) {
				t.Errorf("%s: time of the first entry is %v, want %v",
					tc.ID, spec, *tc.TimeUs0)
			}
		}
	})
}

func TestParityRuns(t *testing.T) {
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		ctx := context.Background()
		got, err := c.Runs(ctx)
		if err != nil {
			t.Fatalf("Runs() error = %v", err)
		}
		if len(got) != len(want.Runs) || (got == nil) != (want.Runs == nil) {
			t.Fatalf("Runs() = %v, want %v", got, want.Runs)
		}
		for i, run := range got {
			w := want.Runs[i]
			if run.FirstSample != w[0] || run.NumSamples != w[1] ||
				run.TimeUs != w[2] {
				t.Errorf("Runs()[%d] = %+v, want %v", i, run, w)
			}
		}
		end, err := c.EndUs(ctx)
		if err != nil || end != want.EndUs {
			t.Errorf("EndUs() = %d, %v, want %d", end, err, want.EndUs)
		}
	})
}

func TestParityRawIndexRanges(t *testing.T) {
	eachParityChannel(t, func(t *testing.T, c *ContinuousChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Cases {
			if tc.Level != 0 {
				continue
			}
			first, stop, err := c.IndexRange(context.Background(),
				tc.StartUs, tc.EndUs)
			if err != nil {
				t.Fatalf("%s: IndexRange() error = %v", tc.ID, err)
			}
			if first != tc.First || stop-first != tc.Len {
				t.Errorf("%s: window [%d, %d) gave [%d, %d), want first "+
					"%d and %d samples", tc.ID, tc.StartUs, tc.EndUs, first,
					stop, tc.First, tc.Len)
			}
		}
	})
}
