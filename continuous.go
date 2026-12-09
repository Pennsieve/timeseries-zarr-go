package tszarr

import (
	"context"
	"math/big"
	"strconv"
	"sync/atomic"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// runsColumns is the width of the runs array: the first sample, the number
// of samples, and the time of the first sample of each run.
const runsColumns = 3

// ContinuousChannel is a regularly sampled signal.
//
// A ContinuousChannel is safe for concurrent use.
type ContinuousChannel struct {
	ChannelInfo

	// RateHz is the sample rate in hertz.
	RateHz float64

	// OffsetUs is the time of sample 0 in microseconds.
	OffsetUs int64

	// NumSamples is the number of raw samples.
	NumSamples int64

	env       *env
	nodes     *channelNodes
	raw       *zarr.Array
	runsArray *zarr.Array
	levels    []Level
	period    *big.Rat
	runs      atomic.Pointer[runsState]
}

// parseContinuous returns the continuous channel that a channel group
// describes.
func parseContinuous(index int, fields tszFields, nodes *channelNodes,
	env *env) (*ContinuousChannel, error) {
	where := "channel " + strconv.Itoa(index)
	info, err := parseInfo(index, KindContinuous, fields)
	if err != nil {
		return nil, err
	}
	c := &ContinuousChannel{ChannelInfo: info, env: env, nodes: nodes}
	if c.Unit, err = fields.requiredString(where, "unit"); err != nil {
		return nil, err
	}
	if c.RateHz, err = fields.positiveNumber(where, "rate_hz"); err != nil {
		return nil, err
	}
	if c.OffsetUs, err = fields.timeValue(where, "offset_us", 0); err != nil {
		return nil, err
	}

	c.period = entryPeriod(c.RateHz, 1)
	if c.period == nil {
		return nil, invalidf("%s: tsz.rate_hz must be a finite number "+
			"above 0, got %v", where, c.RateHz)
	}

	raw, err := nodes.array("raw")
	if err != nil {
		return nil, err
	}
	switch {
	case raw == nil:
		return nil, invalidf("%s: raw is missing; it must be a rank-1 "+
			"float32 array", where)
	case raw.Rank() != 1 || raw.DType != zarr.Float32:
		return nil, invalidf("%s: raw must be a rank-1 float32 array, got "+
			"shape %v and dtype %s", where, raw.Shape, raw.DType)
	}
	c.raw = env.reader.Array(nodes.nodePath("raw"), raw)
	c.NumSamples = raw.Shape[0]
	if c.levels, err = parseLevels(index, nodes, c.RateHz, c.NumSamples,
		env); err != nil {
		return nil, err
	}

	runs, err := nodes.array("runs")
	if err != nil {
		return nil, err
	}
	if runs != nil {
		if runs.Rank() != 2 || runs.Shape[1] != runsColumns ||
			runs.Shape[0] < 1 || runs.DType != zarr.Int64 {
			return nil, invalidf("%s: runs must be an int64 array of "+
				"shape (runs, 3) with at least 1 run, got shape %v and "+
				"dtype %s", where, runs.Shape, runs.DType)
		}
		c.runsArray = env.reader.Array(nodes.nodePath("runs"), runs)
	}
	return c, nil
}

// EndUs returns the end of the last sample in microseconds, rounded up to
// a whole microsecond. A window from OffsetUs to EndUs holds every sample.
// A channel without samples ends at OffsetUs. A channel with runs ends at
// the exact end of its last run. It reads the runs array on its first call.
func (c *ContinuousChannel) EndUs(ctx context.Context) (int64, error) {
	rows, err := c.runTable(ctx)
	if err != nil {
		return 0, err
	}
	exact := new(big.Rat).SetInt64(c.OffsetUs)
	count := c.NumSamples
	if len(rows) > 0 {
		last := rows[len(rows)-1]
		exact.SetInt64(last.TimeUs)
		count = last.NumSamples
	}
	span := new(big.Rat).SetInt64(count)
	exact.Add(exact, span.Mul(span, c.period))
	end := ceilRat(exact)
	if !end.IsInt64() {
		return 0, invalidf("channel %d: the end of the samples does not "+
			"fit in 64 bits", c.Index)
	}
	return end.Int64(), nil
}

// IndexRange returns the half-open range of raw sample indices that
// overlap the window [startUs, endUs). A sample that starts at endUs is
// outside the range. A window that ends at or before its start, or that
// lies outside the channel, gives an empty range. It reads the runs array
// on its first call.
func (c *ContinuousChannel) IndexRange(ctx context.Context, startUs,
	endUs int64) (first, stop int64, err error) {
	rows, err := c.runTable(ctx)
	if err != nil {
		return 0, 0, err
	}
	first, stop = c.rangeIn(rows, startUs, endUs)
	return first, stop, nil
}

// rangeIn returns the range of sample indices in a window, given the runs
// table of the channel.
func (c *ContinuousChannel) rangeIn(rows []Run, startUs, endUs int64) (first,
	stop int64) {
	if rows == nil {
		return indexRange(startUs, endUs, c.OffsetUs, c.period, c.NumSamples)
	}
	return runIndexRange(startUs, endUs, c.OffsetUs, rows, c.period,
		c.NumSamples)
}
