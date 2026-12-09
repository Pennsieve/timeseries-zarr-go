package tszarr

import (
	"strconv"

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

	reader    *zarr.Reader
	nodes     *channelNodes
	raw       *zarr.Array
	runsArray *zarr.Array
}

// parseContinuous returns the continuous channel that a channel group
// describes.
func parseContinuous(index int, fields tszFields, nodes *channelNodes,
	reader *zarr.Reader) (*ContinuousChannel, error) {
	where := "channel " + strconv.Itoa(index)
	info, err := parseInfo(index, KindContinuous, fields)
	if err != nil {
		return nil, err
	}
	c := &ContinuousChannel{ChannelInfo: info, reader: reader, nodes: nodes}
	if c.Unit, err = fields.requiredString(where, "unit"); err != nil {
		return nil, err
	}
	if c.RateHz, err = fields.positiveNumber(where, "rate_hz"); err != nil {
		return nil, err
	}
	if c.OffsetUs, err = fields.timeValue(where, "offset_us", 0); err != nil {
		return nil, err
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
	c.raw = reader.Array(nodes.nodePath("raw"), raw)
	c.NumSamples = raw.Shape[0]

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
		c.runsArray = reader.Array(nodes.nodePath("runs"), runs)
	}
	return c, nil
}
