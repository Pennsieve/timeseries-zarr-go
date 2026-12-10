package tszarr

import (
	"context"
	"fmt"
	"iter"
	"math"
	"math/big"
	"slices"
	"strconv"
	"sync"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

const (
	// DefaultMaxBins is the longest run of bins that
	// ContinuousChannel.ReadLevel yields when LevelReadOptions.MaxBins is
	// 0 or less.
	DefaultMaxBins = 1 << 20

	// minDecimation is the fewest raw samples in a bin, and the least
	// ratio between the bin widths of two consecutive levels.
	minDecimation = 2

	// samplesPerBinLimit is the exclusive bound on the samples in a bin.
	samplesPerBinLimit = 1 << 32

	// levelPeriodTolerance is the relative error that tsz.period_us may
	// have against the width of a whole number of samples.
	levelPeriodTolerance = 1e-12
)

// The names of the members of a level, in the order Level.Members lists
// them.
const (
	memberMinMax = "minmax"
	memberMean   = "mean"
	memberVar    = "var"
	memberCount  = "count"
)

// Level is one level of a continuous channel: the minimum, maximum, and
// optionally the mean, variance, and count of the finite samples in each
// bin of consecutive raw samples.
type Level struct {
	// Number is the level number, counted from 1.
	Number int

	// SamplesPerBin is the number of raw samples in each bin. The last
	// bin can hold fewer.
	SamplesPerBin int64

	// PeriodUs is the bin width in microseconds that the level group
	// states.
	PeriodUs float64

	// Bins is the number of bins.
	Bins int64

	// Members names the arrays that the level holds, in the order
	// "minmax", "mean", "var", "count". Every level holds "minmax".
	Members []string

	period                        *big.Rat
	minmax, mean, variance, count *zarr.Array
}

// Bins holds the statistics of consecutive bins of one level. Bin First+k
// is entry k of every slice. A bin without a finite sample has a count of 0
// and NaN statistics.
type Bins struct {
	// Level is the level number.
	Level int

	// First is the index of the first bin.
	First int64

	// SamplesPerBin is the number of raw samples in each bin.
	SamplesPerBin int64

	// RateHz is the sample rate of the channel.
	RateHz float64

	// OffsetUs is the time of raw sample 0 of the channel.
	OffsetUs int64

	// Min and Max hold the extremes of each bin. The caller owns them.
	Min, Max []float32

	// Mean and Var hold the mean and the variance of each bin. They are
	// nil when the level does not hold the member or the read left it
	// out. The caller owns them.
	Mean, Var []float32

	// Count holds the number of finite samples in each bin. It is nil
	// when the level does not hold the member or the read left it out.
	// The caller owns it.
	Count []uint32
}

// TimeUs returns the start time of bin First+k in microseconds, one
// binary64 rounding per operation. It does not check k.
func (b *Bins) TimeUs(k int) float64 {
	return gridTimeUs(b.First+int64(k), b.OffsetUs, b.RateHz,
		b.SamplesPerBin)
}

// LevelReadOptions configures ContinuousChannel.ReadLevel. A nil pointer
// selects every default.
type LevelReadOptions struct {
	// Members names the members to read besides "minmax", which every
	// read returns. A nil slice reads every member the level holds.
	Members []string

	// MaxBins is the most bins in one Bins. A value of 0 or less selects
	// DefaultMaxBins. A value above 33554432 (32 Mi) is the same as
	// 33554432.
	MaxBins int
}

// parseLevels returns the levels of a channel in level order.
func parseLevels(index int, nodes *channelNodes, rateHz float64,
	numSamples int64, env *env) ([]Level, error) {
	where := "channel " + strconv.Itoa(index)
	numbers, err := levelNumbers(where, "level", memberMinMax, nodes)
	if err != nil {
		return nil, err
	}
	levels := make([]Level, 0, len(numbers))
	for _, number := range numbers {
		var previous *Level
		if number > 1 {
			previous = &levels[number-2]
		}
		level, err := parseLevel(index, number, nodes, rateHz, numSamples,
			previous, env)
		if err != nil {
			return nil, err
		}
		levels = append(levels, level)
	}
	return levels, nil
}

// samplesPerBin returns the whole number of samples that a bin of
// periodUs microseconds spans at rateHz, or 0 when no whole number is near.
func samplesPerBin(periodUs, rateHz float64) int64 {
	width := float64(float64(periodUs*rateHz) / microsecondsPerSecond)
	if math.IsNaN(width) || width < 0 || width >= 2*samplesPerBinLimit {
		return 0
	}
	floor := math.Floor(width)
	if width-floor >= 0.5 {
		floor++
	}
	return int64(floor)
}

// parseLevel returns level number of a channel, given the level below it
// or nil.
func parseLevel(index, number int, nodes *channelNodes, rateHz float64,
	numSamples int64, previous *Level, env *env) (Level, error) {
	where := "channel " + strconv.Itoa(index) + " level " +
		strconv.Itoa(number)
	prefix := strconv.Itoa(number)
	fields, err := parseTSZ(nodes.groups[prefix], where)
	if err != nil {
		return Level{}, err
	}
	periodUs, err := fields.positiveNumber(where, "period_us")
	if err != nil {
		return Level{}, err
	}
	width := samplesPerBin(periodUs, rateHz)
	expected := float64(float64(width)*microsecondsPerSecond) / rateHz
	if width < minDecimation || width >= samplesPerBinLimit ||
		math.Abs(periodUs-expected) >
			levelPeriodTolerance*math.Abs(expected) {
		return Level{}, invalidf("%s: tsz.period_us must be a whole "+
			"number of samples, from %d to %d, at rate_hz %v, within %v "+
			"relative, got %v", where, minDecimation,
			int64(samplesPerBinLimit-1), rateHz, levelPeriodTolerance,
			periodUs)
	}
	if previous != nil && (width%previous.SamplesPerBin != 0 ||
		width < minDecimation*previous.SamplesPerBin) {
		return Level{}, invalidf("%s: tsz.period_us must be an integer "+
			"multiple of level %d's %v, at least %d times it, got %v",
			where, previous.Number, previous.PeriodUs, minDecimation,
			periodUs)
	}
	bins := (numSamples + width - 1) / width
	level := Level{
		Number:        number,
		SamplesPerBin: width,
		PeriodUs:      periodUs,
		Bins:          bins,
		period:        entryPeriod(rateHz, width),
	}
	members := []struct {
		name    string
		dest    **zarr.Array
		columns int64
		integer bool
	}{
		{memberMinMax, &level.minmax, 2, false},
		{memberMean, &level.mean, 0, false},
		{memberVar, &level.variance, 0, false},
		{memberCount, &level.count, 0, true},
	}
	for _, m := range members {
		array, err := parseMember(where, nodes, prefix, m.name, bins,
			m.columns, m.integer, env)
		if err != nil {
			return Level{}, err
		}
		if array != nil {
			*m.dest = array
			level.Members = append(level.Members, m.name)
		}
	}
	if level.minmax == nil {
		return Level{}, invalidf("%s: minmax is missing; it must be a "+
			"float32 array of shape %v", where, []int64{bins, 2})
	}
	return level, nil
}

// parseMember returns member name of a level, or nil when the level lacks
// it. The member has bins rows, and columns columns when columns is above
// 0. It holds integers when integer is true, and float32 values otherwise.
func parseMember(where string, nodes *channelNodes, prefix, name string,
	bins, columns int64, integer bool, env *env) (*zarr.Array, error) {
	rel := prefix + "/" + name
	meta, err := nodes.array(rel)
	if err != nil || meta == nil {
		return nil, err
	}
	shape := []int64{bins}
	if columns > 0 {
		shape = append(shape, columns)
	}
	kind := "a float32 array"
	isKind := meta.DType == zarr.Float32
	if integer {
		kind = "an integer array"
		isKind = meta.DType != zarr.Float32
	}
	if !slices.Equal(meta.Shape, shape) || !isKind {
		return nil, invalidf("%s: %s must be %s of shape %v, got shape %v "+
			"and dtype %s", where, name, kind, shape, meta.Shape,
			meta.DType)
	}
	return env.reader.Array(nodes.nodePath(rel), meta), nil
}

// Levels returns the levels of the channel in level order. A channel
// without levels returns nil.
func (c *ContinuousChannel) Levels() []Level {
	if len(c.levels) == 0 {
		return nil
	}
	out := slices.Clone(c.levels)
	for i := range out {
		out[i].Members = slices.Clone(out[i].Members)
	}
	return out
}

// LevelFor returns the coarsest level whose bins hold at least bins
// entries in the window [startUs, endUs). It returns 0, the raw samples,
// when no level holds that many. A value of bins below 1 counts as 1.
func (c *ContinuousChannel) LevelFor(startUs, endUs, bins int64) int {
	bins = max(bins, 1)
	for i := len(c.levels) - 1; i >= 0; i-- {
		l := &c.levels[i]
		first, stop := indexRange(startUs, endUs, c.OffsetUs, l.period,
			l.Bins)
		if stop-first >= bins {
			return l.Number
		}
	}
	return 0
}

// selectedMembers marks the members of a level beyond minmax that a read
// returns.
type selectedMembers struct {
	mean, variance, count bool
}

// selectMembers resolves the Members option for a level.
func (c *ContinuousChannel) selectMembers(l *Level,
	names []string) (selectedMembers, error) {
	if names == nil {
		return selectedMembers{l.mean != nil, l.variance != nil,
			l.count != nil}, nil
	}
	var sel selectedMembers
	for _, name := range names {
		if !slices.Contains(l.Members, name) {
			return sel, fmt.Errorf("tszarr: channel %d level %d holds the "+
				"members %v; Members must name only these, got %q",
				c.Index, l.Number, l.Members, name)
		}
		switch name {
		case memberMean:
			sel.mean = true
		case memberVar:
			sel.variance = true
		case memberCount:
			sel.count = true
		}
	}
	return sel, nil
}

// level returns level number of the channel, or an error when the channel
// has no such level.
func (c *ContinuousChannel) level(number int) (*Level, error) {
	if number < 1 || number > len(c.levels) {
		return nil, fmt.Errorf("tszarr: channel %d has %d levels; level "+
			"must be from 1 to %d, got %d", c.Index, len(c.levels),
			len(c.levels), number)
	}
	return &c.levels[number-1], nil
}

// ReadLevel yields the bins of a level that overlap the window
// [startUs, endUs) in time order, MaxBins bins at a time. The window
// covers every bin that overlaps it, so the first and the last bin can
// reach outside the window. Level numbers start at 1; ReadLevel does not
// read the raw samples.
//
// ReadLevel yields one error and no bins when the channel lacks the level
// or the level lacks a requested member. Prefetching and early exit work as
// in ContinuousChannel.Read.
func (c *ContinuousChannel) ReadLevel(ctx context.Context, level int,
	startUs, endUs int64, opts *LevelReadOptions) iter.Seq2[Bins, error] {
	return func(yield func(Bins, error) bool) {
		var o LevelReadOptions
		if opts != nil {
			o = *opts
		}
		l, err := c.level(level)
		var sel selectedMembers
		if err == nil {
			sel, err = c.selectMembers(l, o.Members)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			yield(Bins{}, err)
			return
		}
		limit := int64(o.MaxBins)
		if limit <= 0 {
			limit = DefaultMaxBins
		}
		limit = min(limit, maxReadElements/2)
		pos, stop := indexRange(startUs, endUs, c.OffsetUs, l.period,
			l.Bins)
		next := func() (job[Bins], bool) {
			if pos >= stop {
				return nil, false
			}
			first := pos
			pos = min(stop, pos+limit)
			last := pos
			return func(ctx context.Context) (Bins, error) {
				return c.readBins(ctx, l, sel, first, last)
			}, true
		}
		readOrdered(ctx, c.env.readAhead, next, yield)
	}
}

// minPooledBins is the fewest bins for which readBins takes its buffer from
// pairBuffers. A smaller buffer costs less to allocate than to pool.
const minPooledBins = 1 << 14

// pairBuffers holds the buffers that readBins reads minmax pairs into
// before it splits them into the Min and Max columns.
var pairBuffers sync.Pool

// getPairs returns a buffer with room for n values.
func getPairs(n int64) *[]float32 {
	if b, ok := pairBuffers.Get().(*[]float32); ok && int64(cap(*b)) >= n {
		return b
	}
	b := make([]float32, n)
	return &b
}

// readBins reads bins [first, stop) of a level.
func (c *ContinuousChannel) readBins(ctx context.Context, l *Level,
	sel selectedMembers, first, stop int64) (Bins, error) {
	n := stop - first
	var pairs []float32
	if n >= minPooledBins {
		buffer := getPairs(2 * n)
		defer pairBuffers.Put(buffer)
		pairs = (*buffer)[:2*n]
	} else {
		pairs = make([]float32, 2*n)
	}
	if err := zarr.ReadRows(ctx, l.minmax, first, stop, pairs); err != nil {
		return Bins{}, nodeError(l.minmax.Path(), err)
	}
	bins := Bins{
		Level:         l.Number,
		First:         first,
		SamplesPerBin: l.SamplesPerBin,
		RateHz:        c.RateHz,
		OffsetUs:      c.OffsetUs,
		Min:           make([]float32, n),
		Max:           make([]float32, n),
	}
	for i := range n {
		bins.Min[i], bins.Max[i] = pairs[2*i], pairs[2*i+1]
	}
	var err error
	if sel.mean {
		bins.Mean, err = readFloats(ctx, l.mean, first, stop)
		if err != nil {
			return Bins{}, err
		}
	}
	if sel.variance {
		bins.Var, err = readFloats(ctx, l.variance, first, stop)
		if err != nil {
			return Bins{}, err
		}
	}
	if sel.count {
		bins.Count, err = readCounts(ctx, l.count, first, stop)
		if err != nil {
			return Bins{}, err
		}
	}
	return bins, nil
}

// readFloats reads rows [start, stop) of a float32 array in row-major
// order.
func readFloats(ctx context.Context, a *zarr.Array, start,
	stop int64) ([]float32, error) {
	n, err := arrayElements(a, start, stop)
	if err != nil {
		return nil, err
	}
	out := make([]float32, n)
	if err := zarr.ReadRows(ctx, a, start, stop, out); err != nil {
		return nil, nodeError(a.Path(), err)
	}
	return out, nil
}
