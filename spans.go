package tszarr

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"sort"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// CoarsestLevel selects the coarsest level of a channel in
// ContinuousChannel.Spans. A channel without levels uses its raw samples.
const CoarsestLevel = -1

// Span is a half-open range of time [StartUs, EndUs) in microseconds.
type Span struct {
	StartUs, EndUs int64
}

// spanSource describes the entries that Spans reads.
type spanSource struct {
	level  *Level
	rows   []Run
	period *big.Rat
}

// Spans returns the time spans of the window [startUs, endUs) that hold
// data, in time order. A raw sample holds data when it is finite. A bin
// holds data when its count is above 0, or when a minmax value is finite
// on a level without a count.
//
// Level 0 reads the raw samples, level 1 and above read that level, and
// CoarsestLevel reads the coarsest level. Each span runs from the floor of
// the start of its first entry to the ceiling of the end of its last
// entry, in whole microseconds. It stays inside the window and inside the
// channel, which spans OffsetUs to EndUs. A span that starts at most gapUs
// after the previous span ends joins it. A gapUs below 0 is an error.
//
// A raw read of a channel with runs dates each sample by its run. Spans
// returns nil when no entry holds data.
func (c *ContinuousChannel) Spans(ctx context.Context, startUs, endUs int64,
	level int, gapUs int64) ([]Span, error) {
	if gapUs < 0 {
		return nil, fmt.Errorf("tszarr: gapUs must be at least 0, got %d",
			gapUs)
	}
	if level == CoarsestLevel {
		level = len(c.levels)
	}
	src := spanSource{period: c.period}
	length := c.NumSamples
	if level != 0 {
		l, err := c.level(level)
		if err != nil {
			return nil, err
		}
		src.level, src.period, length = l, l.period, l.Bins
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := c.runTable(ctx)
	if err != nil {
		return nil, err
	}
	end, err := c.EndUs(ctx)
	if err != nil {
		return nil, err
	}
	low, high := max(startUs, c.OffsetUs), min(endUs, end)
	if low >= high {
		return nil, nil
	}
	var first, stop int64
	if src.level == nil {
		src.rows = rows
		first, stop = c.rangeIn(rows, startUs, endUs)
	} else {
		first, stop = indexRange(startUs, endUs, c.OffsetUs, src.period,
			length)
	}
	b := spanBuilder{src: src, offsetUs: c.OffsetUs, low: low, high: high,
		gapUs: gapUs}
	pos := first
	next := func() (job[populated], bool) {
		if pos >= stop {
			return nil, false
		}
		from := pos
		pos = min(stop, pos+DefaultMaxSamples)
		to := pos
		return func(ctx context.Context) (populated, error) {
			return c.readPopulated(ctx, src.level, from, to)
		}, true
	}
	var failure error
	readOrdered(ctx, c.env.readAhead, next, func(p populated,
		err error) bool {
		if err != nil {
			failure = err
			return false
		}
		b.add(p)
		return true
	})
	if failure != nil {
		return nil, failure
	}
	b.finish(stop)
	return b.spans, nil
}

// populated marks which entries from first on hold data.
type populated struct {
	first int64
	holds []bool
}

// readPopulated marks the entries [first, stop) of a level, or of the raw
// samples when l is nil.
func (c *ContinuousChannel) readPopulated(ctx context.Context, l *Level,
	first, stop int64) (populated, error) {
	out := populated{first: first, holds: make([]bool, stop-first)}
	switch {
	case l == nil:
		values, err := readFloats(ctx, c.raw, first, stop)
		if err != nil {
			return populated{}, err
		}
		for i, v := range values {
			out.holds[i] = isFinite(v)
		}
	case l.count != nil:
		counts, err := readCounts(ctx, l.count, first, stop)
		if err != nil {
			return populated{}, err
		}
		for i, n := range counts {
			out.holds[i] = n > 0
		}
	default:
		pairs := make([]float32, 2*(stop-first))
		if err := zarr.ReadRows(ctx, l.minmax, first, stop,
			pairs); err != nil {
			return populated{}, nodeError(l.minmax.Path(), err)
		}
		for i := range out.holds {
			out.holds[i] = isFinite(pairs[2*i]) || isFinite(pairs[2*i+1])
		}
	}
	return out, nil
}

// isFinite reports whether v is neither NaN nor infinite.
func isFinite(v float32) bool {
	return !math.IsNaN(float64(v)) && !math.IsInf(float64(v), 0)
}

// spanBuilder turns the populated entries of consecutive batches into
// spans.
type spanBuilder struct {
	src      spanSource
	offsetUs int64
	low      int64
	high     int64
	gapUs    int64

	inRun    bool
	runStart int64
	spans    []Span
}

// add consumes the next batch of entries.
func (b *spanBuilder) add(p populated) {
	for i, holds := range p.holds {
		index := p.first + int64(i)
		switch {
		case holds && !b.inRun:
			b.inRun, b.runStart = true, index
		case !holds && b.inRun:
			b.inRun = false
			b.emit(b.runStart, index)
		}
	}
}

// finish ends the run that reaches the last entry, which is stop-1.
func (b *spanBuilder) finish(stop int64) {
	if b.inRun {
		b.inRun = false
		b.emit(b.runStart, stop)
	}
}

// emit adds the span of the populated entries [first, stop). It joins the
// previous span when the gap is small enough.
func (b *spanBuilder) emit(first, stop int64) {
	start := clampBig(floorRat(b.entryTime(first, false)), b.low, b.high)
	end := clampBig(ceilRat(b.entryTime(stop-1, true)), b.low, b.high)
	if start >= end {
		return
	}
	if n := len(b.spans); n > 0 && start-b.spans[n-1].EndUs <= b.gapUs {
		b.spans[n-1].EndUs = max(b.spans[n-1].EndUs, end)
		return
	}
	b.spans = append(b.spans, Span{start, end})
}

// entryTime returns the exact start time of an entry in microseconds, or
// its end time when end is true. An entry inside a run starts at the time
// the run gives. Every other entry starts at its grid time.
func (b *spanBuilder) entryTime(index int64, end bool) *big.Rat {
	base, from := b.offsetUs, int64(0)
	if rows := b.src.rows; rows != nil {
		row := sort.Search(len(rows), func(i int) bool {
			return rows[i].FirstSample > index
		}) - 1
		if row >= 0 && index < rows[row].endSample() {
			base, from = rows[row].TimeUs, rows[row].FirstSample
		}
	}
	t := new(big.Rat).SetInt64(index - from)
	if end {
		t.Add(t, big.NewRat(1, 1))
	}
	t.Mul(t, b.src.period)
	return t.Add(t, new(big.Rat).SetInt64(base))
}

// floorRat returns the largest integer that is at most r.
func floorRat(r *big.Rat) *big.Int {
	return new(big.Int).Div(r.Num(), r.Denom())
}

// clampBig returns v limited to [low, high].
func clampBig(v *big.Int, low, high int64) int64 {
	switch {
	case !v.IsInt64():
		if v.Sign() < 0 {
			return low
		}
		return high
	case v.Int64() < low:
		return low
	case v.Int64() > high:
		return high
	}
	return v.Int64()
}
