package tszarr

import (
	"context"
	"fmt"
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
// Level 0 reads the raw samples. When level 1 has a count member, a raw
// read reads only the samples of the bins whose count is neither 0 nor the
// number of samples in the bin. A window that spans at least 1 MiB of
// level 1 counts first reads the counts of a coarser level, which rule out
// most of those bins. A level from 1 reads that level, and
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
	pieces := []rawPiece{{from: first, to: stop}}
	if src.level == nil {
		if pieces, err = c.guidePieces(ctx, first, stop); err != nil {
			return nil, err
		}
	}
	batches := splitPieces(pieces)
	next := func() (job[populated], bool) {
		if len(batches) == 0 {
			return nil, false
		}
		p := batches[0]
		batches = batches[1:]
		if p.full {
			return func(context.Context) (populated, error) {
				return populated{[]holdRun{{p.from, p.to}}}, nil
			}, true
		}
		return func(ctx context.Context) (populated, error) {
			return c.readPopulated(ctx, src.level, p.from, p.to)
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
	b.finish()
	return b.spans, nil
}

// holdRun is the half-open range [from, to) of consecutive entries that
// hold data.
type holdRun struct {
	from, to int64
}

// populated lists the runs of entries that hold data, in ascending order.
type populated struct {
	runs []holdRun
}

// runScanner collects the runs of entries that hold data from a scan in
// ascending order of index.
type runScanner struct {
	runs []holdRun
	open bool
	from int64
}

// step records whether the entry at index holds data.
func (s *runScanner) step(index int64, holds bool) {
	if holds == s.open {
		return
	}
	if holds {
		s.from, s.open = index, true
		return
	}
	s.runs = append(s.runs, holdRun{s.from, index})
	s.open = false
}

// finish ends the scan before the entry at index.
func (s *runScanner) finish(index int64) populated {
	s.step(index, false)
	return populated{s.runs}
}

// mark records that every entry in [from, to) holds data. The scan must
// not be inside a run that step opened.
func (s *runScanner) mark(from, to int64) {
	if from >= to {
		return
	}
	if n := len(s.runs); n > 0 && s.runs[n-1].to == from {
		s.runs[n-1].to = to
		return
	}
	s.runs = append(s.runs, holdRun{from, to})
}

// readPopulated marks the entries [first, stop) of a level, or of the raw
// samples when l is nil.
func (c *ContinuousChannel) readPopulated(ctx context.Context, l *Level,
	first, stop int64) (populated, error) {
	var scan runScanner
	switch {
	case l == nil:
		return c.readPopulatedRaw(ctx, first, stop)
	case l.count != nil:
		counts, err := readCounts(ctx, l.count, first, stop)
		if err != nil {
			return populated{}, err
		}
		for i := 0; i < len(counts); {
			for i < len(counts) && counts[i] == 0 {
				i++
			}
			j := i
			for j < len(counts) && counts[j] > 0 {
				j++
			}
			scan.mark(first+int64(i), first+int64(j))
			i = j
		}
	default:
		pairs := make([]float32, 2*(stop-first))
		if err := zarr.ReadRows(ctx, l.minmax, first, stop,
			pairs); err != nil {
			return populated{}, nodeError(l.minmax.Path(), err)
		}
		for i := range stop - first {
			scan.step(first+i, isFinite(pairs[2*i]) ||
				isFinite(pairs[2*i+1]))
		}
	}
	return scan.finish(stop), nil
}

// readPopulatedRaw marks the raw samples [first, stop). When the finest
// level has counts, it reads only the samples of the bins whose count is
// neither 0 nor the number of samples in the bin, because the count is the
// number of finite samples in the bin.
func (c *ContinuousChannel) readPopulatedRaw(ctx context.Context, first,
	stop int64) (populated, error) {
	var scan runScanner
	if len(c.levels) == 0 || c.levels[0].count == nil {
		if err := c.scanRaw(ctx, &scan, first, stop); err != nil {
			return populated{}, err
		}
		return scan.finish(stop), nil
	}
	l := &c.levels[0]
	width := l.SamplesPerBin
	firstBin, endBin := first/width, (stop+width-1)/width
	counts, err := readCounts(ctx, l.count, firstBin, endBin)
	if err != nil {
		return populated{}, err
	}
	// Bins that mix finite and other samples are read in groups. Two
	// bins less than a chunk apart share the chunks of one read.
	gap := c.raw.Metadata().ChunkRows()
	var mixedFrom, mixedTo int64
	flush := func() error {
		if mixedFrom >= mixedTo {
			return nil
		}
		err := c.scanRaw(ctx, &scan, mixedFrom, mixedTo)
		mixedFrom, mixedTo = 0, 0
		return err
	}
	classes := newBinClasses(l, c.NumSamples)
	lastBin := classes.lastBin - firstBin
	for i := 0; i < len(counts); {
		k := classes.kind(firstBin+int64(i), counts[i])
		j := i + 1
		// The runs are long, so each kind has a loop of its own.
		switch k {
		case binEmpty:
			for j < len(counts) && counts[j] == 0 {
				j++
			}
		case binFull:
			for j < len(counts) && int64(counts[j]) == width &&
				int64(j) != lastBin {
				j++
			}
			if j < len(counts) && classes.kind(firstBin+int64(j),
				counts[j]) == binFull {
				j++
			}
		default:
			for j < len(counts) &&
				classes.kind(firstBin+int64(j), counts[j]) == binMixed {
				j++
			}
		}
		lo := max(first, (firstBin+int64(i))*width)
		hi := min(stop, (firstBin+int64(j))*width)
		switch k {
		case binFull:
			if err := flush(); err != nil {
				return populated{}, err
			}
			scan.mark(lo, hi)
		case binMixed:
			if mixedTo > mixedFrom && lo-mixedTo < gap {
				mixedTo = hi
			} else {
				if err := flush(); err != nil {
					return populated{}, err
				}
				mixedFrom, mixedTo = lo, hi
			}
		}
		i = j
	}
	if err := flush(); err != nil {
		return populated{}, err
	}
	return scan.finish(stop), nil
}

// Kinds of a bin by its count.
const (
	binEmpty = iota
	binFull
	binMixed
)

// binClasses classifies the bins of a level by their counts. The count of
// a bin is the number of finite samples in it.
type binClasses struct {
	width, lastBin, lastWidth int64
}

func newBinClasses(l *Level, numSamples int64) binClasses {
	// Every bin but the last holds width samples. The last holds the rest.
	last := l.Bins - 1
	return binClasses{l.SamplesPerBin, last,
		numSamples - last*l.SamplesPerBin}
}

// kind returns binEmpty when the bin holds no finite sample, binFull when
// every sample is finite, and binMixed otherwise.
func (b binClasses) kind(bin int64, count uint32) int {
	switch {
	case count == 0:
		return binEmpty
	case int64(count) == b.width && bin != b.lastBin,
		int64(count) == b.lastWidth && bin == b.lastBin:
		return binFull
	}
	return binMixed
}

// rawPiece is a range [from, to) of raw samples. Every sample of a full
// piece is finite. A piece that is not full holds samples of any kind.
type rawPiece struct {
	from, to int64
	full     bool
}

// guideBins is the fewest bins of a guide level that a window must span.
const guideBins = 8

// defaultGuideBytes is the fewest bytes of level 1 counts that a window
// must span before a read of the counts of a coarse level pays for the
// extra request.
const defaultGuideBytes = 1 << 20

// guideLevel returns the coarsest level that holds counts and spans at
// least guideBins bins of the window, or nil when no level coarser than
// level 1 does.
func (c *ContinuousChannel) guideLevel(samples int64) *Level {
	for i := len(c.levels) - 1; i > 0; i-- {
		l := &c.levels[i]
		if l.count != nil && l.SamplesPerBin*guideBins <= samples {
			return l
		}
	}
	return nil
}

// guidePieces splits the raw samples [first, stop) into pieces that the
// counts of a coarse level classify. It leaves out a bin that holds no
// finite sample and marks a bin of finite samples as full. A piece that is
// not full still needs the counts of level 1, which readPopulatedRaw reads.
// Pieces that lie less than a chunk of level 1 counts apart join into one
// piece, so that they share the chunks of one read. Without a guide level
// the result is one piece that is not full.
func (c *ContinuousChannel) guidePieces(ctx context.Context, first,
	stop int64) ([]rawPiece, error) {
	whole := []rawPiece{{from: first, to: stop}}
	if first >= stop {
		return nil, nil
	}
	if len(c.levels) == 0 || c.levels[0].count == nil {
		return whole, nil
	}
	finest := &c.levels[0]
	countBytes := (stop - first) / finest.SamplesPerBin *
		int64(finest.count.Metadata().DType.Size())
	if countBytes < c.env.guideBytes {
		return whole, nil
	}
	l := c.guideLevel(stop - first)
	if l == nil {
		return whole, nil
	}
	width := l.SamplesPerBin
	firstBin, endBin := first/width, (stop+width-1)/width
	counts, err := readCounts(ctx, l.count, firstBin, endBin)
	if err != nil {
		return nil, err
	}
	reach := finest.count.Metadata().ChunkRows() * finest.SamplesPerBin
	classes := newBinClasses(l, c.NumSamples)
	var pieces []rawPiece
	lastMixed := -1
	for i := 0; i < len(counts); {
		kind := classes.kind(firstBin+int64(i), counts[i])
		j := i + 1
		for j < len(counts) &&
			classes.kind(firstBin+int64(j), counts[j]) == kind {
			j++
		}
		lo := max(first, (firstBin+int64(i))*width)
		hi := min(stop, (firstBin+int64(j))*width)
		i = j
		switch kind {
		case binFull:
			pieces = append(pieces, rawPiece{lo, hi, true})
		case binMixed:
			if lastMixed >= 0 && lo-pieces[lastMixed].to < reach {
				pieces = pieces[:lastMixed+1]
				pieces[lastMixed].to = hi
				continue
			}
			pieces = append(pieces, rawPiece{from: lo, to: hi})
			lastMixed = len(pieces) - 1
		}
	}
	return pieces, nil
}

// splitPieces cuts every piece that is not full into batches of at most
// DefaultMaxSamples samples.
func splitPieces(pieces []rawPiece) []rawPiece {
	var out []rawPiece
	for _, p := range pieces {
		if p.full {
			out = append(out, p)
			continue
		}
		for from := p.from; from < p.to; from += DefaultMaxSamples {
			out = append(out, rawPiece{from: from,
				to: min(p.to, from+DefaultMaxSamples)})
		}
	}
	return out
}

// scanRaw reads the raw samples [first, stop) and records the finite ones.
func (c *ContinuousChannel) scanRaw(ctx context.Context, scan *runScanner,
	first, stop int64) error {
	values, err := readFloats(ctx, c.raw, first, stop)
	if err != nil {
		return err
	}
	for i, v := range values {
		scan.step(first+int64(i), isFinite(v))
	}
	scan.step(stop, false)
	return nil
}

// isFinite reports whether v is neither NaN nor infinite.
func isFinite(v float32) bool {
	return v-v == 0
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
	runEnd   int64
	spans    []Span
}

// add consumes the next batch of entries.
func (b *spanBuilder) add(p populated) {
	for _, r := range p.runs {
		if b.inRun && r.from == b.runEnd {
			b.runEnd = r.to
			continue
		}
		if b.inRun {
			b.emit(b.runStart, b.runEnd)
		}
		b.inRun, b.runStart, b.runEnd = true, r.from, r.to
	}
}

// finish ends the run that reaches the last entry.
func (b *spanBuilder) finish() {
	if b.inRun {
		b.inRun = false
		b.emit(b.runStart, b.runEnd)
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
