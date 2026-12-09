package tszarr

import (
	"context"
	"iter"
	"sort"
	"sync"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// DefaultMaxSamples is the longest piece that ContinuousChannel.Read
// yields when SampleReadOptions.MaxSamples is 0 or less.
const DefaultMaxSamples = 1 << 20

// Samples is a stretch of consecutive raw samples of a continuous channel.
//
// Sample First+k is Values[k]. Its time in microseconds is
// OriginUs + ((First+k-OriginIndex)*1e6)/RateHz. TimeUs computes it. NaN
// marks a sample that holds no value.
type Samples struct {
	// First is the index of Values[0] among the samples of the channel.
	First int64

	// Values holds the samples. The caller owns the slice.
	Values []float32

	// RateHz is the sample rate of the channel.
	RateHz float64

	// OriginUs is the time of the sample at OriginIndex.
	OriginUs int64

	// OriginIndex is the index of the sample that is at OriginUs.
	OriginIndex int64
}

// TimeUs returns the time of Values[k] in microseconds, one binary64
// rounding per operation. It does not check k.
func (s *Samples) TimeUs(k int) float64 {
	return originTimeUs(s.First+int64(k), s.OriginIndex, s.OriginUs,
		s.RateHz)
}

// piece is a stretch of consecutive raw samples that one Samples holds.
type piece struct {
	first, stop           int64
	originUs, originIndex int64
}

// piecePlanner splits a range of sample indices into pieces. A piece lies
// inside one run or inside the samples between two runs, and it holds at
// most limit samples. A channel without runs is one run.
type piecePlanner struct {
	rows     []Run
	offsetUs int64
	length   int64
	limit    int64

	pos, stop int64
	row       int
}

// newPiecePlanner returns a planner for samples [first, stop) of a channel
// of length samples.
func newPiecePlanner(rows []Run, offsetUs, length, first, stop,
	limit int64) *piecePlanner {
	p := &piecePlanner{rows: rows, offsetUs: offsetUs, length: length,
		limit: limit, pos: first, stop: stop}
	if rows != nil {
		p.row = sort.Search(len(rows), func(i int) bool {
			return rows[i].FirstSample > first
		}) - 1
	}
	return p
}

// next returns the next piece, or false when the range is covered.
func (p *piecePlanner) next() (piece, bool) {
	if p.pos >= p.stop {
		return piece{}, false
	}
	cur := piece{first: p.pos, stop: p.stop, originUs: p.offsetUs}
	if p.rows != nil {
		for p.row+1 < len(p.rows) && p.rows[p.row+1].FirstSample <= p.pos {
			p.row++
		}
		run := p.rows[p.row]
		if end := run.endSample(); p.pos < end {
			cur.stop = min(cur.stop, end)
			cur.originUs, cur.originIndex = run.TimeUs, run.FirstSample
		} else {
			following := p.length
			if p.row+1 < len(p.rows) {
				following = p.rows[p.row+1].FirstSample
			}
			cur.stop = min(cur.stop, following)
		}
	}
	if cur.stop-cur.first > p.limit {
		cur.stop = cur.first + p.limit
	}
	p.pos = cur.stop
	return cur, true
}

// pieceResult is the outcome of reading one piece.
type pieceResult struct {
	samples Samples
	err     error
}

// SampleReadOptions configures ContinuousChannel.Read. A nil pointer
// selects every default.
type SampleReadOptions struct {
	// MaxSamples is the most samples in one Samples. A value of 0 or
	// less selects DefaultMaxSamples.
	MaxSamples int
}

// Read yields the raw samples that overlap the window [startUs, endUs) in
// time order, one Samples per piece. A piece breaks at the start and the
// end of every run, so a piece lies inside one run or between two. It also
// breaks every SampleReadOptions.MaxSamples samples. A channel without
// runs is one run.
//
// The samples between two runs hold NaN and are dated by the grid. The
// window covers every sample that overlaps it, so the first and the last
// piece can reach outside the window.
//
// Read fetches up to Options.MaxConcurrentReads pieces ahead of the
// caller, so it holds at most that many pieces plus the one the caller
// has. The caller owns every Samples. A read error ends the iteration
// after it is yielded as the second value. A canceled context ends the
// iteration with the error of the context. Stopping the loop early
// cancels the fetches and returns after they end, so no goroutine
// outlives the loop.
func (c *ContinuousChannel) Read(ctx context.Context, startUs, endUs int64,
	opts *SampleReadOptions) iter.Seq2[Samples, error] {
	return func(yield func(Samples, error) bool) {
		var o SampleReadOptions
		if opts != nil {
			o = *opts
		}
		if err := ctx.Err(); err != nil {
			yield(Samples{}, err)
			return
		}
		rows, err := c.runTable(ctx)
		if err != nil {
			yield(Samples{}, err)
			return
		}
		limit := int64(o.MaxSamples)
		if limit <= 0 {
			limit = DefaultMaxSamples
		}
		first, stop := c.rangeIn(rows, startUs, endUs)
		planner := newPiecePlanner(rows, c.OffsetUs, c.NumSamples, first,
			stop, limit)
		c.readPieces(ctx, planner, yield)
	}
}

// readPieces reads the pieces of a plan with a window of fetches ahead of
// the caller and yields them in order.
func (c *ContinuousChannel) readPieces(ctx context.Context,
	planner *piecePlanner, yield func(Samples, error) bool) {
	readCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()

	var pending []chan pieceResult
	launch := func() {
		p, ok := planner.next()
		if !ok {
			return
		}
		result := make(chan pieceResult, 1)
		pending = append(pending, result)
		workers.Add(1)
		go func() {
			defer workers.Done()
			result <- c.readPiece(readCtx, p)
		}()
	}
	for range max(c.env.readAhead, 1) {
		launch()
	}
	for len(pending) > 0 {
		if err := ctx.Err(); err != nil {
			yield(Samples{}, err)
			return
		}
		var got pieceResult
		select {
		case got = <-pending[0]:
		case <-ctx.Done():
			yield(Samples{}, ctx.Err())
			return
		}
		pending = pending[1:]
		if got.err != nil {
			if err := ctx.Err(); err != nil {
				got.err = err
			}
			yield(Samples{}, got.err)
			return
		}
		launch()
		if !yield(got.samples, nil) {
			return
		}
	}
}

// readPiece reads the samples of one piece.
func (c *ContinuousChannel) readPiece(ctx context.Context,
	p piece) pieceResult {
	values := make([]float32, p.stop-p.first)
	if err := zarr.ReadRows(ctx, c.raw, p.first, p.stop, values); err != nil {
		return pieceResult{err: nodeError(c.raw.Path(), err)}
	}
	return pieceResult{samples: Samples{
		First:       p.first,
		Values:      values,
		RateHz:      c.RateHz,
		OriginUs:    p.originUs,
		OriginIndex: p.originIndex,
	}}
}
