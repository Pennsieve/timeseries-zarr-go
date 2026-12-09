package tszarr

import (
	"context"
	"errors"
	"math"
	"math/big"
	"sort"
	"strconv"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// maxRunsBytes is the largest runs array that the reader loads.
const maxRunsBytes = 256 << 20

// Run is a span of consecutive samples recorded one sample period apart.
type Run struct {
	// FirstSample is the index of the first sample of the run.
	FirstSample int64

	// NumSamples is the number of samples in the run.
	NumSamples int64

	// TimeUs is the time of the first sample in microseconds. It need not
	// equal the grid time of that sample.
	TimeUs int64
}

// endSample returns the index after the last sample of the run. It
// saturates at the largest int64.
func (r Run) endSample() int64 {
	if r.NumSamples > math.MaxInt64-r.FirstSample {
		return math.MaxInt64
	}
	return r.FirstSample + r.NumSamples
}

// runsState is the outcome of the first load of the runs array.
type runsState struct {
	rows []Run
	err  error
}

// Runs returns the runs of the channel in time order, or nil when the
// channel has no runs array. The first call reads and checks the array. A
// table that breaks the specification returns an error that matches
// ErrInvalidBundle, and every later call returns the same error. A failed
// read is not remembered.
func (c *ContinuousChannel) Runs(ctx context.Context) ([]Run, error) {
	rows, err := c.runTable(ctx)
	if err != nil {
		return nil, err
	}
	return append([]Run(nil), rows...), nil
}

// runTable returns the checked runs table. The caller must not change it.
func (c *ContinuousChannel) runTable(ctx context.Context) ([]Run, error) {
	if c.runsArray == nil {
		return nil, nil
	}
	if state := c.runs.Load(); state != nil {
		return state.rows, state.err
	}
	rows, err := c.loadRuns(ctx)
	if err == nil || errors.Is(err, ErrInvalidBundle) {
		c.runs.Store(&runsState{rows, err})
	}
	return rows, err
}

// loadRuns reads the runs array and checks it.
func (c *ContinuousChannel) loadRuns(ctx context.Context) ([]Run, error) {
	meta := c.runsArray.Metadata()
	path := c.runsArray.Path()
	count := meta.Shape[0]
	if count > maxRunsBytes/(runsColumns*8) {
		return nil, invalidf("%s: runs holds %d rows, more than the limit "+
			"of %d bytes", path, count, maxRunsBytes)
	}
	cells := make([]int64, count*runsColumns)
	if err := zarr.ReadRows(ctx, c.runsArray, 0, count, cells); err != nil {
		return nil, nodeError(path, err)
	}
	rows := make([]Run, count)
	for i := range rows {
		rows[i] = Run{cells[i*3], cells[i*3+1], cells[i*3+2]}
	}
	if err := checkRuns("channel "+strconv.Itoa(c.Index), rows, c.OffsetUs,
		c.RateHz, c.NumSamples); err != nil {
		return nil, err
	}
	return rows, nil
}

// rowText formats a row of the runs table as [first, count, time_us].
func rowText(r Run) string {
	return "[" + strconv.FormatInt(r.FirstSample, 10) + ", " +
		strconv.FormatInt(r.NumSamples, 10) + ", " +
		strconv.FormatInt(r.TimeUs, 10) + "]"
}

// checkRuns checks the runs table of a channel against the rules of the
// specification. It names the first row that breaks a rule. The two bounds
// on the times are evaluated in binary64, left to right.
func checkRuns(where string, rows []Run, offsetUs int64, rateHz float64,
	numSamples int64) error {
	head := rows[0]
	if head.FirstSample != 0 || head.TimeUs != offsetUs {
		return invalidf("%s: runs row 0 is %s; it must be [0, n_0, %d], "+
			"with the offset_us of the channel in column 2", where,
			rowText(head), offsetUs)
	}
	for i, r := range rows {
		if r.NumSamples < 1 {
			return invalidf("%s: runs row %d holds %d samples; column 1 "+
				"must be at least 1", where, i, r.NumSamples)
		}
	}
	for i := 1; i < len(rows); i++ {
		if rows[i].FirstSample <= rows[i-1].FirstSample {
			return invalidf("%s: runs row %d has first sample %d, which "+
				"is not above %d of row %d; column 0 must ascend", where, i,
				rows[i].FirstSample, rows[i-1].FirstSample, i-1)
		}
	}
	for i := 1; i < len(rows); i++ {
		if rows[i].TimeUs <= rows[i-1].TimeUs {
			return invalidf("%s: runs row %d has time %d, which is not "+
				"above %d of row %d; column 2 must ascend", where, i,
				rows[i].TimeUs, rows[i-1].TimeUs, i-1)
		}
	}
	for i := 1; i < len(rows); i++ {
		if end := rows[i-1].endSample(); rows[i].FirstSample < end {
			return invalidf("%s: runs row %d starts at sample %d, inside "+
				"run %d, which ends at sample %d; the first sample must be "+
				"at least %d", where, i, rows[i].FirstSample, i-1, end, end)
		}
	}
	last := len(rows) - 1
	if end := rows[last].endSample(); end != numSamples {
		return invalidf("%s: the last run, row %d, ends at sample %d, but "+
			"raw holds %d samples; the last run must end at the end of raw",
			where, last, end, numSamples)
	}
	samplePeriod := float64(microsecondsPerSecond / rateHz)
	for i, r := range rows {
		grid := gridTimeUs(r.FirstSample, offsetUs, rateHz, 1)
		deviation := math.Abs(float64(float64(r.TimeUs) - grid))
		if deviation >= samplePeriod {
			return invalidf("%s: runs row %d has time %d us, which is %v "+
				"us from the grid time %v us of sample %d; the difference "+
				"must be under one sample period of %v us", where, i,
				r.TimeUs, float64(r.TimeUs)-grid, grid, r.FirstSample,
				samplePeriod)
		}
	}
	for i := 0; i+1 < len(rows); i++ {
		end := originTimeUs(rows[i].NumSamples, 0, rows[i].TimeUs, rateHz)
		if float64(rows[i+1].TimeUs) < end {
			return invalidf("%s: runs row %d has time %d us, before the "+
				"samples of run %d end at %v us; the time must be at least "+
				"%v us", where, i+1, rows[i+1].TimeUs, i, end,
				math.Ceil(end))
		}
	}
	return nil
}

// runBounds returns the end of run row and the index of the first sample
// of the next run. The length of the grid stands for the first sample of a
// run that does not exist.
func runBounds(rows []Run, row int, length int64) (end, following int64) {
	end = rows[row].endSample()
	following = length
	if row+1 < len(rows) {
		following = rows[row+1].FirstSample
	}
	return end, following
}

// runEdge returns the index at an edge of a window of a channel with runs.
// The edge is at timeUs and lies in the run at row. The ceil flag selects
// the end of a window, which rounds an index up, over the start, which
// rounds it down. An edge past the samples of the run falls back to the
// grid, limited to the gap between the run and the next one.
func runEdge(rows []Run, row int, timeUs, offsetUs int64, period *big.Rat,
	length int64, ceil bool) int64 {
	pick := floorIndex
	if ceil {
		pick = ceilIndex
	}
	end, following := runBounds(rows, row, length)
	index := pick(timeUs, rows[row].TimeUs, period)
	index.Add(index, big.NewInt(rows[row].FirstSample))
	if index.Cmp(big.NewInt(end)) < 0 {
		return min(index.Int64(), length)
	}
	grid := pick(timeUs, offsetUs, period)
	switch {
	case grid.Cmp(big.NewInt(end)) < 0:
		return min(end, length)
	case grid.Cmp(big.NewInt(following)) > 0:
		return min(following, length)
	}
	return min(grid.Int64(), length)
}

// runIndexRange returns the half-open range of the samples of a channel
// with runs that overlap the window [startUs, endUs). A sample inside a
// run starts at the time the table gives, and a sample between two runs
// starts at its grid time. A sample that starts at endUs is outside the
// range. A window that ends at or before its start, or that lies outside
// the grid, gives an empty range.
func runIndexRange(startUs, endUs, offsetUs int64, rows []Run,
	period *big.Rat, length int64) (first, stop int64) {
	// The last run that starts at or before the window start.
	row := sort.Search(len(rows), func(i int) bool {
		return rows[i].TimeUs > startUs
	}) - 1
	if row >= 0 {
		first = runEdge(rows, row, startUs, offsetUs, period, length, false)
	}
	if endUs <= startUs {
		return first, first
	}
	// The last run that starts before the window end.
	row = sort.Search(len(rows), func(i int) bool {
		return rows[i].TimeUs >= endUs
	}) - 1
	if row >= 0 {
		stop = runEdge(rows, row, endUs, offsetUs, period, length, true)
	}
	return first, max(stop, first)
}
