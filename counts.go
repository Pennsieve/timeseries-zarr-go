package tszarr

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// CountLevel is one count level of an event channel. Bin i covers the
// times [OffsetUs + i*PeriodUs, OffsetUs + (i+1)*PeriodUs) and counts the
// events of each label that start in it.
type CountLevel struct {
	// Number is the level number, counted from 1.
	Number int

	// PeriodUs is the bin width in microseconds.
	PeriodUs int64

	// OffsetUs is the time of bin 0 in microseconds. It is a multiple of
	// PeriodUs and can be negative.
	OffsetUs int64

	// Bins is the number of bins.
	Bins int64

	// NumLabels is the number of label columns.
	NumLabels int

	period *big.Rat
	count  *zarr.Array
}

// Counts holds the event counts of consecutive bins of one count level.
type Counts struct {
	// Level is the level number.
	Level int

	// First is the index of the first bin.
	First int64

	// PeriodUs is the bin width in microseconds.
	PeriodUs int64

	// OffsetUs is the time of bin 0 of the level in microseconds.
	OffsetUs int64

	// NumLabels is the number of label columns.
	NumLabels int

	// Count holds the number of events of each label in each bin in
	// row-major order: entry i*NumLabels+j is bin First+i and label j. The
	// caller owns the slice.
	Count []uint32

	// LabelNames names each label column, or is nil when the channel
	// states no names.
	LabelNames []string
}

// Len returns the number of bins.
func (c *Counts) Len() int {
	if c.NumLabels == 0 {
		return 0
	}
	return len(c.Count) / c.NumLabels
}

// TimeUs returns the start time of bin First+k in microseconds. It does
// not check k.
func (c *Counts) TimeUs(k int) float64 {
	return float64(c.OffsetUs) + float64(float64(c.First+int64(k))*
		float64(c.PeriodUs))
}

// levelNumbers returns the numbers of the child groups of a channel that
// are levels, in ascending order. The noun names a level in an error and
// the member names the array that a level group holds.
func levelNumbers(where, noun, member string, nodes *channelNodes) ([]int,
	error) {
	for name := range nodes.arrays {
		if number, ok := canonicalNumber(name); ok && number >= 1 {
			return nil, invalidf("%s: %s %d is an array; a %s must be a "+
				"group that holds %s", where, noun, number, noun, member)
		}
	}
	var numbers []int
	for name := range nodes.groups {
		if number, ok := canonicalNumber(name); ok && number >= 1 {
			numbers = append(numbers, number)
		}
	}
	slices.Sort(numbers)
	for i, number := range numbers {
		if number != i+1 {
			return nil, invalidf("%s: %ss must be numbered from 1 with no "+
				"gap, got %s", where, noun, listNumbers(numbers))
		}
	}
	return numbers, nil
}

// CountLevels returns the count levels of the channel in level order. A
// channel without count levels returns nil.
func (e *EventChannel) CountLevels() []CountLevel {
	return slices.Clone(e.countLevels)
}

// knownLabels returns the number of label categories that the metadata of
// the channel fixes, with the reason. It returns 0 when only the labels
// column fixes the number.
func (e *EventChannel) knownLabels() (int64, string) {
	switch {
	case e.LabelNames != nil:
		return int64(len(e.LabelNames)), "one per label name"
	case e.labels == nil || e.NumEvents == 0:
		return 1, "the one category of a channel without labels or events"
	}
	return 0, ""
}

// parseCountLevels reads the count levels of the channel.
func (e *EventChannel) parseCountLevels() error {
	where := "channel " + strconv.Itoa(e.Index)
	numbers, err := levelNumbers(where, "count level", "count", e.nodes)
	if err != nil {
		return err
	}
	known, reason := e.knownLabels()
	for _, number := range numbers {
		level, err := e.parseCountLevel(number)
		if err != nil {
			return err
		}
		levelWhere := where + " count level " + strconv.Itoa(number)
		if number > 1 {
			previous := e.countLevels[number-2]
			if level.PeriodUs%previous.PeriodUs != 0 ||
				level.PeriodUs < minDecimation*previous.PeriodUs {
				return invalidf("%s: tsz.period_us must be an integer "+
					"multiple of %d, the period_us of count level %d, at "+
					"least %d times it, got %d", levelWhere, previous.PeriodUs,
					previous.Number, minDecimation, level.PeriodUs)
			}
		}
		shape := level.count.Metadata().Shape
		if known > 0 && shape[1] != known {
			return invalidf("%s: count must have %d columns, %s, got shape "+
				"%v", levelWhere, known, reason, shape)
		}
		if number > 1 && int(shape[1]) != e.countLevels[0].NumLabels {
			return invalidf("%s: count must have the %d columns of count "+
				"level 1, got shape %v", levelWhere,
				e.countLevels[0].NumLabels, shape)
		}
		e.countLevels = append(e.countLevels, level)
	}
	return nil
}

// parseCountLevel returns count level number without the checks that
// compare it with other levels.
func (e *EventChannel) parseCountLevel(number int) (CountLevel, error) {
	where := "channel " + strconv.Itoa(e.Index) + " count level " +
		strconv.Itoa(number)
	prefix := strconv.Itoa(number)
	fields, err := parseTSZ(e.nodes.groups[prefix], where)
	if err != nil {
		return CountLevel{}, err
	}
	period, err := fields.positiveTime(where, "period_us")
	if err != nil {
		return CountLevel{}, err
	}
	offset, err := fields.timeValue(where, "offset_us", 0)
	if err != nil {
		return CountLevel{}, err
	}
	if offset%period != 0 {
		return CountLevel{}, fields.invalid(where, "offset_us",
			"a multiple of period_us "+strconv.FormatInt(period, 10))
	}
	meta, err := e.nodes.array(prefix + "/count")
	if err != nil {
		return CountLevel{}, err
	}
	if meta == nil || meta.Rank() != 2 || meta.DType == zarr.Float32 {
		return CountLevel{}, invalidf("%s: count must be a rank-2 integer "+
			"array%s", where, gotShape(meta))
	}
	return CountLevel{
		Number:    number,
		PeriodUs:  period,
		OffsetUs:  offset,
		Bins:      meta.Shape[0],
		NumLabels: int(meta.Shape[1]),
		period:    big.NewRat(period, 1),
		count: e.env.reader.Array(e.nodes.nodePath(prefix+"/count"),
			meta),
	}, nil
}

// gotShape describes an array for an error message. A nil array is
// missing.
func gotShape(meta *zarr.ArrayMetadata) string {
	if meta == nil {
		return ", and it is missing"
	}
	return fmt.Sprintf(", got shape %v and dtype %s", meta.Shape, meta.DType)
}

// countLevel returns count level number, or an error when the channel has
// no such level.
func (e *EventChannel) countLevel(number int) (*CountLevel, error) {
	if number < 1 || number > len(e.countLevels) {
		return nil, fmt.Errorf("tszarr: channel %d has %d count levels; "+
			"level must be from 1 to %d, got %d", e.Index,
			len(e.countLevels), len(e.countLevels), number)
	}
	return &e.countLevels[number-1], nil
}

// ReadCounts returns the bins of a count level that overlap the window
// [startUs, endUs). A window outside the level, or one that ends at or
// before its start, gives no bins. A window of more than 64 Mi counts is
// an error.
func (e *EventChannel) ReadCounts(ctx context.Context, level int, startUs,
	endUs int64) (Counts, error) {
	l, err := e.countLevel(level)
	if err != nil {
		return Counts{}, err
	}
	if err := ctx.Err(); err != nil {
		return Counts{}, err
	}
	first, stop := indexRange(startUs, endUs, l.OffsetUs, l.period, l.Bins)
	counts, err := readCounts(ctx, l.count, first, stop)
	if err != nil {
		return Counts{}, err
	}
	return Counts{
		Level:      l.Number,
		First:      first,
		PeriodUs:   l.PeriodUs,
		OffsetUs:   l.OffsetUs,
		NumLabels:  l.NumLabels,
		Count:      counts,
		LabelNames: slices.Clone(e.LabelNames),
	}, nil
}

// CountLevelFor returns the coarsest count level whose bins number at least
// bins in the window [startUs, endUs). It returns 0, the events, when no
// level holds that many, and for a channel without events or count levels.
// A value of bins below 1 counts as 1.
//
// A startUs of math.MinInt64 stands for the time of the first event. An
// endUs of math.MaxInt64 stands for 1 microsecond after the last event.
// Only an open bound reads from the store.
func (e *EventChannel) CountLevelFor(ctx context.Context, startUs, endUs,
	bins int64) (int, error) {
	bins = max(bins, 1)
	if e.NumEvents == 0 || len(e.countLevels) == 0 {
		return 0, nil
	}
	if startUs == math.MinInt64 {
		times, err := readIntegers(ctx, e.events, 0, 1)
		if err != nil {
			return 0, err
		}
		startUs = times[0]
		if endUs != math.MaxInt64 {
			startUs = min(startUs, endUs)
		}
	}
	if endUs == math.MaxInt64 {
		times, err := readIntegers(ctx, e.events, e.NumEvents-1, e.NumEvents)
		if err != nil {
			return 0, err
		}
		endUs = times[0]
		if endUs < math.MaxInt64 {
			endUs++
		}
		endUs = max(endUs, startUs)
	}
	for i := len(e.countLevels) - 1; i >= 0; i-- {
		l := &e.countLevels[i]
		first, stop := indexRange(startUs, endUs, l.OffsetUs, l.period,
			l.Bins)
		if stop-first >= bins {
			return l.Number, nil
		}
	}
	return 0, nil
}
