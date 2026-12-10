package tszarr

import (
	"bytes"
	"context"
	"iter"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// DefaultMaxEvents is the most events that EventChannel.Read puts in one
// EventBatch when EventReadOptions.MaxEvents is 0 or less.
const DefaultMaxEvents = 1 << 16

// EventChannel is a time-sorted series of events with optional columns.
//
// An EventChannel is safe for concurrent use.
type EventChannel struct {
	ChannelInfo

	// LabelNames names each label, so that LabelNames[j] names label j.
	// It is nil when the channel states no names.
	LabelNames []string

	// NumEvents is the number of events.
	NumEvents int64

	// MaxDurationUs is the bound that the channel states on every
	// duration, in microseconds. It is 0 when the channel states none.
	MaxDurationUs int64

	// HasDurations, HasLabels, HasValues, HasText, and HasChannels report
	// which per-event columns the channel holds.
	HasDurations, HasLabels, HasValues, HasText, HasChannels bool

	// TextWidth is the width in bytes of a row of the text column, or 0
	// when the channel has no text.
	TextWidth int

	// HasWaveforms reports whether the channel holds a snippet for each
	// event, and HasWaveformMean whether it holds a mean snippet for each
	// label.
	HasWaveforms, HasWaveformMean bool

	// Waveform describes the snippets of the channel. It is nil when the
	// channel holds neither waveforms nor waveform_mean.
	Waveform *WaveformInfo

	env          *env
	nodes        *channelNodes
	channelCount int

	hasMaxDuration bool
	events         *zarr.Array
	durations      *zarr.Array
	labels         *zarr.Array
	values         *zarr.Array
	text           *zarr.Array
	channels       *zarr.Array
	waveforms      *zarr.Array
	waveformMean   *zarr.Array
	countLevels    []CountLevel

	// labelCount caches NumLabels when the data fixes it. 0 means unset.
	labelCount atomic.Int64

	// timeRange caches TimeRangeUs after its first successful read.
	timeRange atomic.Pointer[[2]int64]

	// searched holds the times that window searches read, whatever the
	// chunk cache holds.
	searched probeMemory
}

// maxRememberedProbes is the most event times that an EventChannel keeps
// from its searches. It holds the first event of every chunk of a channel
// of up to 255 chunks.
const maxRememberedProbes = 255

// probeMemory holds the time of events by event index. A search probes the
// middle of a range of chunks that halves each time, so searches of
// different windows of one channel start with the same probes. The memory
// keeps the first ones that it sees and drops the rest.
type probeMemory struct {
	mu    sync.RWMutex
	times map[int64]int64
}

func (m *probeMemory) get(index int64) (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	time, ok := m.times[index]
	return time, ok
}

func (m *probeMemory) put(index, time int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.times) >= maxRememberedProbes {
		return
	}
	if m.times == nil {
		m.times = make(map[int64]int64, 16)
	}
	m.times[index] = time
}

// EventBatch holds consecutive events of a window. Entry i of every
// non-nil column describes event i of the batch. A column is nil when the
// channel lacks it.
type EventBatch struct {
	// TimesUs is the time of each event in microseconds.
	TimesUs []int64

	// DurationsUs is the duration of each event in microseconds.
	DurationsUs []int64

	// Labels is the label of each event.
	Labels []uint16

	// Values is the value of each event, in the unit of the channel.
	Values []float32

	// Text is the text of each event.
	Text []string

	// Channels holds, for each event, the indices of the channels that it
	// applies to in ascending order. An empty slice names no channel.
	Channels [][]int

	// Waveforms holds the snippet of each event: Waveform.Samples values
	// per event in row-major order. It is nil unless the read asked for
	// waveforms and the channel holds them.
	Waveforms []float32
}

// EventReadOptions configures EventChannel.Read. A nil pointer selects
// every default.
type EventReadOptions struct {
	// MaxEvents is the most events in one EventBatch. A value of 0 or
	// less selects DefaultMaxEvents. A value above 67108864 (64 Mi) is
	// the same as 67108864. A batch holds fewer events when the text or
	// channels column is wide enough that the batch would exceed 64 Mi
	// bytes of that column.
	MaxEvents int

	// Waveforms asks for the snippet of each event. A batch then holds at
	// most DefaultMaxSamples waveform values. The option has no effect on
	// a channel without waveforms.
	Waveforms bool
}

// layout is the rank and the element type that an array must have.
type layout struct {
	rank   int
	kind   string
	accept func(zarr.DType) bool
}

var (
	integerColumn = layout{1, "integer", func(d zarr.DType) bool {
		return d != zarr.Float32
	}}
	floatColumn = layout{1, "float32", func(d zarr.DType) bool {
		return d == zarr.Float32
	}}
	floatRows = layout{2, "float32", func(d zarr.DType) bool {
		return d == zarr.Float32
	}}
	byteRows = layout{2, "uint8", func(d zarr.DType) bool {
		return d == zarr.Uint8
	}}
)

// parseEvent returns the event channel that a channel group describes.
// The count is the number of channel groups of the bundle.
func parseEvent(index int, fields tszFields, nodes *channelNodes,
	env *env, count int) (*EventChannel, error) {
	where := "channel " + strconv.Itoa(index)
	info, err := parseInfo(index, KindEvent, fields)
	if err != nil {
		return nil, err
	}
	e := &EventChannel{
		ChannelInfo:  info,
		env:          env,
		nodes:        nodes,
		channelCount: count,
	}
	if e.Unit, err = fields.optionalString(where, "unit"); err != nil {
		return nil, err
	}
	if e.LabelNames, err = fields.optionalStringList(where,
		"label_names"); err != nil {
		return nil, err
	}
	e.MaxDurationUs, e.hasMaxDuration, err =
		fields.optionalNonnegativeTime(where, "max_duration_us")
	if err != nil {
		return nil, err
	}
	if e.events, err = e.column("events", integerColumn, -1); err != nil {
		return nil, err
	}
	e.NumEvents = e.events.Metadata().Shape[0]
	columns := []struct {
		name string
		kind layout
		dest **zarr.Array
	}{
		{"durations", integerColumn, &e.durations},
		{"labels", integerColumn, &e.labels},
		{"values", floatColumn, &e.values},
		{"text", byteRows, &e.text},
		{"channels", byteRows, &e.channels},
	}
	for _, c := range columns {
		if *c.dest, err = e.column(c.name, c.kind, e.NumEvents); err != nil {
			return nil, err
		}
	}
	e.HasDurations, e.HasLabels = e.durations != nil, e.labels != nil
	e.HasValues, e.HasText = e.values != nil, e.text != nil
	e.HasChannels = e.channels != nil
	if e.text != nil {
		e.TextWidth = int(e.text.Metadata().Shape[1])
	}
	if e.channels != nil {
		width := int64((count + 7) / 8)
		if got := e.channels.Metadata().Shape[1]; got != width {
			return nil, invalidf("%s: channels must have %d columns, one "+
				"bit per channel of the %d channels, got shape %v", where,
				width, count, e.channels.Metadata().Shape)
		}
	}
	if err := e.parseCountLevels(); err != nil {
		return nil, err
	}
	if err := e.parseWaveforms(); err != nil {
		return nil, err
	}
	return e, nil
}

// column returns the array of an event channel with the given name, or nil
// when the channel lacks it. A negative rows accepts any number of rows,
// and the array "events" is the only one that is required.
func (e *EventChannel) column(name string, l layout,
	rows int64) (*zarr.Array, error) {
	where := "channel " + strconv.Itoa(e.Index)
	meta, err := e.nodes.array(name)
	if err != nil {
		return nil, err
	}
	want := "a rank-" + strconv.Itoa(l.rank) + " " + l.kind + " array"
	if rows >= 0 {
		want += " with " + strconv.FormatInt(rows, 10) + " rows"
	}
	if meta == nil {
		if name == "events" {
			return nil, invalidf("%s: events is missing; it must be %s",
				where, want)
		}
		return nil, nil
	}
	if meta.Rank() != l.rank || !l.accept(meta.DType) ||
		(rows >= 0 && meta.Shape[0] != rows) {
		return nil, invalidf("%s: %s must be %s, got shape %v and dtype %s",
			where, name, want, meta.Shape, meta.DType)
	}
	return e.env.reader.Array(e.nodes.nodePath(name), meta), nil
}

// NumLabels returns the number of label categories. It is the length of
// LabelNames when the channel has names. Otherwise it is one more than the
// largest label, or 1 when the channel has no labels or no events. The
// last case reads the whole labels column on the first call.
func (e *EventChannel) NumLabels(ctx context.Context) (int, error) {
	if e.LabelNames != nil {
		return len(e.LabelNames), nil
	}
	if e.labels == nil || e.NumEvents == 0 {
		return 1, nil
	}
	if n := e.labelCount.Load(); n > 0 {
		return int(n), nil
	}
	largest := int64(-1)
	for from := int64(0); from < e.NumEvents; from += DefaultMaxSamples {
		to := min(e.NumEvents, from+DefaultMaxSamples)
		labels, err := readIntegers(ctx, e.labels, from, to)
		if err != nil {
			return 0, err
		}
		for _, v := range labels {
			if v < 0 {
				return 0, invalidf("%s: labels must be at least 0, got %d",
					e.labels.Path(), v)
			}
			largest = max(largest, v)
		}
	}
	if largest >= math.MaxInt32 {
		return 0, invalidf("%s: label %d is too large", e.labels.Path(),
			largest)
	}
	e.labelCount.Store(largest + 1)
	return int(largest + 1), nil
}

// TimeRangeUs returns the start time of the first event and the start time
// of the last event, in microseconds as stored. Event times never decrease,
// so the two times bound every event time of the channel. The last time
// leaves out the duration of the last event.
//
// A channel without events returns 0, 0, and nil. NumEvents tells this case
// apart from a channel whose events are all at time 0.
//
// The first call reads one row at each end of the events array. Later calls
// return the same times and read nothing. A failed read is not remembered.
func (e *EventChannel) TimeRangeUs(ctx context.Context) (firstUs,
	lastUs int64, err error) {
	if e.NumEvents == 0 {
		return 0, 0, nil
	}
	if known := e.timeRange.Load(); known != nil {
		return known[0], known[1], nil
	}
	first, err := readIntegers(ctx, e.events, 0, 1)
	if err != nil {
		return 0, 0, err
	}
	last := first
	if e.NumEvents > 1 {
		last, err = readIntegers(ctx, e.events, e.NumEvents-1, e.NumEvents)
		if err != nil {
			return 0, 0, err
		}
	}
	e.timeRange.Store(&[2]int64{first[0], last[0]})
	return first[0], last[0], nil
}

// Read yields the events in the window [startUs, endUs) in time order,
// MaxEvents events at a time. A point event, which has no duration or a
// duration of 0, is in the window when its time is at or after startUs
// and before endUs. An interval is in the window when it starts before
// endUs and ends after startUs. A window that ends before it starts holds
// no events. A bound of math.MinInt64 for startUs, or math.MaxInt64 for
// endUs, leaves that side open.
//
// A label at or above len(LabelNames), a channel bit at or above the
// number of channels of the bundle, and text that is not valid UTF-8 are
// errors that match ErrInvalidBundle. Prefetching and early exit work as in
// ContinuousChannel.Read.
func (e *EventChannel) Read(ctx context.Context, startUs, endUs int64,
	opts *EventReadOptions) iter.Seq2[EventBatch, error] {
	return func(yield func(EventBatch, error) bool) {
		var o EventReadOptions
		if opts != nil {
			o = *opts
		}
		if err := ctx.Err(); err != nil {
			yield(EventBatch{}, err)
			return
		}
		if endUs < startUs {
			return
		}
		pos, stop, searched, err := e.candidates(ctx, startUs, endUs)
		if err != nil {
			yield(EventBatch{}, err)
			return
		}
		limit := int64(o.MaxEvents)
		if limit <= 0 {
			limit = DefaultMaxEvents
		}
		limit = min(limit, e.maxBatchEvents())
		withWaveforms := o.Waveforms && e.waveforms != nil
		if withWaveforms {
			limit = min(limit, max(1, DefaultMaxSamples/
				int64(e.Waveform.Samples)))
		}
		next := func() (job[EventBatch], bool) {
			if pos >= stop {
				return nil, false
			}
			from := pos
			pos = min(stop, pos+limit)
			to := pos
			return func(ctx context.Context) (EventBatch, error) {
				return e.readBatch(ctx, startUs, from, to,
					withWaveforms, searched)
			}, true
		}
		readOrdered(ctx, e.env.readAhead, next, func(b EventBatch,
			err error) bool {
			if err == nil && len(b.TimesUs) == 0 {
				return true
			}
			return yield(b, err)
		})
	}
}

// maxBatchEvents returns the most events that one batch can hold without
// its widest byte column exceeding maxReadElements bytes. It is at least 1.
func (e *EventChannel) maxBatchEvents() int64 {
	width := int64(1)
	for _, a := range []*zarr.Array{e.text, e.channels} {
		if a != nil {
			width = max(width, a.Metadata().RowWidth())
		}
	}
	return max(1, maxReadElements/width)
}

// candidates returns the range of events that can be in the window: the
// events that start before endUs, from the first that can reach startUs. It
// also returns what the searches read.
func (e *EventChannel) candidates(ctx context.Context, startUs,
	endUs int64) (first, stop int64, state *searchState, err error) {
	searchStart := startUs != math.MinInt64 && (e.durations == nil ||
		e.hasMaxDuration)
	searchEnd := endUs != math.MaxInt64
	// The two searches probe the same events until their windows part, and
	// they often end in the same chunk.
	state = &searchState{}
	if searchStart {
		value := startUs
		if e.durations != nil {
			value = saturatingSub(startUs, e.MaxDurationUs)
		}
		if first, err = e.firstAtOrAfter(ctx, value, state); err != nil {
			return 0, 0, nil, err
		}
	}
	stop = e.NumEvents
	if searchEnd {
		stop, err = e.firstAtOrAfter(ctx, endUs, state)
		if err != nil {
			return 0, 0, nil, err
		}
	}
	return first, max(first, stop), state, nil
}

// saturatingSub returns a-b for b >= 0, or math.MinInt64 when that
// underflows.
func saturatingSub(a, b int64) int64 {
	if a < math.MinInt64+b {
		return math.MinInt64
	}
	return a - b
}

// searchState holds what the searches of one read found.
type searchState struct {
	// probes holds the time of the first event of chunks, by event index.
	probes map[int64]int64

	// chunkFrom and chunk hold the events of the last chunk that a search
	// read, from event index chunkFrom.
	chunkFrom int64
	chunk     []int64
}

// eventTimes returns a copy of the times of events [from, to) when the last
// chunk that a search read holds them, and nil when it does not.
func (s *searchState) eventTimes(from, to int64) []int64 {
	if s == nil || s.chunk == nil || from < s.chunkFrom ||
		to > s.chunkFrom+int64(len(s.chunk)) {
		return nil
	}
	return slices.Clone(s.chunk[from-s.chunkFrom : to-s.chunkFrom])
}

// firstAtOrAfter returns the index of the first event whose time is at or
// after value. It returns NumEvents when every event is earlier. It reads
// the first event of a chunk for each halving of the chunks, then the one
// chunk that holds the answer. A probe that an earlier search of the
// channel read comes from memory. The state holds what earlier searches of
// the same read found and receives what this search finds.
func (e *EventChannel) firstAtOrAfter(ctx context.Context, value int64,
	state *searchState) (int64, error) {
	if value == math.MinInt64 {
		return 0, nil
	}
	chunk := e.events.Metadata().ChunkRows()
	// The first event of every chunk before low is before value, and the
	// first event of every chunk from high on is not.
	low, high := int64(0), (e.NumEvents+chunk-1)/chunk
	if high == 1 {
		// The read below holds every event, so a probe adds nothing.
		low = 1
	}
	for low < high {
		middle := low + (high-low)/2
		index := middle * chunk
		time, known := state.probes[index]
		if !known {
			time, known = e.searched.get(index)
		}
		if !known {
			probe, err := readIntegers(ctx, e.events, index, index+1)
			if err != nil {
				return 0, err
			}
			time = probe[0]
			e.searched.put(index, time)
		}
		if state.probes == nil {
			state.probes = map[int64]int64{}
		}
		state.probes[index] = time
		if time < value {
			low = middle + 1
		} else {
			high = middle
		}
	}
	if low == 0 {
		return 0, nil
	}
	// Events before the last chunk that starts before value are earlier
	// than that chunk's first event, and so before value.
	from := (low - 1) * chunk
	if state.chunk == nil || state.chunkFrom != from {
		times, err := readIntegers(ctx, e.events, from,
			min(from+chunk, e.NumEvents))
		if err != nil {
			return 0, err
		}
		state.chunkFrom, state.chunk = from, times
	}
	return from + int64(sort.Search(len(state.chunk), func(i int) bool {
		return state.chunk[i] >= value
	})), nil
}

// readBatch reads events [from, to) and keeps those in the window that
// starts at startUs. It takes the times from searched when the chunk that
// the searches read holds them.
func (e *EventChannel) readBatch(ctx context.Context, startUs int64, from,
	to int64, withWaveforms bool, searched *searchState) (EventBatch, error) {
	where := "channel " + strconv.Itoa(e.Index)
	times := searched.eventTimes(from, to)
	var err error
	if times == nil {
		if times, err = readIntegers(ctx, e.events, from,
			to); err != nil {
			return EventBatch{}, err
		}
	}
	var durations []int64
	var keep []bool
	if e.durations != nil {
		if durations, err = readIntegers(ctx, e.durations, from,
			to); err != nil {
			return EventBatch{}, err
		}
		if startUs != math.MinInt64 {
			keep = keptIntervals(times, durations, startUs)
		}
	}
	batch := EventBatch{
		TimesUs:     selectRows(times, 1, keep),
		DurationsUs: selectRows(durations, 1, keep),
	}
	if e.labels != nil {
		if batch.Labels, err = e.readLabels(ctx, where, from, to,
			keep); err != nil {
			return EventBatch{}, err
		}
	}
	if e.values != nil {
		values, err := readFloats(ctx, e.values, from, to)
		if err != nil {
			return EventBatch{}, err
		}
		batch.Values = selectRows(values, 1, keep)
	}
	if e.text != nil {
		rows, err := readBytes(ctx, e.text, from, to)
		if err != nil {
			return EventBatch{}, err
		}
		batch.Text, err = decodeText(where, selectRows(rows, e.TextWidth,
			keep), e.TextWidth, len(batch.TimesUs), eventIndexer(from, keep))
		if err != nil {
			return EventBatch{}, err
		}
	}
	if e.channels != nil {
		rows, err := readBytes(ctx, e.channels, from, to)
		if err != nil {
			return EventBatch{}, err
		}
		width := int(e.channels.Metadata().Shape[1])
		batch.Channels, err = decodeChannels(where, selectRows(rows, width,
			keep), width, e.channelCount, len(batch.TimesUs),
			eventIndexer(from, keep))
		if err != nil {
			return EventBatch{}, err
		}
	}
	if withWaveforms {
		rows, err := readFloats(ctx, e.waveforms, from, to)
		if err != nil {
			return EventBatch{}, err
		}
		batch.Waveforms = selectRows(rows, e.Waveform.Samples, keep)
	}
	return batch, nil
}

// keptIntervals marks the events that overlap a window that starts at
// startUs: the events that end after it, the point events at or after it,
// and the intervals whose end overflows int64.
func keptIntervals(times, durations []int64, startUs int64) []bool {
	keep := make([]bool, len(times))
	for i, t := range times {
		d := durations[i]
		ends := t + d
		keep[i] = ends > startUs || (d == 0 && t >= startUs) ||
			(d > 0 && ends < t)
	}
	return keep
}

// eventIndexer returns a function that maps the position of a kept event
// to its index in the channel. The events start at from, and keep marks
// those that stay, or is nil when every event stays. The function scans
// keep, so it is for error messages.
func eventIndexer(from int64, keep []bool) func(i int) int64 {
	return func(i int) int64 {
		if keep == nil {
			return from + int64(i)
		}
		for j, k := range keep {
			if k {
				if i == 0 {
					return from + int64(j)
				}
				i--
			}
		}
		return from + int64(len(keep))
	}
}

// selectRows returns the rows of a row-major array that keep marks, or all
// rows when keep is nil. A nil slice stays nil. It reuses the array.
func selectRows[T any](rows []T, width int, keep []bool) []T {
	if keep == nil || rows == nil {
		return rows
	}
	out := rows[:0]
	for i, k := range keep {
		if k {
			out = append(out, rows[i*width:(i+1)*width]...)
		}
	}
	return out
}

// readLabels reads the labels of events [from, to) that keep marks, or of
// all of them when keep is nil, and checks their range.
func (e *EventChannel) readLabels(ctx context.Context, where string, from,
	to int64, keep []bool) ([]uint16, error) {
	if e.labels.Metadata().DType != zarr.Uint16 {
		labels, err := readIntegers(ctx, e.labels, from, to)
		if err != nil {
			return nil, err
		}
		return e.checkLabels(where, selectRows(labels, 1, keep))
	}
	n, err := arrayElements(e.labels, from, to)
	if err != nil {
		return nil, err
	}
	labels := make([]uint16, n)
	if err := zarr.ReadRows(ctx, e.labels, from, to, labels); err != nil {
		return nil, nodeError(e.labels.Path(), err)
	}
	labels = selectRows(labels, 1, keep)
	if e.LabelNames != nil {
		limit := int64(len(e.LabelNames))
		for _, v := range labels {
			if int64(v) >= limit {
				return nil, e.labelRangeError(where, int64(v))
			}
		}
	}
	return labels, nil
}

// checkLabels converts labels to uint16 and checks their range.
func (e *EventChannel) checkLabels(where string, labels []int64) ([]uint16,
	error) {
	limit := int64(math.MaxUint16) + 1
	if e.LabelNames != nil {
		limit = int64(len(e.LabelNames))
	}
	out := make([]uint16, len(labels))
	for i, v := range labels {
		if v < 0 || v >= limit {
			return nil, e.labelRangeError(where, v)
		}
		out[i] = uint16(v)
	}
	return out, nil
}

// labelRangeError reports a label outside the range that the channel
// allows.
func (e *EventChannel) labelRangeError(where string, label int64) error {
	limit := int64(math.MaxUint16) + 1
	phrase := ""
	if e.LabelNames != nil {
		limit = int64(len(e.LabelNames))
		phrase = ", the length of label_names"
	}
	return invalidf("%s: labels must be at least 0 and below %d%s, got %d",
		where, limit, phrase, label)
}

// decodeText decodes rows of zero-padded UTF-8. The text of a row ends at
// its first zero byte.
func decodeText(where string, rows []byte, width, n int,
	index func(i int) int64) ([]string, error) {
	out := make([]string, n)
	for i := range out {
		row := rows[i*width : (i+1)*width]
		if end := bytes.IndexByte(row, 0); end >= 0 {
			row = row[:end]
		}
		if !utf8.Valid(row) {
			return nil, invalidf("%s: event %d text is not valid UTF-8 at "+
				"byte %d", where, index(i), invalidOffset(row))
		}
		out[i] = string(row)
	}
	return out, nil
}

// invalidOffset returns the offset of the first byte of s that is not part
// of valid UTF-8.
func invalidOffset(s []byte) int {
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size <= 1 {
			return i
		}
		i += size
	}
	return len(s)
}

// decodeChannels decodes rows of channel bitmasks. Bit k mod 8 of byte
// k/8, least significant bit first, names channel k.
func decodeChannels(where string, rows []byte, width, channelCount,
	n int, index func(i int) int64) ([][]int, error) {
	out := make([][]int, n)
	for i := range out {
		names := []int{}
		for j, b := range rows[i*width : (i+1)*width] {
			for bit := range 8 {
				if b&(1<<bit) == 0 {
					continue
				}
				k := 8*j + bit
				if k >= channelCount {
					return nil, invalidf("%s: event %d sets channel bit "+
						"%d, and the bundle has %d channels", where,
						index(i), k, channelCount)
				}
				names = append(names, k)
			}
		}
		out[i] = names
	}
	return out, nil
}
