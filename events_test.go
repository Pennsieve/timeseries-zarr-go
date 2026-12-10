package tszarr

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

// eventTable is every event of a read, joined.
type eventTable struct {
	times, durations []int64
	labels           []uint16
	values           []float32
	text             []string
	channels         [][]int
	batches          int
}

// readEvents reads a window and joins the batches. It checks that every
// batch is not empty and holds columns of one length.
func readEvents(t *testing.T, e *EventChannel, startUs, endUs int64,
	opts *EventReadOptions) eventTable {
	t.Helper()
	var d eventTable
	for b, err := range e.Read(context.Background(), startUs, endUs, opts) {
		if err != nil {
			t.Fatalf("Read(%d, %d) error = %v", startUs, endUs, err)
		}
		n := len(b.TimesUs)
		if n == 0 {
			t.Fatalf("batch %d is empty", d.batches)
		}
		for name, length := range map[string]int{
			"durations": len(b.DurationsUs), "labels": len(b.Labels),
			"values": len(b.Values), "text": len(b.Text),
			"channels": len(b.Channels),
		} {
			if length != 0 && length != n {
				t.Fatalf("batch %d: %s has %d entries for %d events",
					d.batches, name, length, n)
			}
		}
		if opts != nil && opts.MaxEvents > 0 && n > opts.MaxEvents {
			t.Fatalf("batch %d has %d events, above MaxEvents %d",
				d.batches, n, opts.MaxEvents)
		}
		d.times = append(d.times, b.TimesUs...)
		d.durations = append(d.durations, b.DurationsUs...)
		d.labels = append(d.labels, b.Labels...)
		d.values = append(d.values, b.Values...)
		d.text = append(d.text, b.Text...)
		d.channels = append(d.channels, b.Channels...)
		d.batches++
	}
	return d
}

// eventChannelOf returns the first event channel of a bundle directory.
func eventChannelOf(t *testing.T, dir string) *EventChannel {
	t.Helper()
	events := openDir(t, dir).Events()
	if len(events) == 0 {
		t.Fatalf("%s holds no event channel", dir)
	}
	return events[0]
}

func TestEventChannelsMatchManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if strings.HasPrefix(name, "invalid/") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			for _, want := range fixture.Channels {
				c, _ := b.Channel(want.Index)
				e, ok := c.(*EventChannel)
				if !ok {
					continue
				}
				checkEventChannel(t, e, want)
			}
		})
	}
}

func checkEventChannel(t *testing.T, e *EventChannel,
	want *testutil.ManifestChannel) {
	t.Helper()
	ctx := context.Background()
	if !slices.Equal(e.LabelNames, want.LabelNames) ||
		e.NumEvents != int64(want.NumEvents) {
		t.Errorf("channel %d: names %v with %d events, want %v with %d",
			want.Index, e.LabelNames, e.NumEvents, want.LabelNames,
			want.NumEvents)
	}
	if n, err := e.NumLabels(ctx); err != nil || n != want.NumLabels {
		t.Errorf("channel %d: NumLabels() = %d, %v, want %d", want.Index, n,
			err, want.NumLabels)
	}
	if (want.MaxDurationUs != nil && e.MaxDurationUs != *want.MaxDurationUs) ||
		(want.MaxDurationUs == nil && e.MaxDurationUs != 0) {
		t.Errorf("channel %d: MaxDurationUs = %d, want %v", want.Index,
			e.MaxDurationUs, want.MaxDurationUs)
	}
	for name, got := range map[string]bool{
		"durations": e.HasDurations, "labels": e.HasLabels,
		"values": e.HasValues, "text": e.HasText, "channels": e.HasChannels,
	} {
		if has := slices.Contains(want.Columns, name); got != has {
			t.Errorf("channel %d: column %s present = %v, want %v",
				want.Index, name, got, has)
		}
	}
	if e.HasText && e.TextWidth != want.TextWidth {
		t.Errorf("channel %d: TextWidth = %d, want %d", want.Index,
			e.TextWidth, want.TextWidth)
	}
	got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	if !slices.Equal(got.times, orNil(want.Events)) {
		t.Errorf("channel %d: times = %v, want %v", want.Index, got.times,
			want.Events)
	}
	if e.HasDurations && !slices.Equal(got.durations, want.Durations) {
		t.Errorf("channel %d: durations = %v, want %v", want.Index,
			got.durations, want.Durations)
	}
	if e.HasLabels && !slices.Equal(got.labels, orNil(want.Labels)) {
		t.Errorf("channel %d: labels = %v, want %v", want.Index, got.labels,
			want.Labels)
	}
	if e.HasValues {
		if len(got.values) != len(want.Values) {
			t.Fatalf("channel %d: %d values, want %d", want.Index,
				len(got.values), len(want.Values))
		}
		for i, v := range want.Values {
			if !sameFloat32(got.values[i], float32(v)) {
				t.Errorf("channel %d: value %d = %v, want %v", want.Index, i,
					got.values[i], v)
			}
		}
	}
	if e.HasText && !slices.Equal(got.text, orNil(want.Text)) {
		t.Errorf("channel %d: text = %q, want %q", want.Index, got.text,
			want.Text)
	}
	if e.HasChannels {
		if len(got.channels) != len(want.ChannelBits) {
			t.Fatalf("channel %d: %d channel rows, want %d", want.Index,
				len(got.channels), len(want.ChannelBits))
		}
		for i, bits := range want.ChannelBits {
			if !slices.Equal(got.channels[i], bits) {
				t.Errorf("channel %d: channels %d = %v, want %v", want.Index,
					i, got.channels[i], bits)
			}
		}
	}
}

// orNil returns s, or nil when s is empty.
func orNil[T any](s []T) []T {
	if len(s) == 0 {
		return nil
	}
	return s
}

// eachParityEvent runs fn for every event channel of every bundle of the
// golden.
func eachParityEvent(t *testing.T, fn func(t *testing.T, e *EventChannel,
	want *testutil.ParityChannel)) {
	t.Helper()
	parity := testutil.LoadParity(t)
	for _, name := range parity.SortedNames() {
		pb := parity.Bundles[name]
		b := openDir(t, pb.Dir(t))
		for _, want := range pb.Channels {
			if want.Kind != "event" {
				continue
			}
			c, ok := b.Channel(want.Index)
			e, isEvent := c.(*EventChannel)
			if !ok || !isEvent || e.ID != want.ID {
				t.Fatalf("%s: channel %d is not event channel %q", name,
					want.Index, want.ID)
			}
			t.Run(fmt.Sprintf("%s/%s", name, want.ID), func(t *testing.T) {
				fn(t, e, want)
			})
		}
	}
}

// checkRows compares a column of a golden case with the rows of a read.
func checkRows[T, W any](t *testing.T, tc *testutil.ParityCase, name string,
	rowLimit int, got []T, same func(T, W) bool) {
	t.Helper()
	head := testutil.Column[W](t, tc, name, false)
	tail := testutil.Column[W](t, tc, name, true)
	wantHead, wantTail := len(got), 0
	if len(got) > rowLimit {
		wantHead, wantTail = rowLimit/2, rowLimit/2
	}
	if len(head) != wantHead || len(tail) != wantTail {
		t.Errorf("%s: golden %s has %d head and %d tail rows, want %d and "+
			"%d", tc.ID, name, len(head), len(tail), wantHead, wantTail)
		return
	}
	for i, w := range head {
		if !same(got[i], w) {
			t.Errorf("%s: %s[%d] = %v, want %v", tc.ID, name, i, got[i], w)
			return
		}
	}
	for i, w := range tail {
		if j := len(got) - len(tail) + i; !same(got[j], w) {
			t.Errorf("%s: %s[%d] = %v, want %v", tc.ID, name, j, got[j], w)
			return
		}
	}
}

func TestEventReadMatchesParity(t *testing.T) {
	rowLimit := testutil.LoadParity(t).RowLimit
	eachParityEvent(t, func(t *testing.T, e *EventChannel,
		want *testutil.ParityChannel) {
		for _, tc := range want.Cases {
			if !strings.HasPrefix(tc.ID, "events/") {
				continue
			}
			for _, limit := range []int{0, 997} {
				d := readEvents(t, e, tc.StartUs, tc.EndUs,
					&EventReadOptions{MaxEvents: limit})
				if int64(len(d.times)) != tc.Len {
					t.Errorf("%s: read %d events, want %d", tc.ID,
						len(d.times), tc.Len)
					continue
				}
				checkRows(t, tc, "time_us", rowLimit, d.times,
					func(a, b int64) bool { return a == b })
				checkOptional(t, tc, "duration_us", rowLimit, d.durations,
					e.HasDurations, func(a, b int64) bool { return a == b })
				checkOptional(t, tc, "label", rowLimit, d.labels,
					e.HasLabels, func(a uint16, b int64) bool {
						return int64(a) == b
					})
				checkOptional(t, tc, "value", rowLimit, d.values,
					e.HasValues, func(a float32, b testutil.Float) bool {
						return sameFloat32(a, float32(b))
					})
				checkOptional(t, tc, "text", rowLimit, d.text, e.HasText,
					func(a, b string) bool { return a == b })
				checkOptional(t, tc, "channel_indices", rowLimit, d.channels,
					e.HasChannels, func(a, b []int) bool {
						return slices.Equal(a, b)
					})
			}
		}
	})
}

// checkOptional is checkRows for a column that the channel may lack. The
// golden has the column exactly when the channel holds it.
func checkOptional[T any, W any](t *testing.T, tc *testutil.ParityCase,
	name string, rowLimit int, got []T, held bool, same func(T, W) bool) {
	t.Helper()
	if _, ok := tc.Rows[name]; ok != held {
		t.Errorf("%s: golden has %s = %v, channel holds it = %v", tc.ID,
			name, ok, held)
		return
	}
	if held {
		checkRows(t, tc, name, rowLimit, got, same)
	}
}

// windowBoundaries returns the times around which the windows of a test
// start and end.
func windowBoundaries(times, durations []int64) []int64 {
	bounds := []int64{math.MinInt64, math.MaxInt64, -1 << 40, 1 << 40}
	for i, t := range times {
		for _, v := range []int64{t, t + durations[i]} {
			bounds = append(bounds, v-1, v, v+1)
		}
	}
	slices.Sort(bounds)
	return slices.Compact(bounds)
}

// eventsInWindow returns the indices of the events that overlap a window,
// by the rule of the specification.
func eventsInWindow(times, durations []int64, start, end int64) []int {
	var out []int
	if end < start {
		return nil
	}
	for i, t := range times {
		if d := durations[i]; d == 0 {
			if t >= start && t < end {
				out = append(out, i)
			}
		} else if t < end && t+d > start {
			out = append(out, i)
		}
	}
	return out
}

func TestEventReadWindows(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	fixture := manifest.Fixtures["events_all_columns"]
	want := fixture.Channels[9]
	e := openDir(t, fixture.Dir(t)).Events()[0]
	bounds := windowBoundaries(want.Events, want.Durations)
	for i := 0; i < len(bounds); i += 2 {
		for j := i; j < len(bounds); j += 3 {
			start, end := bounds[i], bounds[j]
			for _, window := range [][2]int64{{start, end}, {end, start}} {
				got := readEvents(t, e, window[0], window[1], nil)
				var wantValues []float32
				for _, k := range eventsInWindow(want.Events, want.Durations,
					window[0], window[1]) {
					wantValues = append(wantValues, float32(want.Values[k]))
				}
				if !slices.Equal(got.values, wantValues) {
					t.Fatalf("window [%d, %d) gave values %v, want %v",
						window[0], window[1], got.values, wantValues)
				}
			}
		}
	}
}

func TestEventReadBatches(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	whole := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	if whole.batches != 1 || len(whole.times) != 24 {
		t.Fatalf("default read: %d batches of %d events, want 1 of 24",
			whole.batches, len(whole.times))
	}
	for _, limit := range []int{1, 5, 24, 100} {
		d := readEvents(t, e, math.MinInt64, math.MaxInt64,
			&EventReadOptions{MaxEvents: limit})
		if want := (24 + limit - 1) / limit; d.batches != want {
			t.Errorf("MaxEvents %d: %d batches, want %d", limit, d.batches,
				want)
		}
		if !slices.Equal(d.times, whole.times) ||
			!slices.Equal(d.text, whole.text) ||
			!slices.Equal(d.labels, whole.labels) {
			t.Errorf("MaxEvents %d: the joined batches differ from one read",
				limit)
		}
	}
	for _, limit := range []int{0, -1} {
		d := readEvents(t, e, math.MinInt64, math.MaxInt64,
			&EventReadOptions{MaxEvents: limit})
		if d.batches != 1 {
			t.Errorf("MaxEvents %d: %d batches, want 1", limit, d.batches)
		}
	}
}

func TestEventReadSplitsBatchesOfWideText(t *testing.T) {
	const width = maxReadElements / 2
	data := eventData{
		times:     []int64{10, 20, 30, 40, 50, 60},
		textWidth: 8,
		text:      [][]byte{{}, {}, {}, {}, {}, {}},
		chunk:     2,
	}
	s := eventBundle(t, data)
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		text := testutil.Metadata(t, doc)["9/text"].(map[string]any)
		text["shape"] = []any{6, width}
		text["chunk_grid"].(map[string]any)["configuration"] =
			map[string]any{"chunk_shape": []any{2, width}}
	})
	for k := range 3 {
		s.Delete(fmt.Sprintf("9/text/c/%d/0", k))
	}
	e := openEvents(t, s, nil)
	got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	if got.batches != 3 || len(got.times) != 6 || len(got.text) != 6 {
		t.Errorf("%d batches with %d events and %d texts, want 3 batches "+
			"with 6 of each", got.batches, len(got.times), len(got.text))
	}
}

func TestEventReadOfAnEmptyChannel(t *testing.T) {
	e := eventChannelOf(t, testutil.Testdata(t)+"/conformance/events_empty")
	for _, w := range [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 100}} {
		if d := readEvents(t, e, w[0], w[1], nil); d.batches != 0 {
			t.Errorf("window %v: %d batches, want 0", w, d.batches)
		}
	}
}

// eventData describes the arrays of the event channel that eventBundle
// writes. A nil column is absent.
type eventData struct {
	times       []int64
	durations   []int64
	labels      []uint16
	values      []float32
	text        [][]byte
	textWidth   int
	channels    [][]byte
	labelNames  []string
	maxDuration *int64
	chunk       int

	// snippets is the number of samples in a waveform row. waveforms holds
	// one row per event and mean holds one row per entry of meanRows.
	snippets  int
	waveforms []float32
	mean      []float32
	meanRows  int
}

// eventBundle returns a bundle of 10 channels whose last channel is the
// event channel that data describes. Its arrays hold uncompressed chunks of
// data.chunk events.
func eventBundle(t *testing.T, data eventData) *testutil.MemStore {
	t.Helper()
	s := fixtureStore(t, "events_all_columns")
	if data.chunk == 0 {
		data.chunk = 1024
	}
	n := len(data.times)
	put := func(meta map[string]any, name, dtype string, rows, width int,
		raw []byte, attrs map[string]any) {
		size := map[string]int{"int64": 8, "uint16": 2, "float32": 4,
			"uint8": 1}[dtype]
		shape, chunk := []any{rows}, []any{data.chunk}
		rowBytes := size
		if width > 0 {
			shape, chunk = append(shape, width), append(chunk, width)
			rowBytes *= width
		}
		meta["9/"+name] = map[string]any{
			"zarr_format": 3, "node_type": "array", "shape": shape,
			"data_type": dtype, "fill_value": 0,
			"chunk_grid": map[string]any{"name": "regular",
				"configuration": map[string]any{"chunk_shape": chunk}},
			"chunk_key_encoding": map[string]any{"name": "default",
				"configuration": map[string]any{"separator": "/"}},
			"codecs": []any{map[string]any{"name": "bytes",
				"configuration": map[string]any{"endian": "little"}}},
			"attributes": attrs,
		}
		for k := 0; k*data.chunk < rows; k++ {
			part := make([]byte, data.chunk*rowBytes)
			copy(part, raw[min(len(raw), k*data.chunk*rowBytes):])
			key := fmt.Sprintf("9/%s/c/%d", name, k)
			if width > 0 {
				key += "/0"
			}
			s.Set(key, part)
		}
	}
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		meta := testutil.Metadata(t, doc)
		for key := range meta {
			if strings.HasPrefix(key, "9/") {
				delete(meta, key)
			}
		}
		tsz := testutil.Node(t, doc, "9")["attributes"].(map[string]any)
		tsz = tsz["tsz"].(map[string]any)
		delete(tsz, "label_names")
		delete(tsz, "max_duration_us")
		if data.labelNames != nil {
			tsz["label_names"] = data.labelNames
		}
		if data.maxDuration != nil {
			tsz["max_duration_us"] = *data.maxDuration
		}
		none := map[string]any{}
		put(meta, "events", "int64", n, 0, littleEndian(data.times,
			func(b []byte, v int64) []byte {
				return binary.LittleEndian.AppendUint64(b, uint64(v))
			}), none)
		if data.durations != nil {
			put(meta, "durations", "int64", n, 0, littleEndian(
				data.durations, func(b []byte, v int64) []byte {
					return binary.LittleEndian.AppendUint64(b, uint64(v))
				}), none)
		}
		if data.labels != nil {
			put(meta, "labels", "uint16", n, 0, littleEndian(data.labels,
				func(b []byte, v uint16) []byte {
					return binary.LittleEndian.AppendUint16(b, v)
				}), none)
		}
		if data.values != nil {
			put(meta, "values", "float32", n, 0, littleEndian(data.values,
				littleEndianFloat), none)
		}
		if data.text != nil {
			put(meta, "text", "uint8", n, data.textWidth,
				padRows(data.text, data.textWidth), none)
		}
		if data.channels != nil {
			put(meta, "channels", "uint8", n, 2, padRows(data.channels, 2),
				none)
		}
		timing := map[string]any{"tsz": map[string]any{
			"period_us": 25, "event_sample": 1}}
		if data.waveforms != nil {
			put(meta, "waveforms", "float32", n, data.snippets,
				littleEndian(data.waveforms, littleEndianFloat), timing)
		}
		if data.mean != nil {
			put(meta, "waveform_mean", "float32", data.meanRows,
				data.snippets, littleEndian(data.mean, littleEndianFloat),
				timing)
		}
	})
	return s
}

func littleEndianFloat(b []byte, v float32) []byte {
	return binary.LittleEndian.AppendUint32(b, math.Float32bits(v))
}

func littleEndian[T any](values []T, add func([]byte, T) []byte) []byte {
	var out []byte
	for _, v := range values {
		out = add(out, v)
	}
	return out
}

func padRows(rows [][]byte, width int) []byte {
	var out []byte
	for _, row := range rows {
		padded := make([]byte, width)
		copy(padded, row)
		out = append(out, padded...)
	}
	return out
}

func openEvents(t *testing.T, s store.Store, opts *Options) *EventChannel {
	t.Helper()
	b, err := Open(context.Background(), s, opts)
	if err != nil {
		t.Fatal(err)
	}
	return b.Events()[0]
}

func TestEventReadDecodesColumns(t *testing.T) {
	data := eventData{
		times:     []int64{10, 20, 30, 40, 50, 60},
		labels:    []uint16{0, 1, 2, 0, 1, 2},
		textWidth: 8,
		text: [][]byte{
			[]byte(""), []byte("ab\x00cd"), []byte("12345678"),
			[]byte("caf\u00e9"), []byte("\u6e2c\u8a66"),
			[]byte("\U0001F600 ok"),
		},
		channels: [][]byte{{0, 0}, {1, 0}, {0b10000001, 0b11}, {0, 2},
			{0b00000100, 0}, {0xff, 0}},
		labelNames: []string{"a", "b", "c"},
		chunk:      4,
	}
	e := openEvents(t, eventBundle(t, data), nil)
	got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	wantText := []string{"", "ab", "12345678", "caf\u00e9", "\u6e2c\u8a66",
		"\U0001F600 ok"}
	if !slices.Equal(got.text, wantText) {
		t.Errorf("text = %q, want %q", got.text, wantText)
	}
	wantChannels := [][]int{{}, {0}, {0, 7, 8, 9}, {9}, {2},
		{0, 1, 2, 3, 4, 5, 6, 7}}
	if len(got.channels) != len(wantChannels) {
		t.Fatalf("channels = %v, want %v", got.channels, wantChannels)
	}
	for i, want := range wantChannels {
		if !slices.Equal(got.channels[i], want) || got.channels[i] == nil {
			t.Errorf("channels[%d] = %#v, want %#v", i, got.channels[i], want)
		}
	}
	if !slices.Equal(got.labels, data.labels) ||
		!slices.Equal(got.times, data.times) {
		t.Errorf("times %v labels %v, want %v %v", got.times, got.labels,
			data.times, data.labels)
	}
}

func TestEventReadReportsInvalidData(t *testing.T) {
	base := func() eventData {
		return eventData{
			times:     []int64{10, 20, 30, 40},
			labels:    []uint16{0, 1, 0, 1},
			textWidth: 4,
			text: [][]byte{[]byte("a"), []byte("b"), []byte("c"),
				[]byte("d")},
			channels:   [][]byte{{1, 0}, {1, 0}, {1, 0}, {1, 0}},
			labelNames: []string{"x", "y"},
			chunk:      2,
		}
	}
	tests := []struct {
		name       string
		edit       func(d *eventData)
		start, end int64
		want       string
	}{
		{"label at the length of label_names", func(d *eventData) {
			d.labels[2] = 2
		}, 0, 100, "labels must be at least 0 and below 2"},
		{"text that is not UTF-8", func(d *eventData) {
			d.text[1] = []byte{'a', 0xff}
		}, 0, 100, "event 1 text is not valid UTF-8 at byte 1"},
		{"text cut inside a character", func(d *eventData) {
			d.text[3] = []byte("\u6e2c")[:2]
		}, 0, 100, "event 3 text is not valid UTF-8 at byte 0"},
		{"channel bit past the last channel", func(d *eventData) {
			d.channels[2] = []byte{0, 0b100}
		}, 0, 100, "event 2 sets channel bit 10, and the bundle has 10"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := base()
			tc.edit(&d)
			e := openEvents(t, eventBundle(t, d), nil)
			var got error
			for _, err := range e.Read(context.Background(), tc.start,
				tc.end, nil) {
				if err != nil {
					got = err
				}
			}
			if !errors.Is(got, ErrInvalidBundle) ||
				!strings.Contains(got.Error(), tc.want) {
				t.Errorf("error = %v, want ErrInvalidBundle with %q", got,
					tc.want)
			}
			// The same bad row outside the window is not read as data.
			for _, err := range e.Read(context.Background(), 41, 100, nil) {
				t.Errorf("window past every event: %v", err)
			}
		})
	}
	for _, tc := range []struct {
		name string
		edit func(d *eventData)
		want string
	}{
		{"text", func(d *eventData) { d.text[2] = []byte{0xff} },
			"event 2 text is not valid UTF-8"},
		{"channel bit", func(d *eventData) {
			d.channels[3] = []byte{0, 0b100}
		}, "event 3 sets channel bit 10"},
	} {
		t.Run("bad "+tc.name+" after dropped events", func(t *testing.T) {
			d := base()
			long := int64(100)
			d.durations = []int64{0, 0, 0, 0}
			d.maxDuration = &long
			tc.edit(&d)
			e := openEvents(t, eventBundle(t, d), nil)
			var got error
			for _, err := range e.Read(context.Background(), 15, 100, nil) {
				if err != nil {
					got = err
				}
			}
			if got == nil || !strings.Contains(got.Error(), tc.want) {
				t.Errorf("error = %v, want %q", got, tc.want)
			}
		})
	}
	t.Run("bad row outside the window", func(t *testing.T) {
		d := base()
		d.text[0] = []byte{0xff}
		e := openEvents(t, eventBundle(t, d), nil)
		got := readEvents(t, e, 20, 100, nil)
		if len(got.times) != 3 {
			t.Errorf("read %d events, want 3", len(got.times))
		}
	})
}

func TestEventReadSearchesChunksOfLargeChannels(t *testing.T) {
	const n = 40_000
	times := make([]int64, n)
	durations := make([]int64, n)
	for i := range times {
		times[i] = int64(i) * 10
	}
	durations[12_345] = 500
	max := int64(1000)
	mem := eventBundle(t, eventData{times: times, durations: durations,
		maxDuration: &max, chunk: 500})
	counting := testutil.NewCountingStore(mem)
	e := openEvents(t, counting, nil)
	counting.Reset()
	got := readEvents(t, e, 123_450, 123_500, nil)
	if want := []int64{123_450, 123_460, 123_470, 123_480,
		123_490}; !slices.Equal(got.times, want) {
		t.Fatalf("times = %v, want %v", got.times, want)
	}
	got = readEvents(t, e, 123_900, 123_920, nil)
	if want := []int64{123_450, 123_900, 123_910}; !slices.Equal(got.times,
		want) {
		t.Fatalf("times = %v, want %v", got.times, want)
	}
	if got := counting.Len(); got > 20 {
		t.Errorf("a window of 5 events in %d chunks sent %d requests: %v",
			n/500, got, counting.Requests())
	}
}

func TestEventReadSharesSearchProbesWithoutAChunkCache(t *testing.T) {
	const n = 40_000
	times := make([]int64, n)
	for i := range times {
		times[i] = int64(i) * 10
	}
	mem := eventBundle(t, eventData{times: times, chunk: 500})
	counting := testutil.NewCountingStore(mem)
	e := openEvents(t, counting, &Options{CacheBytes: -1})
	counting.Reset()
	got := readEvents(t, e, 123_450, 123_500, nil)
	if want := []int64{123_450, 123_460, 123_470, 123_480,
		123_490}; !slices.Equal(got.times, want) {
		t.Fatalf("times = %v, want %v", got.times, want)
	}
	// Without the shared probes, this window sends 17 requests.
	if got := counting.Len(); got > 10 {
		t.Errorf("a window of 5 events sent %d requests: %v", got,
			counting.Requests())
	}
}

func TestEventReadSearchesAcrossChunkBoundaries(t *testing.T) {
	// Runs of 7 equal times straddle the chunk boundaries at multiples of
	// 500, and the last chunk is short.
	times := make([]int64, 2_300)
	for i := range times {
		times[i] = int64(i/7) * 10
	}
	mem := eventBundle(t, eventData{times: times, chunk: 500})
	for _, cache := range []int64{-1, 0} {
		e := openEvents(t, mem, &Options{CacheBytes: cache})
		last := times[len(times)-1]
		for start := int64(-20); start <= last+20; start += 10 {
			for _, width := range []int64{10, 30, 5000} {
				var want []int64
				for _, v := range times {
					if v >= start && v < start+width {
						want = append(want, v)
					}
				}
				got := readEvents(t, e, start, start+width, nil)
				if !slices.Equal(got.times, want) {
					t.Fatalf("cache %d: window [%d, %d): got %d events, "+
						"want %d", cache, start, start+width,
						len(got.times), len(want))
				}
			}
		}
	}
}

func TestEventReadRemembersSearchProbesAcrossReads(t *testing.T) {
	const n = 40_000
	times := make([]int64, n)
	for i := range times {
		times[i] = int64(i) * 10
	}
	mem := eventBundle(t, eventData{times: times, chunk: 500})
	counting := testutil.NewCountingStore(mem)
	e := openEvents(t, counting, &Options{CacheBytes: -1})
	counting.Reset()
	readEvents(t, e, 123_450, 123_500, nil)
	first := counting.Len()
	counting.Reset()
	got := readEvents(t, e, 123_450, 123_500, nil)
	if want := []int64{123_450, 123_460, 123_470, 123_480,
		123_490}; !slices.Equal(got.times, want) {
		t.Fatalf("times = %v, want %v", got.times, want)
	}
	// The second read finds every probe in memory, and the one chunk of
	// the window serves both searches and the batch.
	if second := counting.Len(); second != 1 || first <= second {
		t.Errorf("the first read sent %d requests and the second %d: %v",
			first, second, counting.Requests())
	}
	counting.Reset()
	got = readEvents(t, e, 301_000, 301_030, nil)
	if want := []int64{301_000, 301_010, 301_020}; !slices.Equal(got.times,
		want) {
		t.Fatalf("times = %v, want %v", got.times, want)
	}
}

func TestEventReadWithoutMaxDurationStartsAtTheFirstEvent(t *testing.T) {
	data := eventData{
		times:     []int64{0, 100, 200},
		durations: []int64{1000, 0, 0},
	}
	e := openEvents(t, eventBundle(t, data), nil)
	got := readEvents(t, e, 500, 600, nil)
	if !slices.Equal(got.times, []int64{0}) {
		t.Errorf("times = %v, want the interval that starts at 0", got.times)
	}
}

func TestEventReadBounds(t *testing.T) {
	data := eventData{times: []int64{-5, 0, 5, 5, 10}}
	e := openEvents(t, eventBundle(t, data), nil)
	tests := []struct {
		name       string
		start, end int64
		want       []int64
	}{
		{"whole", math.MinInt64, math.MaxInt64, []int64{-5, 0, 5, 5, 10}},
		{"equal times", 5, 6, []int64{5, 5}},
		{"end excluded", 0, 5, []int64{0}},
		{"start included", 0, 11, []int64{0, 5, 5, 10}},
		{"empty window", 5, 5, nil},
		{"reversed window", 10, 0, nil},
		{"before all", -100, -6, nil},
		{"after all", 11, 100, nil},
		{"open start", math.MinInt64, 1, []int64{-5, 0}},
		{"open end", 5, math.MaxInt64, []int64{5, 5, 10}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := readEvents(t, e, tc.start, tc.end, nil)
			if !slices.Equal(got.times, tc.want) {
				t.Errorf("Read(%d, %d) = %v, want %v", tc.start, tc.end,
					got.times, tc.want)
			}
		})
	}
}

func TestEventNumLabels(t *testing.T) {
	tests := []struct {
		name string
		data eventData
		want int
	}{
		{"label names", eventData{times: []int64{1, 2},
			labels: []uint16{0, 0}, labelNames: []string{"a", "b", "c"}}, 3},
		{"largest label", eventData{times: []int64{1, 2, 3},
			labels: []uint16{0, 6, 2}}, 7},
		{"labels without events", eventData{labels: []uint16{}}, 1},
		{"no labels", eventData{times: []int64{1}}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := openEvents(t, eventBundle(t, tc.data), nil)
			for range 2 {
				n, err := e.NumLabels(context.Background())
				if err != nil || n != tc.want {
					t.Errorf("NumLabels() = %d, %v, want %d", n, err, tc.want)
				}
			}
		})
	}
}

func TestOpenRejectsBrokenEventChannels(t *testing.T) {
	tszOf := func(t *testing.T, d map[string]any) map[string]any {
		attrs := testutil.Node(t, d, "9")["attributes"].(map[string]any)
		return attrs["tsz"].(map[string]any)
	}
	tests := []struct {
		name string
		edit func(t *testing.T, d map[string]any)
	}{
		{"missing events", func(t *testing.T, d map[string]any) {
			delete(testutil.Metadata(t, d), "9/events")
		}},
		{"events of floats", func(t *testing.T, d map[string]any) {
			node := testutil.Node(t, d, "9/events")
			node["data_type"] = "float32"
			node["fill_value"] = "NaN"
		}},
		{"events of rank 2", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "9/events")["shape"] = []any{24, 1}
		}},
		{"durations of the wrong length", func(t *testing.T,
			d map[string]any) {
			testutil.Node(t, d, "9/durations")["shape"] = []any{23}
		}},
		{"values of integers", func(t *testing.T, d map[string]any) {
			node := testutil.Node(t, d, "9/values")
			node["data_type"] = "int64"
			node["fill_value"] = 0
		}},
		{"text of rank 1", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "9/text")["shape"] = []any{24}
		}},
		{"channels of the wrong width", func(t *testing.T,
			d map[string]any) {
			testutil.Node(t, d, "9/channels")["shape"] = []any{24, 3}
		}},
		{"empty label_names", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["label_names"] = []any{}
		}},
		{"label_names with a number", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["label_names"] = []any{"a", 1}
		}},
		{"negative max_duration_us", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["max_duration_us"] = -1
		}},
		{"max_duration_us past the time limit", func(t *testing.T,
			d map[string]any) {
			tszOf(t, d)["max_duration_us"] = int64(9007199254740992)
		}},
		{"unit that is not a string", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["unit"] = 5
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureStore(t, "events_all_columns")
			s.EditJSON(t, "zarr.json", func(doc map[string]any) {
				tc.edit(t, doc)
			})
			_, err := Open(context.Background(), s, nil)
			if !errors.Is(err, ErrInvalidBundle) {
				t.Fatalf("Open() error = %v, want ErrInvalidBundle", err)
			}
		})
	}
}

func TestEventReadAcceptsTheReadableInvalidFixtures(t *testing.T) {
	t.Run("missing events chunk reads as zeros", func(t *testing.T) {
		e := eventChannelOf(t,
			testutil.Testdata(t)+"/conformance/invalid/missing_events_chunk")
		got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
		if len(got.times) != 8 || slices.Max(got.times) != 0 {
			t.Errorf("times = %v, want 8 zeros", got.times)
		}
	})
	t.Run("time past the limit", func(t *testing.T) {
		e := eventChannelOf(t,
			testutil.Testdata(t)+"/conformance/invalid/event_time_past_limit")
		got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
		if len(got.times) == 0 || slices.Max(got.times) != 1<<53 {
			t.Errorf("times = %v, want one at 2^53", got.times)
		}
	})
}

func TestEventReadStops(t *testing.T) {
	data := eventData{times: make([]int64, 3000), chunk: 100}
	for i := range data.times {
		data.times[i] = int64(i)
	}
	t.Run("early break leaves no goroutine", func(t *testing.T) {
		e := openEvents(t, eventBundle(t, data), nil)
		for range e.Read(context.Background(), 0, 10, nil) {
		}
		before := runtime.NumGoroutine()
		for b, err := range e.Read(context.Background(), math.MinInt64,
			math.MaxInt64, &EventReadOptions{MaxEvents: 100}) {
			if err != nil {
				t.Fatal(err)
			}
			_ = b
			break
		}
		waitForGoroutines(t, before)
	})
	t.Run("canceled context", func(t *testing.T) {
		e := openEvents(t, eventBundle(t, data), nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var errs []error
		for _, err := range e.Read(ctx, 0, 100, nil) {
			errs = append(errs, err)
		}
		if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
			t.Errorf("errors = %v, want one context.Canceled", errs)
		}
	})
	t.Run("store failure in a later batch", func(t *testing.T) {
		s := &selective{Store: eventBundle(t, data),
			fail: map[string]error{"9/events/c/20": store.ErrForbidden}}
		e := openEvents(t, s, &Options{CacheBytes: -1})
		batches, failures := 0, 0
		for _, err := range e.Read(context.Background(), 1000, 3000,
			&EventReadOptions{MaxEvents: 500}) {
			if err != nil {
				failures++
				if !errors.Is(err, store.ErrForbidden) {
					t.Errorf("error = %v, want ErrForbidden", err)
				}
				continue
			}
			if failures > 0 {
				t.Error("a batch followed the error")
			}
			batches++
		}
		if failures != 1 {
			t.Errorf("got %d batches and %d errors, want 1 error", batches,
				failures)
		}
	})
}

func TestEventReadOwnsItsSlices(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	for b := range e.Read(context.Background(), math.MinInt64,
		math.MaxInt64, nil) {
		for i := range b.TimesUs {
			b.TimesUs[i], b.Values[i], b.Text[i] = -1, -1, "x"
			b.Channels[i] = nil
		}
	}
	got := readEvents(t, e, math.MinInt64, math.MaxInt64, nil)
	if got.times[0] == -1 || got.values[0] == -1 || got.text[1] == "x" ||
		got.channels[1] == nil {
		t.Error("changing a yielded slice changed a later read")
	}
}

func TestEventReadConcurrently(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	done := make(chan []int64, 6)
	for range 6 {
		go func() {
			var times []int64
			for b, err := range e.Read(context.Background(), math.MinInt64,
				math.MaxInt64, &EventReadOptions{MaxEvents: 5}) {
				if err != nil {
					t.Error(err)
					break
				}
				times = append(times, b.TimesUs...)
			}
			done <- times
		}()
	}
	for range 6 {
		if got := <-done; len(got) != 24 {
			t.Errorf("read %d events, want 24", len(got))
		}
	}
}

func TestEventIndexer(t *testing.T) {
	keep := []bool{false, true, false, false, true, true}
	for i, want := range []int64{101, 104, 105} {
		if got := eventIndexer(100, keep)(i); got != want {
			t.Errorf("kept event %d has index %d, want %d", i, got, want)
		}
	}
	for i := range 4 {
		if got := eventIndexer(100, nil)(i); got != int64(100+i) {
			t.Errorf("event %d without keep has index %d", i, got)
		}
	}
}

func TestTimeRangeMatchesManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if strings.HasPrefix(name, "invalid/") {
			continue
		}
		b := openDir(t, fixture.Dir(t))
		for _, want := range fixture.Channels {
			c, _ := b.Channel(want.Index)
			e, ok := c.(*EventChannel)
			if !ok {
				continue
			}
			var wantFirst, wantLast int64
			if n := len(want.Events); n > 0 {
				wantFirst, wantLast = want.Events[0], want.Events[n-1]
			}
			first, last, err := e.TimeRangeUs(context.Background())
			if err != nil || first != wantFirst || last != wantLast {
				t.Errorf("%s channel %d: TimeRangeUs() = %d, %d, %v, want "+
					"%d, %d", name, want.Index, first, last, err, wantFirst,
					wantLast)
			}
		}
	}
}

func TestTimeRangeMatchesParity(t *testing.T) {
	eachParityEvent(t, func(t *testing.T, e *EventChannel,
		want *testutil.ParityChannel) {
		var whole *testutil.ParityCase
		for _, tc := range want.Cases {
			if tc.ID == "events/whole" {
				whole = tc
			}
		}
		if whole == nil || whole.Len != e.NumEvents {
			t.Fatalf("golden has no case that reads all %d events",
				e.NumEvents)
		}
		times := testutil.Column[int64](t, whole, "time_us", false)
		if tail := testutil.Column[int64](t, whole, "time_us",
			true); len(tail) > 0 {
			times = append(times, tail...)
		}
		var wantFirst, wantLast int64
		if len(times) > 0 {
			wantFirst, wantLast = times[0], times[len(times)-1]
		}
		first, last, err := e.TimeRangeUs(context.Background())
		if err != nil || first != wantFirst || last != wantLast {
			t.Errorf("TimeRangeUs() = %d, %d, %v, want %d, %d", first, last,
				err, wantFirst, wantLast)
		}
	})
}

func TestTimeRangeOfAnEmptyChannel(t *testing.T) {
	e := eventChannelOf(t, testutil.Testdata(t)+"/conformance/events_empty")
	first, last, err := e.TimeRangeUs(context.Background())
	if first != 0 || last != 0 || err != nil {
		t.Errorf("TimeRangeUs() = %d, %d, %v, want 0, 0, nil", first, last,
			err)
	}
}

func TestTimeRangeReadsTwoChunksOnce(t *testing.T) {
	for _, opts := range []*Options{nil, {CacheBytes: -1}} {
		counting := testutil.NewCountingStore(
			testutil.CopyDir(t, testutil.Testdata(t)+"/sample.zarr"))
		b, err := Open(context.Background(), counting, opts)
		if err != nil {
			t.Fatal(err)
		}
		for _, index := range []int{4, 5} {
			c, _ := b.Channel(index)
			e := c.(*EventChannel)
			prefix := strconv.Itoa(index) + "/events/"
			counting.Reset()
			if _, _, err := e.TimeRangeUs(context.Background()); err != nil {
				t.Fatal(err)
			}
			chunkReads := 0
			for _, r := range counting.Requests() {
				if !strings.HasPrefix(r.Key, prefix) {
					t.Errorf("channel %d: TimeRangeUs() sent %v", index, r)
				}
				if r.Method != "GetSuffix" {
					chunkReads++
				}
			}
			if chunkReads < 1 || chunkReads > 2 {
				t.Errorf("channel %d: TimeRangeUs() read %d chunks, want 1 "+
					"or 2: %v", index, chunkReads, counting.Requests())
			}
			counting.Reset()
			if _, _, err := e.TimeRangeUs(context.Background()); err != nil {
				t.Fatal(err)
			}
			if counting.Len() != 0 {
				t.Errorf("channel %d: a repeated TimeRangeUs() sent %v",
					index, counting.Requests())
			}
		}
	}
}

func TestTimeRangeHonorsContext(t *testing.T) {
	e := eventChannelOf(t,
		testutil.Testdata(t)+"/conformance/events_all_columns")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := e.TimeRangeUs(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("TimeRangeUs() error = %v, want context.Canceled", err)
	}
	if e.timeRange.Load() != nil {
		t.Error("a canceled TimeRangeUs() cached a time range")
	}
	if _, _, err := e.TimeRangeUs(context.Background()); err != nil {
		t.Errorf("TimeRangeUs() after a canceled call: %v", err)
	}
}
