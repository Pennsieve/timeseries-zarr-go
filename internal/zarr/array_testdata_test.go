package zarr

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

type manifestSample struct {
	Index int64    `json:"index"`
	Value *float64 `json:"value"`
}

type manifestChannel struct {
	Index      int              `json:"index"`
	Kind       string           `json:"kind"`
	NumSamples int64            `json:"num_samples"`
	Runs       [][]int64        `json:"runs"`
	Samples    []manifestSample `json:"samples"`
	NumEvents  int64            `json:"num_events"`
	Events     []int64          `json:"events"`
	Durations  []int64          `json:"durations"`
	Labels     []uint16         `json:"labels"`
	Values     []*float64       `json:"values"`
	TextWidth  int              `json:"text_width"`
	Text       []string         `json:"text"`
	Waveform   *struct {
		Waveforms [][]*float64 `json:"waveforms"`
	} `json:"waveform"`
}

type manifestFixture struct {
	Path     string            `json:"path"`
	Reject   bool              `json:"reader_must_reject"`
	Channels []manifestChannel `json:"channels"`
}

func loadManifest(t testing.TB) map[string]manifestFixture {
	t.Helper()
	path := filepath.Join(testutil.Testdata(t), "conformance",
		"manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Fixtures map[string]manifestFixture `json:"fixtures"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	return manifest.Fixtures
}

// openTestdataArray returns the array at node path of a bundle in testdata.
func openTestdataArray(t testing.TB, reader *Reader, path string) *Array {
	t.Helper()
	data, err := reader.store.Get(context.Background(), path+"/zarr.json")
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	meta, err := ParseArrayMetadata(data)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return reader.Array(path, meta)
}

func readAll[T Element](t testing.TB, a *Array) []T {
	t.Helper()
	m := a.Metadata()
	dst := make([]T, m.Shape[0]*m.RowWidth())
	err := ReadRows(context.Background(), a, 0, m.Shape[0], dst)
	if err != nil {
		t.Fatalf("%s: %v", a.Path(), err)
	}
	return dst
}

func sameFloat(got float32, want *float64) bool {
	if want == nil {
		return math.IsNaN(float64(got))
	}
	return float64(got) == *want
}

func TestReadRowsMatchesTheManifestSamples(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "conformance")
	reader := NewReader(store.NewFileStore(dir), nil)
	checked := 0
	for name, fixture := range loadManifest(t) {
		if fixture.Reject {
			continue
		}
		for _, ch := range fixture.Channels {
			if ch.Kind != "continuous" {
				continue
			}
			node := func(leaf string) string {
				return filepath.ToSlash(filepath.Join(fixture.Path,
					strconv.Itoa(ch.Index), leaf))
			}
			raw := openTestdataArray(t, reader, node("raw"))
			if raw.Metadata().Shape[0] != ch.NumSamples {
				t.Errorf("%s: %d rows, want %d", node("raw"),
					raw.Metadata().Shape[0], ch.NumSamples)
			}
			whole := readAll[float32](t, raw)
			for _, sample := range ch.Samples {
				one := make([]float32, 1)
				if err := ReadRows(context.Background(), raw, sample.Index,
					sample.Index+1, one); err != nil {
					t.Fatalf("%s row %d: %v", name, sample.Index, err)
				}
				if !sameFloat(one[0], sample.Value) ||
					!sameFloat(whole[sample.Index], sample.Value) {
					t.Errorf("%s row %d = %v and %v, want %v", node("raw"),
						sample.Index, one[0], whole[sample.Index],
						deref(sample.Value))
				}
				checked++
			}
			if ch.Runs != nil {
				runs := openTestdataArray(t, reader, node("runs"))
				got := readAll[int64](t, runs)
				var want []int64
				for _, row := range ch.Runs {
					want = append(want, row...)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s = %v, want %v", node("runs"), got, want)
				}
			}
		}
	}
	if checked < 50 {
		t.Errorf("checked %d samples, want at least 50", checked)
	}
}

func deref(p *float64) any {
	if p == nil {
		return "NaN"
	}
	return *p
}

func TestReadRowsMatchesTheManifestEventColumns(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "conformance")
	reader := NewReader(store.NewFileStore(dir), nil)
	fixture := loadManifest(t)["events_all_columns"]
	var ch manifestChannel
	for _, c := range fixture.Channels {
		if c.Kind == "event" {
			ch = c
		}
	}
	node := func(leaf string) string {
		return fixture.Path + "/" + strconv.Itoa(ch.Index) + "/" + leaf
	}
	if got := readAll[int64](t, openTestdataArray(t, reader,
		node("events"))); !slices.Equal(got, ch.Events) {
		t.Errorf("events = %v, want %v", got, ch.Events)
	}
	if got := readAll[int64](t, openTestdataArray(t, reader,
		node("durations"))); !slices.Equal(got, ch.Durations) {
		t.Errorf("durations = %v, want %v", got, ch.Durations)
	}
	if got := readAll[uint16](t, openTestdataArray(t, reader,
		node("labels"))); !slices.Equal(got, ch.Labels) {
		t.Errorf("labels = %v, want %v", got, ch.Labels)
	}
	values := readAll[float32](t, openTestdataArray(t, reader, node("values")))
	for i, v := range values {
		if !sameFloat(v, ch.Values[i]) {
			t.Errorf("values[%d] = %v, want %v", i, v, deref(ch.Values[i]))
		}
	}
	text := readAll[uint8](t, openTestdataArray(t, reader, node("text")))
	for i, want := range ch.Text {
		row := text[i*ch.TextWidth : (i+1)*ch.TextWidth]
		if end := bytes.IndexByte(row, 0); end >= 0 {
			row = row[:end]
		}
		if string(row) != want {
			t.Errorf("text[%d] = %q, want %q", i, row, want)
		}
	}
	waveforms := readAll[float32](t, openTestdataArray(t, reader,
		node("waveforms")))
	var flat []*float64
	for _, row := range ch.Waveform.Waveforms {
		flat = append(flat, row...)
	}
	if len(waveforms) != len(flat) {
		t.Fatalf("waveforms has %d elements, want %d", len(waveforms),
			len(flat))
	}
	for i, v := range waveforms {
		if !sameFloat(v, flat[i]) {
			t.Errorf("waveforms[%d] = %v, want %v", i, v, deref(flat[i]))
		}
	}
}

func TestReadRowsReadsAnEmptyArray(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "conformance")
	counting := testutil.NewCountingStore(store.NewFileStore(dir))
	reader := NewReader(counting, nil)
	arr := openTestdataArray(t, reader, "continuous_empty/0/raw")
	counting.Reset()
	if got := readAll[float32](t, arr); len(got) != 0 {
		t.Errorf("read %d elements, want 0", len(got))
	}
	if counting.Len() != 0 {
		t.Errorf("requests %v, want none", counting.Requests())
	}
}

func TestReadRowsReadsAnEventColumnWithNoChunk(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "conformance")
	reader := NewReader(store.NewFileStore(dir), nil)
	arr := openTestdataArray(t, reader, "invalid/missing_events_chunk/1/events")
	if got := readAll[int64](t, arr); !slices.Equal(got, make([]int64, 8)) {
		t.Errorf("events = %v, want 8 zeros", got)
	}
}

func TestReadRowsAgreesAcrossSplitReadsOfTheSample(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "sample.zarr")
	reader := NewReader(store.NewFileStore(dir), nil)
	for _, path := range []string{"0/raw", "2/raw", "3/raw"} {
		arr := openTestdataArray(t, reader, path)
		whole := readAll[float32](t, arr)
		n := int64(len(whole))
		split := make([]float32, 0, n)
		for from := int64(0); from < n; from += 1000 {
			to := min(from+1000, n)
			part := make([]float32, to-from)
			if err := ReadRows(context.Background(), arr, from, to,
				part); err != nil {
				t.Fatal(err)
			}
			split = append(split, part...)
		}
		if !sameElements(split, whole) {
			t.Errorf("%s: split reads differ from a whole read", path)
		}
	}
	counting := testutil.NewCountingStore(store.NewFileStore(dir))
	cold := func() *Array {
		reader := NewReader(counting, &ReaderOptions{})
		arr := openTestdataArray(t, reader, "3/raw")
		counting.Reset()
		return arr
	}
	readAll[float32](t, cold())
	if got := counting.Requests(); len(got) != 1 || got[0].Method != "Get" {
		t.Errorf("a read of every slot sent %v, want one Get", got)
	}
	if err := ReadRows(context.Background(), cold(), 0, 100,
		make([]float32, 100)); err != nil {
		t.Fatal(err)
	}
	got := counting.Requests()
	if len(got) != 2 || got[0].Method != "GetSuffix" || got[0].N != 52 ||
		got[1].Method != "GetRange" || got[1].Off != 0 {
		t.Errorf("a read of one chunk sent %v, want a suffix of 52 bytes "+
			"and a range from 0", got)
	}
}
