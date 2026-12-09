package testutil

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// Float is a float64 that reads a JSON null as NaN. The manifest and the
// parity golden write NaN as null.
type Float float64

// UnmarshalJSON implements json.Unmarshaler.
func (f *Float) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*f = Float(math.NaN())
		return nil
	}
	var v float64
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	*f = Float(v)
	return nil
}

// Manifest is testdata/conformance/manifest.json.
type Manifest struct {
	SpecVersion string              `json:"spec_version"`
	Fixtures    map[string]*Fixture `json:"fixtures"`
}

// Fixture is one bundle of the manifest.
type Fixture struct {
	// Name is the key of the fixture in the manifest.
	Name string `json:"-"`

	// Path is the directory of the bundle, relative to the conformance
	// directory.
	Path string `json:"path"`

	Exercises        string          `json:"exercises"`
	Version          string          `json:"version"`
	RecordingJSON    json.RawMessage `json:"recording_json"`
	ReaderMustReject bool            `json:"reader_must_reject"`
	ChannelCount     int             `json:"channel_count"`
	Channels         []*ManifestChannel
}

// Dir returns the absolute directory of the bundle.
func (f *Fixture) Dir(tb testing.TB) string {
	tb.Helper()
	return filepath.Join(Testdata(tb), "conformance",
		filepath.FromSlash(f.Path))
}

// ManifestChannel is one channel of a fixture. A field that the kind of the
// channel does not use keeps its zero value.
type ManifestChannel struct {
	Index int    `json:"index"`
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	ID    string `json:"id"`
	Unit  string `json:"unit"`

	// Continuous channels.
	RateHz     float64          `json:"rate_hz"`
	OffsetUs   int64            `json:"offset_us"`
	NumSamples int64            `json:"num_samples"`
	Runs       [][3]int64       `json:"runs"`
	Samples    []ManifestSample `json:"samples"`
	Levels     []ManifestLevel  `json:"levels"`

	// Event channels.
	LabelNames    []string             `json:"label_names"`
	NumLabels     int                  `json:"num_labels"`
	MaxDurationUs *int64               `json:"max_duration_us"`
	NumEvents     int                  `json:"num_events"`
	Events        []int64              `json:"events"`
	Durations     []int64              `json:"durations"`
	Labels        []uint16             `json:"labels"`
	Values        []Float              `json:"values"`
	TextWidth     int                  `json:"text_width"`
	Text          []string             `json:"text"`
	ChannelBytes  int                  `json:"channel_bytes"`
	ChannelBits   [][]int              `json:"channels"`
	Waveform      *ManifestWaveform    `json:"waveform"`
	Columns       []string             `json:"columns"`
	CountLevels   []ManifestCountLevel `json:"count_levels"`
}

// ManifestSample is the value of one raw sample.
type ManifestSample struct {
	Index int64 `json:"index"`
	Value Float `json:"value"`
}

// ManifestLevel is one level of a continuous channel.
type ManifestLevel struct {
	Level         int                 `json:"level"`
	SamplesPerBin int64               `json:"samples_per_bin"`
	PeriodUs      float64             `json:"period_us"`
	Bins          int64               `json:"bins"`
	Members       []string            `json:"members"`
	BinValues     []ManifestBinValues `json:"bin_values"`
}

// ManifestBinValues holds the statistics of one bin. Mean and Var are nil
// when the level does not hold them.
type ManifestBinValues struct {
	Index int64  `json:"index"`
	Count int64  `json:"count"`
	Min   Float  `json:"min"`
	Max   Float  `json:"max"`
	Mean  *Float `json:"mean"`
	Var   *Float `json:"var"`
}

// ManifestWaveform describes the waveform arrays of an event channel.
type ManifestWaveform struct {
	Samples      int       `json:"samples"`
	PeriodUs     float64   `json:"period_us"`
	EventSample  int       `json:"event_sample"`
	Waveforms    [][]Float `json:"waveforms"`
	WaveformMean [][]Float `json:"waveform_mean"`
}

// ManifestCountLevel is one count level of an event channel.
type ManifestCountLevel struct {
	Level    int       `json:"level"`
	PeriodUs int64     `json:"period_us"`
	OffsetUs int64     `json:"offset_us"`
	Bins     int64     `json:"bins"`
	Count    [][]int64 `json:"count"`
}

// LoadManifest reads testdata/conformance/manifest.json.
func LoadManifest(tb testing.TB) *Manifest {
	tb.Helper()
	path := filepath.Join(Testdata(tb), "conformance", "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("testutil: %v", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		tb.Fatalf("testutil: parse %s: %v", path, err)
	}
	for name, f := range m.Fixtures {
		f.Name = name
	}
	return &m
}

// SortedNames returns the fixture names in ascending order.
func (m *Manifest) SortedNames() []string {
	names := make([]string, 0, len(m.Fixtures))
	for name := range m.Fixtures {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
