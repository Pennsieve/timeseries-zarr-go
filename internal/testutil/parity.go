package testutil

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// Parity is testdata/parity.json: the reads of the Python reader over
// every fixture and the sample bundle.
type Parity struct {
	Seed     int64                    `json:"seed"`
	RowLimit int                      `json:"row_limit"`
	Bundles  map[string]*ParityBundle `json:"bundles"`
}

// ParityBundle is one bundle of the golden.
type ParityBundle struct {
	// Name is the key of the bundle in the golden.
	Name string `json:"-"`

	// Path is the directory of the bundle, relative to testdata.
	Path     string           `json:"path"`
	Channels []*ParityChannel `json:"channels"`
}

// Dir returns the absolute directory of the bundle.
func (b *ParityBundle) Dir(tb testing.TB) string {
	tb.Helper()
	return filepath.Join(Testdata(tb), filepath.FromSlash(b.Path))
}

// ParityChannel is one channel of a bundle. A field that the kind of the
// channel does not use keeps its zero value.
type ParityChannel struct {
	Index int    `json:"index"`
	ID    string `json:"id"`
	Kind  string `json:"kind"`

	// Continuous channels. Runs is nil for a channel without runs.
	RateHz     float64       `json:"rate_hz"`
	OffsetUs   int64         `json:"offset_us"`
	NumSamples int64         `json:"num_samples"`
	EndUs      int64         `json:"end_us"`
	Runs       [][3]int64    `json:"runs"`
	Levels     []ParityLevel `json:"levels"`
	Spans      []ParitySpans `json:"spans"`

	// Event channels.
	Columns     []string           `json:"columns"`
	NumEvents   int64              `json:"num_events"`
	NumLabels   int                `json:"num_labels"`
	CountLevels []ParityCountLevel `json:"count_levels"`

	Cases []*ParityCase `json:"cases"`
}

// ParityLevel is one level of a continuous channel.
type ParityLevel struct {
	Level         int     `json:"level"`
	SamplesPerBin int64   `json:"samples_per_bin"`
	PeriodUs      float64 `json:"period_us"`
	Bins          int64   `json:"bins"`
}

// ParityCountLevel is one count level of an event channel.
type ParityCountLevel struct {
	Level     int   `json:"level"`
	PeriodUs  int64 `json:"period_us"`
	OffsetUs  int64 `json:"offset_us"`
	Bins      int64 `json:"bins"`
	NumLabels int   `json:"num_labels"`
}

// ParitySpans is one data-span case of a continuous channel.
type ParitySpans struct {
	ID      string     `json:"id"`
	StartUs int64      `json:"start_us"`
	EndUs   int64      `json:"end_us"`
	GapUs   int64      `json:"gap_us"`
	Spans   [][2]int64 `json:"spans"`
}

// ParityCase is one window read. ID is "L<level>/<label>" for a
// continuous channel, "events/<label>" for an event read, and
// "C<level>/<label>" for a count read.
//
// Rows holds the first RowLimit entries of each column and Tail the last
// RowLimit entries when Len is above RowLimit. A column is decoded with
// Column.
type ParityCase struct {
	ID      string `json:"id"`
	Level   int    `json:"level"`
	Label   string `json:"label"`
	StartUs int64  `json:"start_us"`
	EndUs   int64  `json:"end_us"`
	First   int64  `json:"first"`
	Len     int64  `json:"len"`

	PeriodUs    float64                    `json:"period_us"`
	TimeUs0     *float64                   `json:"time_us0"`
	SpecStartUs float64                    `json:"spec_start_us"`
	Rows        map[string]json.RawMessage `json:"rows"`
	Tail        map[string]json.RawMessage `json:"tail"`
}

// Column decodes the named column of rows, or of tail when tail is true. It
// returns nil when the column is absent.
func Column[T any](tb testing.TB, c *ParityCase, name string, tail bool) []T {
	tb.Helper()
	rows := c.Rows
	if tail {
		rows = c.Tail
	}
	raw, ok := rows[name]
	if !ok {
		return nil
	}
	var out []T
	if err := json.Unmarshal(raw, &out); err != nil {
		tb.Fatalf("testutil: case %s column %s: %v", c.ID, name, err)
	}
	return out
}

// LoadParity reads testdata/parity.json.
func LoadParity(tb testing.TB) *Parity {
	tb.Helper()
	path := filepath.Join(Testdata(tb), "parity.json")
	data, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("testutil: %v", err)
	}
	var p Parity
	if err := json.Unmarshal(data, &p); err != nil {
		tb.Fatalf("testutil: parse %s: %v", path, err)
	}
	for name, b := range p.Bundles {
		b.Name = name
	}
	return &p
}

// SortedNames returns the bundle names in ascending order.
func (p *Parity) SortedNames() []string {
	names := make([]string, 0, len(p.Bundles))
	for name := range p.Bundles {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
