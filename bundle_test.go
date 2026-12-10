package tszarr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func openDir(tb testing.TB, dir string) *Bundle {
	tb.Helper()
	b, err := Open(context.Background(), store.NewFileStore(dir), nil)
	if err != nil {
		tb.Fatalf("Open(%s): %v", dir, err)
	}
	return b
}

func TestOpenMatchesManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if strings.HasPrefix(name, "invalid/") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			if b.Version() != fixture.Version {
				t.Errorf("Version() = %q, want %q", b.Version(),
					fixture.Version)
			}
			channels := b.Channels()
			if len(channels) != fixture.ChannelCount ||
				len(channels) != len(fixture.Channels) {
				t.Fatalf("got %d channels, want %d", len(channels),
					fixture.ChannelCount)
			}
			for i, want := range fixture.Channels {
				checkChannel(t, b, channels[i], want)
			}
		})
	}
}

func checkChannel(t *testing.T, b *Bundle, got Channel,
	want *testutil.ManifestChannel) {
	t.Helper()
	info := got.Info()
	if info.Index != want.Index || info.Kind.String() != want.Kind ||
		info.Name != want.Name || info.ID != want.ID ||
		info.Unit != want.Unit {
		t.Errorf("channel %d: got %+v, want %s %q id %q unit %q",
			want.Index, info, want.Kind, want.Name, want.ID, want.Unit)
	}
	if byIndex, ok := b.Channel(want.Index); !ok || byIndex != got {
		t.Errorf("Channel(%d) = %v, %v, want the listed channel",
			want.Index, byIndex, ok)
	}
	switch c := got.(type) {
	case *ContinuousChannel:
		if want.Kind != "continuous" {
			t.Errorf("channel %d is continuous, want %s", want.Index,
				want.Kind)
		}
		if c.RateHz != want.RateHz || c.OffsetUs != want.OffsetUs ||
			c.NumSamples != want.NumSamples {
			t.Errorf("channel %d: rate %v offset %d samples %d, want "+
				"%v %d %d", want.Index, c.RateHz, c.OffsetUs, c.NumSamples,
				want.RateHz, want.OffsetUs, want.NumSamples)
		}
		if (c.runsArray != nil) != (want.Runs != nil) {
			t.Errorf("channel %d: has runs = %v, want %v", want.Index,
				c.runsArray != nil, want.Runs != nil)
		}
	case *EventChannel:
		if want.Kind != "event" {
			t.Errorf("channel %d is an event channel, want %s", want.Index,
				want.Kind)
		}
	default:
		t.Errorf("channel %d has type %T", want.Index, got)
	}
}

func TestOpenSampleBundle(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/sample.zarr")
	if b.Version() != "1.0" {
		t.Errorf("Version() = %q, want 1.0", b.Version())
	}
	if got := len(b.Continuous()); got != 4 {
		t.Errorf("got %d continuous channels, want 4", got)
	}
	if got := len(b.Events()); got != 2 {
		t.Errorf("got %d event channels, want 2", got)
	}
	want := []struct {
		name, id string
		kind     Kind
	}{
		{"Sine A", "sineA", KindContinuous},
		{"Sine B", "sineB", KindContinuous},
		{"Noise", "noise", KindContinuous},
		{"Paused A", "pausedA", KindContinuous},
		{"Unit A", "unitA", KindEvent},
		{"Marks", "marks", KindEvent},
	}
	for i, w := range want {
		c, ok := b.Channel(i)
		if !ok {
			t.Fatalf("Channel(%d) is missing", i)
		}
		if info := c.Info(); info.Name != w.name || info.ID != w.id ||
			info.Kind != w.kind {
			t.Errorf("Channel(%d) = %+v, want %s %s %s", i, info, w.kind,
				w.name, w.id)
		}
	}
	if _, ok := b.Channel(6); ok {
		t.Error("Channel(6) exists, want none")
	}
	if _, ok := b.Channel(-1); ok {
		t.Error("Channel(-1) exists, want none")
	}
	unitA, _ := b.Channel(4)
	var compact bytes.Buffer
	if err := json.Compact(&compact, unitA.Info().Provenance); err != nil {
		t.Fatal(err)
	}
	if got := compact.String(); got !=
		`{"software":"generate-test-bundle.py"}` {
		t.Errorf("provenance = %s", got)
	}
}

func TestChannelsReturnsACopy(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/sample.zarr")
	b.Channels()[0] = nil
	if b.Channels()[0] == nil {
		t.Error("changing the returned slice changed the bundle")
	}
}

func TestKindString(t *testing.T) {
	for _, tc := range []struct {
		kind Kind
		want string
	}{
		{KindContinuous, "continuous"},
		{KindEvent, "event"},
		{Kind(0), "Kind(0)"},
	} {
		if got := tc.kind.String(); got != tc.want {
			t.Errorf("Kind(%d).String() = %q, want %q", tc.kind, got,
				tc.want)
		}
	}
}

func TestOpenRejectsNoConsolidatedMetadata(t *testing.T) {
	dir := testutil.Testdata(t) + "/conformance/invalid/" +
		"no_consolidated_metadata"
	_, err := Open(context.Background(), store.NewFileStore(dir), nil)
	if !errors.Is(err, ErrNotBundle) {
		t.Fatalf("Open() error = %v, want ErrNotBundle", err)
	}
	if errors.Is(err, ErrInvalidBundle) {
		t.Errorf("error %v matches ErrInvalidBundle", err)
	}
}

func TestOpenReadableInvalidFixtures(t *testing.T) {
	for _, name := range []string{"missing_events_chunk",
		"event_time_past_limit"} {
		t.Run(name, func(t *testing.T) {
			b := openDir(t, testutil.Testdata(t)+"/conformance/invalid/"+name)
			if len(b.Channels()) != 2 {
				t.Errorf("got %d channels, want 2", len(b.Channels()))
			}
		})
	}
}

// fixtureStore copies a conformance fixture into memory.
func fixtureStore(t *testing.T, name string) *testutil.MemStore {
	t.Helper()
	return testutil.CopyDir(t, testutil.Testdata(t)+"/conformance/"+name)
}

func TestOpenRejectsBrokenBundles(t *testing.T) {
	setVersion := func(version string) func(map[string]any) {
		return func(doc map[string]any) {
			attrs := doc["attributes"].(map[string]any)
			attrs["tsz"].(map[string]any)["version"] = version
		}
	}
	rawOf := func(t *testing.T, doc map[string]any) map[string]any {
		return testutil.Node(t, doc, "0/raw")
	}
	tszOf := func(t *testing.T, doc map[string]any) map[string]any {
		attrs := testutil.Node(t, doc, "0")["attributes"].(map[string]any)
		return attrs["tsz"].(map[string]any)
	}
	tests := []struct {
		name string
		edit func(t *testing.T, doc map[string]any)
		want error
	}{
		{"major version 2", func(t *testing.T, d map[string]any) {
			setVersion("2.0")(d)
		}, ErrUnsupportedVersion},
		{"major version 0", func(t *testing.T, d map[string]any) {
			setVersion("0.9")(d)
		}, ErrUnsupportedVersion},
		{"version without a minor", func(t *testing.T, d map[string]any) {
			setVersion("1")(d)
		}, ErrInvalidBundle},
		{"version with a prefix", func(t *testing.T, d map[string]any) {
			setVersion("v1.0")(d)
		}, ErrInvalidBundle},
		{"root is an array", func(t *testing.T, d map[string]any) {
			d["node_type"] = "array"
		}, ErrNotBundle},
		{"root declares zarr_format 2", func(t *testing.T, d map[string]any) {
			d["zarr_format"] = 2
		}, ErrNotBundle},
		{"consolidated metadata is not inline",
			func(t *testing.T, d map[string]any) {
				d["consolidated_metadata"].(map[string]any)["kind"] = "x"
			}, ErrInvalidBundle},
		{"channel gap", func(t *testing.T, d map[string]any) {
			m := testutil.Metadata(t, d)
			m["2"] = m["0"]
			m["2/raw"] = m["0/raw"]
		}, ErrInvalidBundle},
		{"channel group named 1 without 0", func(t *testing.T,
			d map[string]any) {
			m := testutil.Metadata(t, d)
			m["1"] = m["0"]
			m["1/raw"] = m["0/raw"]
			delete(m, "0")
			delete(m, "0/raw")
		}, ErrInvalidBundle},
		{"rank 2 raw", func(t *testing.T, d map[string]any) {
			raw := rawOf(t, d)
			raw["shape"] = []any{64, 2}
			raw["dimension_names"] = []any{"time", nil}
			grid := raw["chunk_grid"].(map[string]any)["configuration"]
			grid.(map[string]any)["chunk_shape"] = []any{1024, 2}
			codec := raw["codecs"].([]any)[0].(map[string]any)
			codec["configuration"].(map[string]any)["chunk_shape"] =
				[]any{256, 2}
		}, ErrInvalidBundle},
		{"raw of integers", func(t *testing.T, d map[string]any) {
			raw := rawOf(t, d)
			raw["data_type"] = "int64"
			raw["fill_value"] = 0
		}, ErrInvalidBundle},
		{"missing raw", func(t *testing.T, d map[string]any) {
			delete(testutil.Metadata(t, d), "0/raw")
		}, ErrInvalidBundle},
		{"unknown codec", func(t *testing.T, d map[string]any) {
			codec := rawOf(t, d)["codecs"].([]any)[0].(map[string]any)
			inner := codec["configuration"].(map[string]any)["codecs"]
			inner.([]any)[1].(map[string]any)["name"] = "blosc"
		}, ErrInvalidBundle},
		{"oversized shard index", func(t *testing.T, d map[string]any) {
			raw := rawOf(t, d)
			raw["shape"] = []any{100000000}
			grid := raw["chunk_grid"].(map[string]any)["configuration"]
			grid.(map[string]any)["chunk_shape"] = []any{100000000}
			codec := raw["codecs"].([]any)[0].(map[string]any)
			codec["configuration"].(map[string]any)["chunk_shape"] =
				[]any{1}
		}, ErrInvalidBundle},
		{"missing channel name", func(t *testing.T, d map[string]any) {
			delete(tszOf(t, d), "name")
		}, ErrInvalidBundle},
		{"missing channel kind", func(t *testing.T, d map[string]any) {
			delete(tszOf(t, d), "kind")
		}, ErrInvalidBundle},
		{"missing unit", func(t *testing.T, d map[string]any) {
			delete(tszOf(t, d), "unit")
		}, ErrInvalidBundle},
		{"zero rate", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["rate_hz"] = 0
		}, ErrInvalidBundle},
		{"rate as a string", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["rate_hz"] = "1000"
		}, ErrInvalidBundle},
		{"offset past the time limit", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["offset_us"] = int64(9007199254740992)
		}, ErrInvalidBundle},
		{"fractional offset", func(t *testing.T, d map[string]any) {
			tszOf(t, d)["offset_us"] = 1.5
		}, ErrInvalidBundle},
		{"provenance is not an object", func(t *testing.T,
			d map[string]any) {
			tszOf(t, d)["provenance"] = "x"
		}, ErrInvalidBundle},
		{"channel without tsz", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "0")["attributes"] = map[string]any{}
		}, ErrInvalidBundle},
		{"node of format 2", func(t *testing.T, d map[string]any) {
			testutil.Node(t, d, "0")["zarr_format"] = 2
		}, ErrInvalidBundle},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := fixtureStore(t, "continuous_30khz")
			s.EditJSON(t, "zarr.json", func(doc map[string]any) {
				tc.edit(t, doc)
			})
			_, err := Open(context.Background(), s, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Open() error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestOpenAcceptsLaterMinorAndUnknownParts(t *testing.T) {
	s := fixtureStore(t, "continuous_30khz")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		attrs := doc["attributes"].(map[string]any)
		attrs["tsz"].(map[string]any)["version"] = "1.7"
		attrs["other"] = "kept"
		m := testutil.Metadata(t, doc)
		node := testutil.Node(t, doc, "0")
		tsz := node["attributes"].(map[string]any)["tsz"].(map[string]any)
		tsz["future"] = map[string]any{"a": 1}
		tsz["offset_us"] = 500000.0
		// A node that this package does not define is not parsed.
		m["0/extra"] = map[string]any{
			"zarr_format": 3, "node_type": "array", "shape": "broken",
		}
		m["other"] = map[string]any{"zarr_format": 3, "node_type": "group"}
		m["5/raw"] = map[string]any{"zarr_format": 3, "node_type": "array"}
	})
	b, err := Open(context.Background(), s, nil)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if b.Version() != "1.7" {
		t.Errorf("Version() = %q, want 1.7", b.Version())
	}
	if got := b.Continuous()[0].OffsetUs; got != 500000 {
		t.Errorf("OffsetUs = %d, want 500000", got)
	}
}

func TestOpenSkipsUnknownKind(t *testing.T) {
	s := fixtureStore(t, "events_all_columns")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		node := testutil.Node(t, doc, "3")
		tsz := node["attributes"].(map[string]any)["tsz"].(map[string]any)
		tsz["kind"] = "spectrogram"
		// The arrays of a skipped channel are not parsed.
		testutil.Node(t, doc, "3/raw")["codecs"] = []any{}
	})
	b, err := Open(context.Background(), s, nil)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if got := len(b.Channels()); got != 9 {
		t.Errorf("got %d channels, want 9", got)
	}
	if _, ok := b.Channel(3); ok {
		t.Error("Channel(3) exists, want none")
	}
	if c, ok := b.Channel(4); !ok || c.Info().Name != "raw-4" {
		t.Errorf("Channel(4) = %v, %v", c, ok)
	}
}

func TestOpenEmptyBundle(t *testing.T) {
	s := fixtureStore(t, "continuous_30khz")
	s.EditJSON(t, "zarr.json", func(doc map[string]any) {
		m := testutil.Metadata(t, doc)
		for path := range m {
			delete(m, path)
		}
	})
	b, err := Open(context.Background(), s, nil)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	if len(b.Channels()) != 0 || len(b.Continuous()) != 0 ||
		len(b.Events()) != 0 {
		t.Errorf("got channels %v, want none", b.Channels())
	}
}

func TestOpenStoreErrors(t *testing.T) {
	t.Run("missing root zarr.json", func(t *testing.T) {
		_, err := Open(context.Background(), testutil.NewMemStore(), nil)
		if !errors.Is(err, ErrNotBundle) || !errors.Is(err,
			store.ErrNotFound) {
			t.Fatalf("Open() error = %v, want ErrNotBundle and ErrNotFound",
				err)
		}
	})
	t.Run("forbidden", func(t *testing.T) {
		_, err := Open(context.Background(), failingStore{store.ErrForbidden},
			nil)
		if !errors.Is(err, store.ErrForbidden) {
			t.Fatalf("Open() error = %v, want ErrForbidden", err)
		}
		if errors.Is(err, ErrNotBundle) || errors.Is(err, ErrInvalidBundle) {
			t.Errorf("error %v matches a bundle error", err)
		}
	})
	t.Run("canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := fixtureStore(t, "continuous_30khz")
		_, err := Open(ctx, s, nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Open() error = %v, want context.Canceled", err)
		}
	})
	t.Run("not JSON", func(t *testing.T) {
		s := testutil.NewMemStore()
		s.Set("zarr.json", []byte("{"))
		_, err := Open(context.Background(), s, nil)
		if !errors.Is(err, ErrInvalidBundle) {
			t.Fatalf("Open() error = %v, want ErrInvalidBundle", err)
		}
	})
}

// failingStore fails every call with one error.
type failingStore struct{ err error }

func (f failingStore) Get(context.Context, string) ([]byte, error) {
	return nil, f.err
}

func (f failingStore) GetRange(context.Context, string, int64,
	int64) ([]byte, error) {
	return nil, f.err
}

func (f failingStore) GetSuffix(context.Context, string,
	int64) ([]byte, error) {
	return nil, f.err
}

func TestOptions(t *testing.T) {
	dir := testutil.Testdata(t) + "/sample.zarr"
	for _, opts := range []*Options{
		nil,
		{},
		{CacheBytes: -1, MaxConcurrentReads: 1},
		{CacheBytes: 1 << 20, MaxConcurrentReads: 3},
	} {
		t.Run(fmt.Sprintf("%+v", opts), func(t *testing.T) {
			b, err := Open(context.Background(), store.NewFileStore(dir),
				opts)
			if err != nil {
				t.Fatal(err)
			}
			if len(b.Channels()) != 6 {
				t.Errorf("got %d channels, want 6", len(b.Channels()))
			}
		})
	}
}

func TestParsedArraysShareIdenticalDocuments(t *testing.T) {
	doc := json.RawMessage(`{"zarr_format": 3, "node_type": "array",
		"shape": [10], "data_type": "float32",
		"chunk_grid": {"name": "regular",
			"configuration": {"chunk_shape": [10]}},
		"chunk_key_encoding": {"name": "default"},
		"fill_value": "NaN",
		"codecs": [{"name": "bytes",
			"configuration": {"endian": "little"}}]}`)
	other := bytes.Replace(doc, []byte("[10]"), []byte("[20]"), 1)
	parsed := &parsedArrays{byDoc: map[string]*zarr.ArrayMetadata{}}
	first, err := parsed.parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	again, err := parsed.parse(append(json.RawMessage(nil), doc...))
	if err != nil {
		t.Fatal(err)
	}
	if first != again {
		t.Error("identical documents parsed to different values")
	}
	changed, err := parsed.parse(other)
	if err != nil {
		t.Fatal(err)
	}
	if changed == first || changed.Shape[0] != 20 {
		t.Errorf("a different document returned shape %v", changed.Shape)
	}
	bad := json.RawMessage(`{"zarr_format": 2}`)
	for range 2 {
		if _, err := parsed.parse(bad); err == nil {
			t.Fatal("parse accepted an invalid document")
		}
	}
	if len(parsed.byDoc) != 2 {
		t.Errorf("memo holds %d documents, want 2", len(parsed.byDoc))
	}
}
