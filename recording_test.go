package tszarr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

// wantTime parses an expected time of the manifest.
func wantTime(t *testing.T, text string) time.Time {
	t.Helper()
	got, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func sameInstantAndOffset(a, b time.Time) bool {
	_, offsetA := a.Zone()
	_, offsetB := b.Zone()
	return a.Equal(b) && offsetA == offsetB
}

func TestRecordingMatchesManifest(t *testing.T) {
	manifest := testutil.LoadManifest(t)
	for _, name := range manifest.SortedNames() {
		fixture := manifest.Fixtures[name]
		if fixture.ReaderMustReject {
			continue
		}
		t.Run(name, func(t *testing.T) {
			b := openDir(t, fixture.Dir(t))
			got, ok := b.Recording()
			if string(fixture.RecordingJSON) == "null" {
				if ok {
					t.Fatalf("Recording() = %+v, want none", got)
				}
				return
			}
			if !ok {
				t.Fatal("Recording() reports none")
			}
			var want struct {
				ReferenceTime string `json:"reference_time"`
				Session       struct {
					StartTime string `json:"start_time"`
				} `json:"session"`
			}
			if err := json.Unmarshal(fixture.RecordingJSON, &want); err != nil {
				t.Fatal(err)
			}
			if want.ReferenceTime != "" && !sameInstantAndOffset(
				got.ReferenceTime, wantTime(t, want.ReferenceTime)) {
				t.Errorf("ReferenceTime = %v, want %s", got.ReferenceTime,
					want.ReferenceTime)
			}
			if want.Session.StartTime != "" && !sameInstantAndOffset(
				got.SessionStartTime, wantTime(t, want.Session.StartTime)) {
				t.Errorf("SessionStartTime = %v, want %s",
					got.SessionStartTime, want.Session.StartTime)
			}
			file, err := os.ReadFile(filepath.Join(fixture.Dir(t),
				"recording.json"))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.JSON, file) {
				t.Errorf("JSON differs from the file")
			}
		})
	}
}

func TestRecordingSampleBundle(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/sample.zarr")
	got, ok := b.Recording()
	if !ok {
		t.Fatal("Recording() reports none")
	}
	if !got.ReferenceTime.Equal(time.Date(2024, 1, 1, 0, 0, 0, 0,
		time.UTC)) {
		t.Errorf("ReferenceTime = %v", got.ReferenceTime)
	}
	for name, raw := range map[string]json.RawMessage{
		"subject": got.Subject, "session": got.Session,
		"source": got.Source,
	} {
		if len(raw) == 0 || raw[0] != '{' {
			t.Errorf("%s = %q, want an object", name, raw)
		}
	}
	var subject struct{ ID string }
	if err := json.Unmarshal(got.Subject, &subject); err != nil ||
		subject.ID != "sub-synth" {
		t.Errorf("subject = %s, %v", got.Subject, err)
	}
}

func TestRecordingReturnsACopy(t *testing.T) {
	b := openDir(t, testutil.Testdata(t)+"/sample.zarr")
	first, _ := b.Recording()
	first.JSON[0] = 'X'
	first.Subject[0] = 'X'
	second, _ := b.Recording()
	if second.JSON[0] == 'X' || second.Subject[0] == 'X' {
		t.Error("changing a returned Recording changed the bundle")
	}
}

func TestParseTime(t *testing.T) {
	cest := time.FixedZone("", 2*3600)
	tests := []struct {
		name, text string
		want       time.Time
	}{
		{"UTC designator", "2024-03-14T14:15:00Z",
			time.Date(2024, 3, 14, 14, 15, 0, 0, time.UTC)},
		{"lowercase t and z", "2024-03-14t14:15:00z",
			time.Date(2024, 3, 14, 14, 15, 0, 0, time.UTC)},
		{"space separator", "2024-03-14 14:15:00+02:00",
			time.Date(2024, 3, 14, 14, 15, 0, 0, cest)},
		{"zero offset", "2024-03-14T14:15:00.000000+00:00",
			time.Date(2024, 3, 14, 14, 15, 0, 0, time.UTC)},
		{"negative offset", "2024-03-14T09:15:00-05:00",
			time.Date(2024, 3, 14, 9, 15, 0, 0,
				time.FixedZone("", -5*3600))},
		{"fraction finer than a microsecond", "2024-03-14T14:15:00.1234569Z",
			time.Date(2024, 3, 14, 14, 15, 0, 123456000, time.UTC)},
		{"leap second", "2016-12-31T23:59:60Z",
			time.Date(2017, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"leap second with fraction and offset",
			"2016-12-31T23:59:60.5+02:00",
			time.Date(2017, 1, 1, 0, 0, 0, 500000000, cest)},
		{"lowercase leap second", "2016-12-31t23:59:60z",
			time.Date(2017, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseTime(tc.text)
			if err != nil {
				t.Fatalf("parseTime(%q) error = %v", tc.text, err)
			}
			if !sameInstantAndOffset(got, tc.want) {
				t.Errorf("parseTime(%q) = %v, want %v", tc.text, got,
					tc.want)
			}
		})
	}
	for _, text := range []string{
		"", "2024-03-14", "2024-03-14T14:15:00", "2024-03-14T14:15",
		"2024-03-14T14:15:61Z", "2024-03-14T14:16:60", "2024-02-30T00:00:00Z",
		"2024-03-14T14:15:00+24:00", "0000-01-01T00:00:00Z",
		"9999-12-31T23:59:60Z", "yesterday",
	} {
		if got, err := parseTime(text); err == nil {
			t.Errorf("parseTime(%q) = %v, want an error", text, got)
		}
	}
}

func TestParseRecording(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		wantErr bool
	}{
		{"empty object", `{}`, false},
		{"unknown keys",
			`{"x": [1, 2], "reference_time": "2024-03-14T14:15:00Z"}`, false},
		{"not JSON", `{`, true},
		{"empty file", ``, true},
		{"array", `[]`, true},
		{"null", `null`, true},
		{"reference_time as a number", `{"reference_time": 5}`, true},
		{"reference_time null", `{"reference_time": null}`, true},
		{"reference_time without offset",
			`{"reference_time": "2024-03-14T14:15:00"}`, true},
		{"subject as an array", `{"subject": []}`, true},
		{"session as a string", `{"session": "x"}`, true},
		{"source null", `{"source": null}`, true},
		{"session start_time as a number",
			`{"session": {"start_time": 5}}`, true},
		{"session start_time without offset",
			`{"session": {"start_time": "2024-03-14T14:15:00"}}`, true},
		{"invalid UTF-8", "{\"subject\": {\"id\": \"\xff\"}}", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseRecording([]byte(tc.text))
			if (err != nil) != tc.wantErr {
				t.Fatalf("parseRecording(%q) error = %v, want error %v",
					tc.text, err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, ErrInvalidBundle) {
				t.Errorf("error %v does not match ErrInvalidBundle", err)
			}
		})
	}
}

func TestOpenRecording(t *testing.T) {
	t.Run("absent", func(t *testing.T) {
		s := fixtureStore(t, "continuous_30khz")
		b, err := Open(context.Background(), s, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := b.Recording(); ok {
			t.Error("Recording() reports a recording")
		}
	})
	t.Run("session start without a reference time", func(t *testing.T) {
		s := fixtureStore(t, "continuous_30khz")
		s.Set("recording.json", []byte(
			`{"session": {"start_time": "2024-03-14T09:15:00-05:00"}}`))
		b, err := Open(context.Background(), s, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := b.Recording()
		if !ok || !got.ReferenceTime.IsZero() || got.SessionStartTime.IsZero() {
			t.Errorf("Recording() = %+v, %v", got, ok)
		}
	})
	t.Run("malformed", func(t *testing.T) {
		s := fixtureStore(t, "continuous_30khz")
		s.Set("recording.json", []byte(`{"reference_time": "soon"}`))
		_, err := Open(context.Background(), s, nil)
		if !errors.Is(err, ErrInvalidBundle) ||
			!strings.Contains(err.Error(), "reference_time") {
			t.Fatalf("Open() error = %v, want ErrInvalidBundle naming "+
				"reference_time", err)
		}
	})
	t.Run("store failure", func(t *testing.T) {
		s := &selective{
			Store: fixtureStore(t, "continuous_30khz"),
			fail:  map[string]error{recordingKey: store.ErrForbidden},
		}
		_, err := Open(context.Background(), s, nil)
		if !errors.Is(err, store.ErrForbidden) {
			t.Fatalf("Open() error = %v, want ErrForbidden", err)
		}
	})
	t.Run("root failure wins over a recording failure", func(t *testing.T) {
		s := &selective{
			Store: testutil.NewMemStore(),
			fail:  map[string]error{recordingKey: store.ErrForbidden},
		}
		_, err := Open(context.Background(), s, nil)
		if !errors.Is(err, ErrNotBundle) {
			t.Fatalf("Open() error = %v, want ErrNotBundle", err)
		}
	})
}

// selective fails the Get of chosen keys and forwards every other call.
type selective struct {
	store.Store
	fail map[string]error
}

func (s *selective) Get(ctx context.Context, key string) ([]byte, error) {
	if err, ok := s.fail[key]; ok {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

// blocking holds the Get of one key until the context ends.
type blocking struct {
	store.Store
	key     string
	started chan struct{}
}

func (s *blocking) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.key {
		close(s.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.Store.Get(ctx, key)
}

func TestOpenFetchesRecordingConcurrently(t *testing.T) {
	// The root read waits until the recording read has started, so the two
	// reads overlap.
	started := make(chan struct{})
	s := &gated{
		Store:   fixtureStore(t, "events_all_columns"),
		wait:    started,
		gateKey: "zarr.json",
		mark:    recordingKey,
		marked:  started,
	}
	done := make(chan error, 1)
	go func() {
		_, err := Open(context.Background(), s, nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Open() did not finish: the reads are not concurrent")
	}
}

// gated blocks the Get of gateKey until the Get of mark has started.
type gated struct {
	store.Store
	wait    <-chan struct{}
	gateKey string
	mark    string
	marked  chan struct{}
}

func (s *gated) Get(ctx context.Context, key string) ([]byte, error) {
	switch key {
	case s.mark:
		close(s.marked)
	case s.gateKey:
		<-s.wait
	}
	return s.Store.Get(ctx, key)
}

func TestOpenEndsTheRecordingReadOnFailure(t *testing.T) {
	// Warm up lazily created goroutines before counting.
	openDir(t, testutil.Testdata(t)+"/sample.zarr")
	before := runtime.NumGoroutine()
	s := &blocking{
		Store:   testutil.NewMemStore(),
		key:     recordingKey,
		started: make(chan struct{}),
	}
	_, err := Open(context.Background(), s, nil)
	if !errors.Is(err, ErrNotBundle) {
		t.Fatalf("Open() error = %v, want ErrNotBundle", err)
	}
	waitForGoroutines(t, before)
}

// waitForGoroutines fails the test when the goroutine count stays above
// want after a short settling time.
func waitForGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := runtime.NumGoroutine()
		if got <= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines remain, want at most %d", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
