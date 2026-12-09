package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

const (
	testdataDir = "../testdata"
	// fixtureKey names a binary chunk file of testdata/sample.zarr.
	fixtureKey = "sample.zarr/3/raw/c/0"
)

func readFixture(t testing.TB, key string) []byte {
	t.Helper()
	path := filepath.Join(testdataDir, filepath.FromSlash(key))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %q: %v", key, err)
	}
	return data
}

// testStoreContract checks the behavior every Store shares, against the
// fixture file that s serves from testdata.
func testStoreContract(t *testing.T, s Store) {
	t.Helper()
	ctx := context.Background()
	want := readFixture(t, fixtureKey)
	size := int64(len(want))

	t.Run("get returns the whole object", func(t *testing.T) {
		got, err := s.Get(ctx, fixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("got %d bytes, want %d", len(got), len(want))
		}
	})

	ranges := []struct {
		name   string
		off, n int64
	}{
		{"first bytes", 0, 10},
		{"middle bytes", 100, 37},
		{"last bytes", size - 5, 5},
		{"whole object", 0, size},
		{"one byte", 7, 1},
		{"empty range", 50, 0},
		{"empty range past the end", size + 100, 0},
	}
	for _, tc := range ranges {
		t.Run("get range returns "+tc.name, func(t *testing.T) {
			got, err := s.GetRange(ctx, fixtureKey, tc.off, tc.n)
			if err != nil {
				t.Fatal(err)
			}
			exp := []byte{}
			if tc.n > 0 {
				exp = want[tc.off : tc.off+tc.n]
			}
			if !bytes.Equal(got, exp) {
				t.Errorf("range %d+%d differs from the file", tc.off, tc.n)
			}
		})
	}

	suffixes := []struct {
		name string
		n    int64
		want int64
	}{
		{"a few bytes", 20, 20},
		{"one byte", 1, 1},
		{"the whole object", size, size},
		{"the whole object when n is larger", size + 1000, size},
		{"an empty slice for zero", 0, 0},
	}
	for _, tc := range suffixes {
		t.Run("get suffix returns "+tc.name, func(t *testing.T) {
			got, err := s.GetSuffix(ctx, fixtureKey, tc.n)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want[size-tc.want:]) {
				t.Errorf("got %d bytes, want the last %d", len(got), tc.want)
			}
		})
	}

	failures := []struct {
		name string
		call func() error
	}{
		{"range past the end", func() error {
			_, err := s.GetRange(ctx, fixtureKey, size-3, 10)
			return err
		}},
		{"range starting past the end", func() error {
			_, err := s.GetRange(ctx, fixtureKey, size+5, 1)
			return err
		}},
		{"negative offset", func() error {
			_, err := s.GetRange(ctx, fixtureKey, -1, 4)
			return err
		}},
		{"negative range length", func() error {
			_, err := s.GetRange(ctx, fixtureKey, 0, -4)
			return err
		}},
		{"negative suffix length", func() error {
			_, err := s.GetSuffix(ctx, fixtureKey, -4)
			return err
		}},
	}
	for _, tc := range failures {
		t.Run("rejects a "+tc.name, func(t *testing.T) {
			if err := tc.call(); err == nil {
				t.Error("got nil error")
			}
		})
	}

	const missing = "sample.zarr/no/such/object"
	missingCalls := []struct {
		name string
		call func() error
	}{
		{"get", func() error { _, err := s.Get(ctx, missing); return err }},
		{"get range", func() error {
			_, err := s.GetRange(ctx, missing, 0, 4)
			return err
		}},
		{"get suffix", func() error {
			_, err := s.GetSuffix(ctx, missing, 4)
			return err
		}},
	}
	for _, tc := range missingCalls {
		t.Run(tc.name+" reports a missing object", func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, ErrNotFound) {
				t.Errorf("got %v, want ErrNotFound", err)
			}
		})
	}
}

// testStoreConcurrent reads the fixture from many goroutines at once.
func testStoreConcurrent(t *testing.T, s Store) {
	t.Helper()
	ctx := context.Background()
	want := readFixture(t, fixtureKey)
	errs := make(chan error, 16)
	for i := range cap(errs) {
		go func() {
			off := int64(i * 11)
			got, err := s.GetRange(ctx, fixtureKey, off, 64)
			if err == nil && !bytes.Equal(got, want[off:off+64]) {
				err = errors.New("range differs from the file")
			}
			errs <- err
		}()
	}
	for range cap(errs) {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}

func TestCheckKey(t *testing.T) {
	tests := []struct {
		key     string
		invalid bool
	}{
		{"a", false},
		{"0/raw/c/0", false},
		{"a..b/c", false},
		{".hidden/x", false},
		{"", true},
		{"/etc/passwd", true},
		{"/", true},
		{"..", true},
		{"../x", true},
		{"a/../x", true},
		{"a/..", true},
		{`a\b`, true},
		{`..\x`, true},
	}
	for _, tc := range tests {
		err := checkKey(tc.key)
		if (err != nil) != tc.invalid {
			t.Errorf("checkKey(%q) = %v, invalid want %v",
				tc.key, err, tc.invalid)
		}
	}
}
