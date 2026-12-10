package store

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFileStoreContract(t *testing.T) {
	s := NewFileStore(testdataDir)
	testStoreContract(t, s)
	testStoreConcurrent(t, s)
}

func TestFileStoreRejectsUnsafeKeys(t *testing.T) {
	dir := t.TempDir()
	secret := filepath.Join(dir, "secret")
	if err := os.WriteFile(secret, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := NewFileStore(filepath.Join(dir, "root"))
	keys := []struct{ name, key string }{
		{"an absolute key", secret},
		{"a leading slash", "/secret"},
		{"a parent element", "../secret"},
		{"an inner parent element", "a/../../secret"},
		{"a backslash", `a\secret`},
		{"an empty key", ""},
	}
	ctx := context.Background()
	for _, tc := range keys {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := s.Get(ctx, tc.key); err == nil {
				t.Error("Get: got nil error")
			}
			if _, err := s.GetRange(ctx, tc.key, 0, 1); err == nil {
				t.Error("GetRange: got nil error")
			}
			if _, err := s.GetRange(ctx, tc.key, 0, 0); err == nil {
				t.Error("GetRange with n == 0: got nil error")
			}
			if _, err := s.GetSuffix(ctx, tc.key, 1); err == nil {
				t.Error("GetSuffix: got nil error")
			}
		})
	}
}

func TestFileStoreReportsDirectoryAsNotFound(t *testing.T) {
	s := NewFileStore(testdataDir)
	_, err := s.Get(context.Background(), "sample.zarr/3")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}

func TestFileStoreReportsFileAsParentAsNotFound(t *testing.T) {
	s := NewFileStore(testdataDir)
	_, err := s.Get(context.Background(), "sample.zarr/zarr.json/x")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}

func TestFileStoreEmptyRangeDoesNoIO(t *testing.T) {
	s := NewFileStore(filepath.Join(t.TempDir(), "absent"))
	ctx := context.Background()
	for name, call := range map[string]func() ([]byte, error){
		"range":  func() ([]byte, error) { return s.GetRange(ctx, "k", 5, 0) },
		"suffix": func() ([]byte, error) { return s.GetSuffix(ctx, "k", 0) },
	} {
		got, err := call()
		if err != nil || got == nil || len(got) != 0 {
			t.Errorf("%s: got %v, %v; want an empty slice", name, got, err)
		}
	}
}

func TestFileStoreHonorsCanceledContext(t *testing.T) {
	s := NewFileStore(testdataDir)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, getErr := s.Get(ctx, fixtureKey)
	_, rangeErr := s.GetRange(ctx, fixtureKey, 0, 4)
	_, suffixErr := s.GetSuffix(ctx, fixtureKey, 4)
	for name, err := range map[string]error{
		"Get": getErr, "GetRange": rangeErr, "GetSuffix": suffixErr,
	} {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: got %v, want context.Canceled", name, err)
		}
	}
}

func TestFileStoreReadsOwnedSlices(t *testing.T) {
	s := NewFileStore(testdataDir)
	ctx := context.Background()
	a, _ := s.GetRange(ctx, fixtureKey, 0, 8)
	b, _ := s.GetRange(ctx, fixtureKey, 0, 8)
	a[0] ^= 0xff
	if a[0] == b[0] {
		t.Error("two reads share a backing array")
	}
}

func TestFileStoreRangeErrors(t *testing.T) {
	s := NewFileStore(testdataDir)
	ctx := context.Background()
	size := int64(len(mustGet(t, s, fixtureKey)))
	cases := []struct {
		name string
		n    int64
	}{
		{"past the end", 8},
		{"a range far larger than the file", 1 << 40},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.GetRange(ctx, fixtureKey, size-4, tc.n)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("got %v, want io.ErrUnexpectedEOF", err)
			}
		})
	}
	if _, err := s.GetRange(ctx, "sample.zarr/3", 0, 4); !errors.Is(err,
		ErrNotFound) {
		t.Errorf("directory: got %v, want ErrNotFound", err)
	}
}

func mustGet(t *testing.T, s Store, key string) []byte {
	t.Helper()
	data, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
