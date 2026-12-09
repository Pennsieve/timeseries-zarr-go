package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// fakeStore is an in-memory Store that counts the calls it receives.
type fakeStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	calls   []string

	// fail, when set, returns an error for a call before it is served.
	fail func(call string) error
	// trim drops this many bytes from every range answer.
	trim int
}

func newFake(objects map[string][]byte) *fakeStore {
	return &fakeStore{objects: objects}
}

func (f *fakeStore) record(call string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	if f.fail != nil {
		return f.fail(call)
	}
	return nil
}

func (f *fakeStore) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := f.record("get " + key); err != nil {
		return nil, err
	}
	data, ok := f.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return slices.Clone(data), nil
}

func (f *fakeStore) GetRange(
	ctx context.Context, key string, off, n int64,
) ([]byte, error) {
	call := fmt.Sprintf("range %s %d+%d", key, off, n)
	if err := f.record(call); err != nil {
		return nil, err
	}
	data, ok := f.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	if off+n > int64(len(data)) {
		return nil, io.ErrUnexpectedEOF
	}
	return slices.Clone(data[off : off+n-int64(f.trim)]), nil
}

func (f *fakeStore) GetSuffix(
	ctx context.Context, key string, n int64,
) ([]byte, error) {
	if err := f.record(fmt.Sprintf("suffix %s %d", key, n)); err != nil {
		return nil, err
	}
	data, ok := f.objects[key]
	if !ok {
		return nil, ErrNotFound
	}
	return slices.Clone(data[max(0, int64(len(data))-n):]), nil
}

// patterned returns n bytes that differ from their neighbors.
func patterned(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*7 + i/251)
	}
	return data
}

// step is one read through a cache.
type step struct {
	kind   string // "get", "range", or "suffix"
	off, n int64
}

func (s step) run(
	ctx context.Context, c Store, key string, object []byte,
) error {
	var got, want []byte
	var err error
	switch s.kind {
	case "get":
		got, err = c.Get(ctx, key)
		want = object
	case "range":
		got, err = c.GetRange(ctx, key, s.off, s.n)
		want = object[s.off : s.off+s.n]
	case "suffix":
		got, err = c.GetSuffix(ctx, key, s.n)
		want = object[max(0, int64(len(object))-s.n):]
	}
	if err != nil {
		return fmt.Errorf("%+v: %w", s, err)
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("%+v: got %d bytes that differ from the object",
			s, len(got))
	}
	return nil
}

func get() step             { return step{kind: "get"} }
func rng(off, n int64) step { return step{"range", off, n} }
func suffix(n int64) step   { return step{kind: "suffix", n: n} }

// listFiles returns the slash-separated paths of the files below dir.
func listFiles(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	walk := func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		files = append(files, filepath.ToSlash(rel))
		return err
	}
	err := filepath.WalkDir(dir, walk)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	return files
}

func TestDiskCacheServesRepeatedReadsFromDisk(t *testing.T) {
	object := patterned(200)
	tests := []struct {
		name      string
		steps     []step
		wantCalls int
	}{
		{"get twice", []step{get(), get()}, 1},
		{"range after get", []step{get(), rng(10, 20)}, 1},
		{"suffix after get", []step{get(), suffix(30)}, 1},
		{"suffix longer than the object after get",
			[]step{get(), suffix(500)}, 1},
		{"same range twice", []step{rng(10, 20), rng(10, 20)}, 1},
		{"sub-range of a cached range",
			[]step{rng(10, 20), rng(12, 5)}, 1},
		{"sub-range at the start of a cached range",
			[]step{rng(10, 20), rng(10, 5)}, 1},
		{"sub-range at the end of a cached range",
			[]step{rng(10, 20), rng(25, 5)}, 1},
		{"range that overlaps a cached range",
			[]step{rng(10, 20), rng(5, 20)}, 2},
		{"range that extends a cached range",
			[]step{rng(10, 20), rng(10, 21)}, 2},
		{"smallest covering range",
			[]step{rng(10, 20), rng(0, 50), rng(12, 3), rng(2, 40)}, 2},
		{"get after a range", []step{rng(10, 20), get()}, 2},
		{"same suffix twice", []step{suffix(50), suffix(50)}, 1},
		{"sub-suffix of a cached suffix", []step{suffix(50), suffix(20)}, 1},
		{"longer suffix than the cached one",
			[]step{suffix(20), suffix(50)}, 2},
		{"range after a suffix", []step{suffix(50), rng(150, 50)}, 2},
		{"suffix longer than the object caches the whole object",
			[]step{suffix(500), rng(10, 20), get(), suffix(300), suffix(7)}, 1},
		{"suffix of the object size is not the whole object",
			[]step{suffix(200), rng(10, 20)}, 2},
		{"empty reads", []step{rng(10, 0), suffix(0)}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inner := newFake(map[string][]byte{"a/obj": object})
			c := NewDiskCache(inner, t.TempDir())
			for _, s := range tc.steps {
				err := s.run(context.Background(), c, "a/obj", object)
				if err != nil {
					t.Fatal(err)
				}
			}
			if got := inner.callCount(); got != tc.wantCalls {
				t.Errorf("inner store saw %d calls %v, want %d",
					got, inner.calls, tc.wantCalls)
			}
		})
	}
}

func TestDiskCacheNamesFiles(t *testing.T) {
	object := patterned(200)
	tests := []struct {
		name  string
		key   string
		steps []step
		want  []string
	}{
		{"whole object", "a/b", []step{get()}, []string{"a/b"}},
		{"range", "a/b", []step{rng(10, 4)}, []string{"a/b@10-4"}},
		{"suffix", "a/b", []step{suffix(5)}, []string{"a/b@suffix-5"}},
		{"suffix longer than the object", "a/b", []step{suffix(500)},
			[]string{"a/b"}},
		{"missing object", "a/none", []step{get()},
			[]string{"a/none@missing"}},
	}
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inner := newFake(map[string][]byte{"a/b": object})
			c := NewDiskCache(inner, dir)
			for _, s := range tc.steps {
				err := s.run(ctx, c, tc.key, object)
				if tc.key == "a/none" {
					if !errors.Is(err, ErrNotFound) {
						t.Fatalf("got %v, want ErrNotFound", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			}
			if got := listFiles(t, dir); !slices.Equal(got, tc.want) {
				t.Errorf("files %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDiskCacheRemembersMissingObjects(t *testing.T) {
	ctx := context.Background()
	reads := map[string]func(Store) error{
		"get": func(s Store) error { _, err := s.Get(ctx, "none"); return err },
		"get range": func(s Store) error {
			_, err := s.GetRange(ctx, "none", 0, 4)
			return err
		},
		"get suffix": func(s Store) error {
			_, err := s.GetSuffix(ctx, "none", 4)
			return err
		},
	}
	for firstName, first := range reads {
		for secondName, second := range reads {
			t.Run(firstName+" then "+secondName, func(t *testing.T) {
				inner := newFake(nil)
				c := NewDiskCache(inner, t.TempDir())
				for _, read := range []func(Store) error{first, second, first} {
					if err := read(c); !errors.Is(err, ErrNotFound) {
						t.Fatalf("got %v, want ErrNotFound", err)
					}
				}
				if got := inner.callCount(); got != 1 {
					t.Errorf("inner store saw %d calls, want 1", got)
				}
			})
		}
	}
}

func TestDiskCacheDoesNotCacheOtherErrors(t *testing.T) {
	object := patterned(200)
	boom := errors.New("boom")
	ctx := context.Background()
	reads := map[string]func(Store) ([]byte, error){
		"get": func(s Store) ([]byte, error) { return s.Get(ctx, "obj") },
		"get range": func(s Store) ([]byte, error) {
			return s.GetRange(ctx, "obj", 10, 20)
		},
		"get suffix": func(s Store) ([]byte, error) {
			return s.GetSuffix(ctx, "obj", 20)
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			inner := newFake(map[string][]byte{"obj": object})
			inner.fail = func(string) error { return boom }
			c := NewDiskCache(inner, dir)
			if _, err := read(c); !errors.Is(err, boom) {
				t.Fatalf("got %v, want %v", err, boom)
			}
			if files := listFiles(t, dir); len(files) != 0 {
				t.Errorf("cached files after an error: %v", files)
			}
			inner.fail = nil
			if _, err := read(c); err != nil {
				t.Fatal(err)
			}
			if _, err := read(c); err != nil {
				t.Fatal(err)
			}
			if got := inner.callCount(); got != 2 {
				t.Errorf("inner store saw %d calls, want 2", got)
			}
		})
	}
}

func TestDiskCacheDoesNotCacheShortAnswers(t *testing.T) {
	dir := t.TempDir()
	inner := newFake(map[string][]byte{"obj": patterned(200)})
	inner.trim = 3
	c := NewDiskCache(inner, dir)
	ctx := context.Background()
	for range 2 {
		_, err := c.GetRange(ctx, "obj", 10, 20)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want io.ErrUnexpectedEOF", err)
		}
	}
	if files := listFiles(t, dir); len(files) != 0 {
		t.Errorf("cached files after a short answer: %v", files)
	}
	if got := inner.callCount(); got != 2 {
		t.Errorf("inner store saw %d calls, want 2", got)
	}
}

func TestDiskCacheReportsRangePastCachedObject(t *testing.T) {
	object := patterned(200)
	inner := newFake(map[string][]byte{"obj": object})
	c := NewDiskCache(inner, t.TempDir())
	ctx := context.Background()
	if _, err := c.Get(ctx, "obj"); err != nil {
		t.Fatal(err)
	}
	for _, r := range [][2]int64{{190, 20}, {200, 1}, {500, 1}} {
		if _, err := c.GetRange(ctx, "obj", r[0], r[1]); !errors.Is(
			err, io.ErrUnexpectedEOF) {
			t.Errorf("range %v: got %v, want io.ErrUnexpectedEOF", r, err)
		}
	}
	if got := inner.callCount(); got != 1 {
		t.Errorf("inner store saw %d calls, want 1", got)
	}
}

func TestDiskCacheIgnoresDamagedEntries(t *testing.T) {
	object := patterned(200)
	dir := t.TempDir()
	damaged := map[string][]byte{
		"obj@10-20":     []byte("abc"),
		"obj@suffix-30": []byte("abc"),
		"obj@missing.x": nil,
		"obj@5-x":       []byte("abc"),
	}
	for name, data := range damaged {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	inner := newFake(map[string][]byte{"obj": object})
	c := NewDiskCache(inner, dir)
	ctx := context.Background()
	for _, s := range []step{rng(10, 20), rng(12, 3), suffix(30), suffix(10)} {
		if err := s.run(ctx, c, "obj", object); err != nil {
			t.Fatal(err)
		}
	}
	if got := inner.callCount(); got != 2 {
		t.Errorf("inner store saw %d calls %v, want 2", got, inner.calls)
	}
}

func TestDiskCacheSharesFilesAcrossInstances(t *testing.T) {
	object := patterned(200)
	dir := t.TempDir()
	first := newFake(map[string][]byte{"obj": object})
	ctx := context.Background()
	c := NewDiskCache(first, dir)
	steps := []step{get(), rng(3, 9)}
	for _, s := range steps {
		if err := s.run(ctx, c, "obj", object); err != nil {
			t.Fatal(err)
		}
	}
	second := newFake(nil)
	c = NewDiskCache(second, dir)
	for _, s := range steps {
		if err := s.run(ctx, c, "obj", object); err != nil {
			t.Fatal(err)
		}
	}
	if got := second.callCount(); got != 0 {
		t.Errorf("second cache sent %d calls, want 0", got)
	}
}

func TestDiskCacheRejectsBadInput(t *testing.T) {
	inner := newFake(map[string][]byte{"obj": patterned(10)})
	dir := t.TempDir()
	c := NewDiskCache(inner, dir)
	ctx := context.Background()
	for _, key := range []string{"", "/abs", "../up", "a/../../b", `a\b`} {
		if _, err := c.Get(ctx, key); err == nil {
			t.Errorf("Get(%q): got nil error", key)
		}
		if _, err := c.GetRange(ctx, key, 0, 0); err == nil {
			t.Errorf("GetRange(%q, 0, 0): got nil error", key)
		}
		if _, err := c.GetSuffix(ctx, key, 1); err == nil {
			t.Errorf("GetSuffix(%q): got nil error", key)
		}
	}
	if _, err := c.GetRange(ctx, "obj", -1, 2); err == nil {
		t.Error("negative offset: got nil error")
	}
	if _, err := c.GetSuffix(ctx, "obj", -2); err == nil {
		t.Error("negative suffix: got nil error")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.Get(canceled, "obj"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled Get: got %v", err)
	}
	if got := inner.callCount(); got != 0 {
		t.Errorf("inner store saw %d calls, want 0", got)
	}
	if files := listFiles(t, dir); len(files) != 0 {
		t.Errorf("cached files after bad input: %v", files)
	}
}

func TestDiskCacheConcurrentReadsLeaveNoTemporaryFiles(t *testing.T) {
	object := patterned(500)
	dir := t.TempDir()
	inner := newFake(map[string][]byte{"k/obj": object})
	c := NewDiskCache(inner, dir)
	ctx := context.Background()
	steps := []step{get(), rng(0, 100), rng(50, 100), suffix(60), suffix(10)}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- steps[i%len(steps)].run(ctx, c, "k/obj", object)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	for _, name := range listFiles(t, dir) {
		if strings.Contains(name, tempPrefix) {
			t.Errorf("temporary file left behind: %s", name)
		}
	}
}

func TestDiskCacheContractOverFileStore(t *testing.T) {
	c := NewDiskCache(NewFileStore(testdataDir), t.TempDir())
	t.Run("cold", func(t *testing.T) { testStoreContract(t, c) })
	t.Run("warm", func(t *testing.T) { testStoreContract(t, c) })
	t.Run("concurrent", func(t *testing.T) { testStoreConcurrent(t, c) })
}

func TestDiskCacheSecondReadSendsNoRequests(t *testing.T) {
	srv, rec := newServer(t, http.FileServer(http.Dir(testdataDir)))
	dir := t.TempDir()
	object := readFixture(t, fixtureKey)
	newCache := func() *DiskCache {
		remote := NewHTTPStore(srv.URL, &HTTPOptions{Client: newClient()})
		return NewDiskCache(remote, dir)
	}
	reads := []step{suffix(40), rng(100, 30), rng(110, 10), suffix(20)}
	ctx := context.Background()
	for _, s := range reads {
		if err := s.run(ctx, newCache(), fixtureKey, object); err != nil {
			t.Fatal(err)
		}
	}
	if got := rec.count(); got != 2 {
		t.Fatalf("first pass sent %d requests, want 2", got)
	}
	for _, s := range reads {
		if err := s.run(ctx, newCache(), fixtureKey, object); err != nil {
			t.Fatal(err)
		}
	}
	if got := rec.count(); got != 2 {
		t.Errorf("second pass sent %d requests in total, want 2", got)
	}

	const missing = "sample.zarr/no/such/object"
	for range 3 {
		_, err := newCache().Get(ctx, missing)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
	}
	if got := rec.count(); got != 3 {
		t.Errorf("three reads of a missing object sent %d requests in "+
			"total, want 3", got)
	}
}
