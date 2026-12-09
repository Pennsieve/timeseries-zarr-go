package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// DiskCache keeps the answers of another [Store] in files below a
// directory, so a repeated read sends no request to that store.
//
// A cache entry never expires, so the cache suits objects that do not
// change. The cache stores answers under these names, where key is the
// path of the object below the directory:
//
//	key               the whole object
//	key@suffix-N      the last N bytes of the object
//	key@OFF-LEN       LEN bytes that start at byte OFF
//	key@missing       an empty file that records a missing object
//
// A read is served from a cached whole object, from a cached suffix or
// range that holds the requested bytes, or from a missing-object
// record. The cache never stores an error other than [ErrNotFound].
// Several DiskCache values, in one process or several, can share a
// directory.
type DiskCache struct {
	inner Store
	dir   string
}

// NewDiskCache returns a DiskCache that fills itself from inner and
// keeps its files below dir. A write error leaves the entry uncached
// and does not fail the read.
func NewDiskCache(inner Store, dir string) *DiskCache {
	return &DiskCache{inner: inner, dir: dir}
}

// Get implements [Store].
func (c *DiskCache) Get(ctx context.Context, key string) ([]byte, error) {
	path, err := c.begin(ctx, key)
	if err != nil {
		return nil, err
	}
	if size, ok := regularSize(path); ok {
		if data, ok := readRegion(path, 0, size, -1); ok {
			return data, nil
		}
	}
	if _, ok := regularSize(path + missingSuffix); ok {
		return nil, notFound("get", key)
	}
	data, err := c.inner.Get(ctx, key)
	if err != nil {
		recordMissing(path, err)
		return nil, err
	}
	putFile(path, data)
	return data, nil
}

// GetRange implements [Store].
func (c *DiskCache) GetRange(
	ctx context.Context, key string, off, n int64,
) ([]byte, error) {
	const op = "get range"
	path, err := c.begin(ctx, key)
	if err != nil {
		return nil, err
	}
	if err := checkRange(op, key, off, n); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	if size, ok := regularSize(path); ok {
		if n > size || off > size-n {
			return nil, errShortRange(op, key, off, n, size)
		}
		if data, ok := readRegion(path, off, n, -1); ok {
			return data, nil
		}
	}
	if data, ok := readRegion(path+rangeName(off, n), 0, n, n); ok {
		return data, nil
	}
	cached := scan(path)
	if data, ok := fromRange(path, cached, off, n); ok {
		return data, nil
	}
	if cached.missing {
		return nil, notFound(op, key)
	}
	data, err := c.inner.GetRange(ctx, key, off, n)
	if err != nil {
		recordMissing(path, err)
		return nil, err
	}
	if int64(len(data)) != n {
		return nil, fmt.Errorf("store: %s %q: inner store returned %d "+
			"bytes, want %d: %w", op, key, len(data), n, io.ErrUnexpectedEOF)
	}
	putFile(path+rangeName(off, n), data)
	return data, nil
}

// GetSuffix implements [Store]. A suffix that is shorter than requested
// is the whole object, and the cache stores it as one.
func (c *DiskCache) GetSuffix(
	ctx context.Context, key string, n int64,
) ([]byte, error) {
	const op = "get suffix"
	path, err := c.begin(ctx, key)
	if err != nil {
		return nil, err
	}
	if err := checkRange(op, key, 0, n); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	if size, ok := regularSize(path); ok {
		take := min(n, size)
		if data, ok := readRegion(path, size-take, take, -1); ok {
			return data, nil
		}
	}
	if data, ok := readRegion(path+suffixName(n), 0, n, n); ok {
		return data, nil
	}
	cached := scan(path)
	if data, ok := fromSuffix(path, cached, n); ok {
		return data, nil
	}
	if cached.missing {
		return nil, notFound(op, key)
	}
	data, err := c.inner.GetSuffix(ctx, key, n)
	if err != nil {
		recordMissing(path, err)
		return nil, err
	}
	switch got := int64(len(data)); {
	case got > n:
		return nil, fmt.Errorf("store: %s %q: inner store returned %d "+
			"bytes, want at most %d", op, key, got, n)
	case got < n:
		putFile(path, data)
	default:
		putFile(path+suffixName(n), data)
	}
	return data, nil
}

const (
	missingSuffix = "@missing"
	suffixInfix   = "@suffix-"
	tempPrefix    = ".tmp-"
)

func rangeName(off, n int64) string {
	return "@" + strconv.FormatInt(off, 10) + "-" + strconv.FormatInt(n, 10)
}

func suffixName(n int64) string {
	return suffixInfix + strconv.FormatInt(n, 10)
}

func notFound(op, key string) error {
	return fmt.Errorf("store: %s %q: %w", op, key, ErrNotFound)
}

// begin validates key and ctx and returns the cache path for key.
func (c *DiskCache) begin(ctx context.Context, key string) (string, error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return filepath.Join(c.dir, filepath.FromSlash(key)), nil
}

// recordMissing writes the missing-object record when err reports a
// missing object. It ignores every other error.
func recordMissing(path string, err error) {
	if errors.Is(err, ErrNotFound) {
		putFile(path+missingSuffix, nil)
	}
}

// putFile writes data to path through a temporary file in the same
// directory, so a reader sees the whole file or none. It drops write
// errors, which leave the entry uncached.
func putFile(path string, data []byte) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	f, err := os.CreateTemp(dir, tempPrefix+"*")
	if err != nil {
		return
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
}

// regularSize reports the size of the regular file at path.
func regularSize(path string) (int64, bool) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return 0, false
	}
	return info.Size(), true
}

// readRegion reads n bytes at off from the file at path. When wantSize
// is not negative, the file must hold exactly that many bytes.
func readRegion(path string, off, n, wantSize int64) ([]byte, bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	if wantSize >= 0 && info.Size() != wantSize {
		return nil, false
	}
	buf := make([]byte, n)
	if got, _ := f.ReadAt(buf, off); int64(got) != n {
		return nil, false
	}
	return buf, true
}

// cached lists the partial answers cached for one object.
type cached struct {
	missing  bool
	ranges   []rangeEntry
	suffixes []int64
}

type rangeEntry struct{ off, n int64 }

// scan lists the cache entries that sit next to path and whose names
// start with the name of path and "@".
func scan(path string) cached {
	var found cached
	dirEntries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		return found
	}
	prefix := filepath.Base(path)
	for _, dirEntry := range dirEntries {
		rest, ok := strings.CutPrefix(dirEntry.Name(), prefix)
		if !ok {
			continue
		}
		if rest == missingSuffix {
			found.missing = true
		} else if text, ok := strings.CutPrefix(rest, suffixInfix); ok {
			n, err := strconv.ParseInt(text, 10, 64)
			if err == nil && n > 0 {
				found.suffixes = append(found.suffixes, n)
			}
		} else if text, ok := strings.CutPrefix(rest, "@"); ok {
			offText, nText, ok := strings.Cut(text, "-")
			off, offErr := strconv.ParseInt(offText, 10, 64)
			n, nErr := strconv.ParseInt(nText, 10, 64)
			if ok && offErr == nil && nErr == nil && off >= 0 && n > 0 {
				found.ranges = append(found.ranges, rangeEntry{off, n})
			}
		}
	}
	return found
}

// fromRange serves [off, off+n) from the smallest cached range that
// holds it.
func fromRange(path string, c cached, off, n int64) ([]byte, bool) {
	best := rangeEntry{n: -1}
	for _, r := range c.ranges {
		covers := r.off <= off && n <= r.n && off-r.off <= r.n-n
		if covers && (best.n < 0 || r.n < best.n) {
			best = r
		}
	}
	if best.n < 0 {
		return nil, false
	}
	name := path + rangeName(best.off, best.n)
	return readRegion(name, off-best.off, n, best.n)
}

// fromSuffix serves the last n bytes from the smallest cached suffix
// that holds them.
func fromSuffix(path string, c cached, n int64) ([]byte, bool) {
	best := int64(-1)
	for _, m := range c.suffixes {
		if m >= n && (best < 0 || m < best) {
			best = m
		}
	}
	if best < 0 {
		return nil, false
	}
	return readRegion(path+suffixName(best), best-n, n, best)
}
