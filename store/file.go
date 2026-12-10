package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
)

// FileStore reads objects from files below a directory. A key maps to
// the file at the same slash-separated path below the directory on
// every operating system. Every method rejects a key that is absolute,
// holds a ".." element, or holds a backslash.
type FileStore struct {
	dir string
}

// NewFileStore returns a FileStore rooted at dir.
func NewFileStore(dir string) *FileStore {
	return &FileStore{dir: dir}
}

// Get implements [Store]. It returns [ErrNotFound] when the file does
// not exist or is a directory.
func (s *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	f, size, err := s.open(ctx, "get", key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := readAll(f, size)
	if err != nil {
		return nil, fmt.Errorf("store: get %q: %w", key, err)
	}
	return data, nil
}

// GetRange implements [Store].
func (s *FileStore) GetRange(
	ctx context.Context, key string, off, n int64,
) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := checkRange("get range", key, off, n); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	if n > statFirstBytes {
		return s.getLargeRange(ctx, key, off, n)
	}
	f, err := s.openFile(ctx, "get range", key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	if got, err := f.ReadAt(buf, off); int64(got) != n {
		return nil, rangeError(f, "get range", key, off, n, err)
	}
	return buf, nil
}

// statFirstBytes is the largest range that GetRange allocates before it
// knows the size of the file.
const statFirstBytes = 64 << 20

// getLargeRange reads a range after it has checked the range against the
// size of the file, so that a request past the end allocates nothing.
func (s *FileStore) getLargeRange(
	ctx context.Context, key string, off, n int64,
) ([]byte, error) {
	f, size, err := s.open(ctx, "get range", key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if n > size || off > size-n {
		return nil, errShortRange("get range", key, off, n, size)
	}
	return readFullAt(f, "get range", key, off, n)
}

// rangeError explains why a read of n bytes at off failed. GetRange does
// not stat the file before it reads, so a short read of a directory or of
// a file that is too small gets its error here.
func rangeError(
	f *os.File, op, key string, off, n int64, err error,
) error {
	if info, statErr := f.Stat(); statErr == nil {
		if info.IsDir() {
			return fmt.Errorf("store: %s %q: %w", op, key, ErrNotFound)
		}
		if n > info.Size() || off > info.Size()-n {
			return errShortRange(op, key, off, n, info.Size())
		}
	}
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return fmt.Errorf("store: %s %q: %w", op, key, err)
}

// GetSuffix implements [Store].
func (s *FileStore) GetSuffix(
	ctx context.Context, key string, n int64,
) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := checkRange("get suffix", key, 0, n); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == 0 {
		return []byte{}, nil
	}
	f, size, err := s.open(ctx, "get suffix", key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	n = min(n, size)
	return readFullAt(f, "get suffix", key, size-n, n)
}

// openFile validates key and ctx, then opens the file.
func (s *FileStore) openFile(
	ctx context.Context, op, key string,
) (*os.File, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(key)))
	if err != nil {
		return nil, openError(op, key, err)
	}
	return f, nil
}

// open is openFile and also reports the size of the file.
func (s *FileStore) open(
	ctx context.Context, op, key string,
) (*os.File, int64, error) {
	f, err := s.openFile(ctx, op, key)
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, fmt.Errorf("store: %s %q: %w", op, key, err)
	}
	if info.IsDir() {
		f.Close()
		return nil, 0, fmt.Errorf("store: %s %q: %w", op, key, ErrNotFound)
	}
	return f, info.Size(), nil
}

func openError(op, key string, err error) error {
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return fmt.Errorf("store: %s %q: %w", op, key, ErrNotFound)
	}
	return fmt.Errorf("store: %s %q: %w", op, key, err)
}

func readFullAt(
	f *os.File, op, key string, off, n int64,
) ([]byte, error) {
	buf := make([]byte, n)
	got, err := f.ReadAt(buf, off)
	if int64(got) == n {
		return buf, nil
	}
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return nil, fmt.Errorf("store: %s %q: %w", op, key, err)
}

// readAll reads f to its end. It allocates for size bytes, the size that
// the file had when it was opened, and grows only if the file is larger.
func readAll(f *os.File, size int64) ([]byte, error) {
	buf := make([]byte, 0, size+1)
	for {
		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, 512)
		}
		n, err := f.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return buf, err
		}
	}
}
