package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// FileStore reads objects from files below a directory. A key maps to
// the file at the same slash-separated path below the directory on
// every operating system.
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
	f, _, err := s.open(ctx, "get", key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("store: get %q: %w", key, err)
	}
	return data, nil
}

// GetRange implements [Store]. It rejects keys that are absolute, hold
// a ".." element, or hold a backslash.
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

// open validates key and ctx, then opens the file and reports its size.
func (s *FileStore) open(
	ctx context.Context, op, key string,
) (*os.File, int64, error) {
	if err := checkKey(key); err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(key)))
	if err != nil {
		return nil, 0, openError(op, key, err)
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
