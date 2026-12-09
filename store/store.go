package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strings"
)

// Store reads byte ranges of named objects. The caller owns every
// returned slice.
type Store interface {
	// Get returns the whole object stored under key.
	Get(ctx context.Context, key string) ([]byte, error)

	// GetRange returns the n bytes that start at byte off. It returns
	// an error when the object ends before off+n. A zero n returns an
	// empty slice.
	GetRange(ctx context.Context, key string, off, n int64) ([]byte, error)

	// GetSuffix returns the last n bytes of the object. It returns the
	// whole object when the object is shorter than n. A zero n returns
	// an empty slice.
	GetSuffix(ctx context.Context, key string, n int64) ([]byte, error)
}

var (
	// ErrNotFound reports that no object exists under a key.
	ErrNotFound = errors.New("store: object not found")

	// ErrForbidden reports that the server refused access to an
	// object.
	ErrForbidden = errors.New("store: access forbidden")
)

// checkKey rejects keys that are empty, absolute, hold a backslash, or
// hold a ".." element.
func checkKey(key string) error {
	switch {
	case key == "":
		return invalidKey(key, "empty")
	case strings.HasPrefix(key, "/") || filepath.IsAbs(key) ||
		filepath.VolumeName(key) != "":
		return invalidKey(key, "absolute")
	case strings.Contains(key, `\`):
		return invalidKey(key, "holds a backslash")
	}
	for _, element := range strings.Split(key, "/") {
		if element == ".." {
			return invalidKey(key, `holds a ".." element`)
		}
	}
	return nil
}

func invalidKey(key, reason string) error {
	return fmt.Errorf("store: invalid key %q: %s", key, reason)
}

func checkRange(op, key string, off, n int64) error {
	if off < 0 || n < 0 {
		return fmt.Errorf("store: %s %q: negative offset %d or length %d",
			op, key, off, n)
	}
	if off > math.MaxInt64-n {
		return fmt.Errorf("store: %s %q: range %d+%d overflows",
			op, key, off, n)
	}
	return nil
}

func errShortRange(op, key string, off, n, size int64) error {
	return fmt.Errorf("store: %s %q: range %d+%d exceeds object size %d: %w",
		op, key, off, n, size, io.ErrUnexpectedEOF)
}
