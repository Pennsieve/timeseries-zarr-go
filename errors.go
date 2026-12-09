package tszarr

import (
	"errors"
	"fmt"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

var (
	// ErrNotBundle reports that the store holds no bundle: the root
	// zarr.json is missing, is an array, or lacks consolidated metadata.
	ErrNotBundle = errors.New("tszarr: not a bundle")

	// ErrUnsupportedVersion reports a bundle whose major version is not 1.
	ErrUnsupportedVersion = errors.New("tszarr: unsupported bundle version")

	// ErrInvalidBundle reports a bundle that breaks the specification in
	// a way the reader detects. The message names the node.
	ErrInvalidBundle = errors.New("tszarr: invalid bundle")
)

// invalidf returns an error that matches ErrInvalidBundle.
func invalidf(format string, args ...any) error {
	args = append([]any{ErrInvalidBundle}, args...)
	return fmt.Errorf("%w: "+format, args...)
}

// nodeError adds the node path to an error from the zarr package. An
// error about the content of the node matches ErrInvalidBundle. Every other
// error, such as a store failure, keeps its identity.
func nodeError(path string, err error) error {
	if errors.Is(err, zarr.ErrInvalid) {
		return fmt.Errorf("%w: %s: %w", ErrInvalidBundle, path, err)
	}
	return fmt.Errorf("tszarr: %s: %w", path, err)
}
