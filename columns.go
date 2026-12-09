package tszarr

import (
	"context"
	"fmt"
	"math"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// maxReadElements is the most array elements that one column read
// returns. A request for more is an error.
const maxReadElements = 1 << 26

// readElements returns the number of elements in rows [start, stop) of an
// array of the given shape. It fails when the rows hold more than
// maxReadElements elements. The count cannot overflow.
func readElements(path string, shape []int64, start, stop int64) (int64,
	error) {
	if start < 0 || stop < start {
		return 0, fmt.Errorf("tszarr: %s: rows [%d, %d) are not a range",
			path, start, stop)
	}
	tooLarge := func() error {
		return fmt.Errorf("tszarr: %s: rows [%d, %d) hold more than %d "+
			"elements; read a narrower window", path, start, stop,
			maxReadElements)
	}
	n := stop - start
	if n > maxReadElements {
		return 0, tooLarge()
	}
	for _, width := range shape[1:] {
		if width > 0 && n > maxReadElements/width {
			return 0, tooLarge()
		}
		n *= width
	}
	return n, nil
}

// arrayElements returns the number of elements in rows [start, stop) of a,
// as readElements does.
func arrayElements(a *zarr.Array, start, stop int64) (int64, error) {
	return readElements(a.Path(), a.Metadata().Shape, start, stop)
}

// readCounts reads rows [start, stop) of an integer array as uint32 values
// in row-major order. A value outside the range of uint32 is an invalid
// bundle.
func readCounts(ctx context.Context, a *zarr.Array, start,
	stop int64) ([]uint32, error) {
	n, err := arrayElements(a, start, stop)
	if err != nil {
		return nil, err
	}
	switch a.Metadata().DType {
	case zarr.Uint32:
		out := make([]uint32, n)
		if err := zarr.ReadRows(ctx, a, start, stop, out); err != nil {
			return nil, nodeError(a.Path(), err)
		}
		return out, nil
	case zarr.Uint16:
		return readWidened[uint16](ctx, a, start, stop, n)
	case zarr.Uint8:
		return readWidened[uint8](ctx, a, start, stop, n)
	case zarr.Int64:
		return readInt64Counts(ctx, a, start, stop, n)
	}
	return nil, invalidf("%s: counts must be integers, got dtype %s",
		a.Path(), a.Metadata().DType)
}

// readWidened reads an array of a narrow unsigned type as uint32 values.
func readWidened[T uint8 | uint16](ctx context.Context, a *zarr.Array,
	start, stop, n int64) ([]uint32, error) {
	narrow := make([]T, n)
	if err := zarr.ReadRows(ctx, a, start, stop, narrow); err != nil {
		return nil, nodeError(a.Path(), err)
	}
	out := make([]uint32, n)
	for i, v := range narrow {
		out[i] = uint32(v)
	}
	return out, nil
}

// readInt64Counts reads an array of int64 values as uint32 values.
func readInt64Counts(ctx context.Context, a *zarr.Array, start, stop,
	n int64) ([]uint32, error) {
	wide := make([]int64, n)
	if err := zarr.ReadRows(ctx, a, start, stop, wide); err != nil {
		return nil, nodeError(a.Path(), err)
	}
	out := make([]uint32, n)
	for i, v := range wide {
		if v < 0 || v > math.MaxUint32 {
			return nil, invalidf("%s: count %d at element %d does not fit "+
				"in 32 bits", a.Path(), v, start*a.Metadata().RowWidth()+
				int64(i))
		}
		out[i] = uint32(v)
	}
	return out, nil
}

// readIntegers reads rows [start, stop) of an integer array as int64
// values in row-major order.
func readIntegers(ctx context.Context, a *zarr.Array, start,
	stop int64) ([]int64, error) {
	n, err := arrayElements(a, start, stop)
	if err != nil {
		return nil, err
	}
	switch a.Metadata().DType {
	case zarr.Int64:
		out := make([]int64, n)
		if err := zarr.ReadRows(ctx, a, start, stop, out); err != nil {
			return nil, nodeError(a.Path(), err)
		}
		return out, nil
	case zarr.Uint32:
		return widenIntegers[uint32](ctx, a, start, stop, n)
	case zarr.Uint16:
		return widenIntegers[uint16](ctx, a, start, stop, n)
	case zarr.Uint8:
		return widenIntegers[uint8](ctx, a, start, stop, n)
	}
	return nil, invalidf("%s: values must be integers, got dtype %s",
		a.Path(), a.Metadata().DType)
}

// widenIntegers reads an array of an unsigned type as int64 values.
func widenIntegers[T uint8 | uint16 | uint32](ctx context.Context,
	a *zarr.Array, start, stop, n int64) ([]int64, error) {
	narrow := make([]T, n)
	if err := zarr.ReadRows(ctx, a, start, stop, narrow); err != nil {
		return nil, nodeError(a.Path(), err)
	}
	out := make([]int64, n)
	for i, v := range narrow {
		out[i] = int64(v)
	}
	return out, nil
}

// readBytes reads rows [start, stop) of a uint8 array in row-major order.
func readBytes(ctx context.Context, a *zarr.Array, start,
	stop int64) ([]byte, error) {
	n, err := arrayElements(a, start, stop)
	if err != nil {
		return nil, err
	}
	out := make([]byte, n)
	if err := zarr.ReadRows(ctx, a, start, stop, out); err != nil {
		return nil, nodeError(a.Path(), err)
	}
	return out, nil
}
