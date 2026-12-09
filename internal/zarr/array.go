package zarr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// DefaultMaxConcurrentReads is the number of shards a Reader fetches at
// once when ReaderOptions leaves the limit unset.
const DefaultMaxConcurrentReads = 8

// ReaderOptions configures a Reader.
type ReaderOptions struct {
	// MaxConcurrentReads limits the shard fetches that run at once across
	// every array of the Reader. A value below 1 selects
	// DefaultMaxConcurrentReads.
	MaxConcurrentReads int
}

// Reader reads arrays from one store. The arrays of a Reader share its
// concurrency limit. A Reader is safe for concurrent use.
type Reader struct {
	store store.Store
	slots chan struct{}
}

// NewReader returns a Reader over s. A nil opts selects the defaults.
func NewReader(s store.Store, opts *ReaderOptions) *Reader {
	var o ReaderOptions
	if opts != nil {
		o = *opts
	}
	if o.MaxConcurrentReads < 1 {
		o.MaxConcurrentReads = DefaultMaxConcurrentReads
	}
	return &Reader{
		store: s,
		slots: make(chan struct{}, o.MaxConcurrentReads),
	}
}

// Array is an array of a store, read by whole rows.
type Array struct {
	reader *Reader
	path   string
	meta   *ArrayMetadata
}

// Array returns the array at the node path in the store of r. The path has
// no leading or trailing slash, and is empty for the root node.
func (r *Reader) Array(path string, meta *ArrayMetadata) *Array {
	return &Array{reader: r, path: path, meta: meta}
}

// Path returns the node path of the array.
func (a *Array) Path() string { return a.path }

// Metadata returns the parsed metadata of the array. The caller must not
// change it.
func (a *Array) Metadata() *ArrayMetadata { return a.meta }

// dtypeOf returns the DType that stores T.
func dtypeOf[T Element]() DType {
	var zero T
	switch any(zero).(type) {
	case float32:
		return Float32
	case int64:
		return Int64
	case uint32:
		return Uint32
	case uint16:
		return Uint16
	}
	return Uint8
}

// fillValue returns the fill value of an array as a T.
func fillValue[T Element](bits uint64) T {
	var value T
	switch p := any(&value).(type) {
	case *float32:
		*p = math.Float32frombits(uint32(bits))
	case *int64:
		*p = int64(bits)
	case *uint32:
		*p = uint32(bits)
	case *uint16:
		*p = uint16(bits)
	case *uint8:
		*p = uint8(bits)
	}
	return value
}

// ReadRows reads rows [start, stop) of a into dst, in row-major order. The
// length of dst must be the number of rows times the elements of a row, and
// T must be the element type of the array.
//
// A chunk that the store does not hold reads as the fill value, as does
// every chunk of an absent shard. A shard fetch failure, a corrupt index,
// or a corrupt chunk returns an error. The shards that the rows touch are
// fetched concurrently.
func ReadRows[T Element](ctx context.Context, a *Array, start, stop int64,
	dst []T) error {
	m := a.meta
	if want := dtypeOf[T](); m.DType != want {
		return fmt.Errorf("zarr: array %q holds %s, not %s", a.path, m.DType,
			want)
	}
	if start < 0 || stop < start || stop > m.Shape[0] {
		return fmt.Errorf("zarr: array %q rows [%d, %d) lie outside [0, %d]",
			a.path, start, stop, m.Shape[0])
	}
	width := m.RowWidth()
	if stop-start > math.MaxInt64/width ||
		int64(len(dst)) != (stop-start)*width {
		return fmt.Errorf("zarr: array %q rows [%d, %d) hold %d elements "+
			"of %d per row, dst has %d", a.path, start, stop,
			(stop-start)*width, width, len(dst))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if start == stop {
		return nil
	}
	shardRows := m.ChunkShape[0]
	first, last := start/shardRows, (stop-1)/shardRows
	return a.reader.forEach(ctx, int(last-first+1),
		func(ctx context.Context, i int) error {
			return readShard(ctx, a, first+int64(i), start, stop, dst)
		})
}

// readShard reads the part of rows [start, stop) that lies in a shard and
// writes it to dst, which holds rows [start, stop).
func readShard[T Element](ctx context.Context, a *Array, shard, start,
	stop int64, dst []T) error {
	m := a.meta
	base := shard * m.ChunkShape[0]
	chunkRows := m.ChunkRows()
	lo, hi := max(start, base), min(stop, base+m.ChunkShape[0])
	first := int((lo - base) / chunkRows)
	end := int((hi - base + chunkRows - 1) / chunkRows)
	chunks, err := a.loadChunks(ctx, shard, first, end)
	if err != nil {
		return err
	}
	width := m.RowWidth()
	fill := fillValue[T](m.FillBits)
	rowBytes := width * int64(m.DType.Size())
	for k, chunk := range chunks {
		from := base + int64(first+k)*chunkRows
		rowLo, rowHi := max(lo, from), min(hi, from+chunkRows)
		out := dst[(rowLo-start)*width : (rowHi-start)*width]
		if chunk == nil {
			for i := range out {
				out[i] = fill
			}
			continue
		}
		decodeElements(out, chunk[(rowLo-from)*rowBytes:(rowHi-from)*rowBytes])
	}
	return nil
}

// objectKey returns the store key of shard n, or of chunk n when the array
// is not sharded.
func (a *Array) objectKey(n int64) string {
	var b strings.Builder
	if a.path != "" {
		b.WriteString(a.path)
		b.WriteByte('/')
	}
	b.WriteString("c/")
	b.WriteString(strconv.FormatInt(n, 10))
	for range a.meta.Rank() - 1 {
		b.WriteString("/0")
	}
	return b.String()
}

// loadChunks returns the decoded chunks in slots [first, end) of a shard.
// A chunk that the store does not hold is nil.
func (a *Array) loadChunks(ctx context.Context, shard int64, first,
	end int) ([][]byte, error) {
	out := make([][]byte, end-first)
	if err := a.reader.acquire(ctx); err != nil {
		return nil, err
	}
	defer a.reader.release()

	key := a.objectKey(shard)
	m := a.meta
	if !m.Sharded {
		data, err := a.reader.store.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("zarr: read chunk %q: %w", key, err)
		}
		out[0], err = m.DecodeChunk(data)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", key, err)
		}
		return out, nil
	}

	slots := int(m.SlotsPerShard())
	var index *ShardIndex
	var data []byte
	var dataOffset int64
	if first == 0 && end == slots {
		whole, err := a.reader.store.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("zarr: read shard %q: %w", key, err)
		}
		index, err = indexFromObject(whole, slots)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", key, err)
		}
		data = whole
	} else {
		var err error
		index, err = FetchShardIndex(ctx, a.reader.store, key, slots)
		if errors.Is(err, store.ErrNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		start, stop, ok := index.Span(first, end)
		if !ok {
			return out, nil
		}
		data, err = a.reader.store.GetRange(ctx, key, start, stop-start)
		if errors.Is(err, store.ErrNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("zarr: read shard %q: %w", key, err)
		}
		if int64(len(data)) != stop-start {
			return nil, invalidf("%q: range of %d bytes returned %d bytes",
				key, stop-start, len(data))
		}
		dataOffset = start
	}
	for slot := first; slot < end; slot++ {
		offset, length, ok := index.Entry(slot)
		if !ok {
			continue
		}
		from, to := offset-dataOffset, offset-dataOffset+length
		if from < 0 || to > int64(len(data)) {
			return nil, invalidf("%q: chunk %d lies at bytes [%d, %d) and "+
				"the fetched bytes are [%d, %d)", key, slot, offset,
				offset+length, dataOffset, dataOffset+int64(len(data)))
		}
		chunk, err := m.DecodeChunk(data[from:to])
		if err != nil {
			return nil, fmt.Errorf("%q chunk %d: %w", key, slot, err)
		}
		out[slot-first] = chunk
	}
	return out, nil
}

// indexFromObject parses the index at the end of a whole shard object.
func indexFromObject(object []byte, slots int) (*ShardIndex, error) {
	table := slotBytes*slots + checksumBytes
	if len(object) < table {
		return nil, invalidf("shard has %d bytes, fewer than the %d of its "+
			"index", len(object), table)
	}
	return ParseShardIndex(object[len(object)-table:], slots)
}

func (r *Reader) acquire(ctx context.Context) error {
	select {
	case r.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Reader) release() { <-r.slots }

// forEach runs fn for every index in [0, n) and waits for all of them. It
// starts at most one goroutine for each shard fetch that the Reader
// allows at once. The first error cancels the context of the others and is
// the result.
func (r *Reader) forEach(ctx context.Context, n int,
	fn func(ctx context.Context, i int) error) error {
	if n == 1 {
		return fn(ctx, 0)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		next  atomic.Int64
	)
	for range min(n, cap(r.slots)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				if err := fn(ctx, i); err != nil {
					once.Do(func() {
						first = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}
