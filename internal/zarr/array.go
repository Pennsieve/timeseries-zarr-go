package zarr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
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

	// ChunkCacheBytes is the byte budget of the cache of decoded chunks.
	// A value of 0 or less turns the cache off.
	ChunkCacheBytes int64
}

type (
	indexKey struct {
		path  string
		shard int64
	}
	chunkKey struct {
		path  string
		chunk int64
	}
	loadKey struct {
		path       string
		shard      int64
		first, end int
	}
)

// Reader reads arrays from one store. The arrays of a Reader share its
// concurrency limit and its caches, which key an array by its node path. A
// Reader is safe for concurrent use.
//
// The cache of shard indexes and the cache of decoded chunks never expire,
// so a Reader suits a store whose objects do not change. A load that fails
// is not cached. Concurrent loads of the same shard bytes share one fetch.
type Reader struct {
	store      store.Store
	slots      chan struct{}
	indexes    *lru[indexKey, *ShardIndex]
	chunks     *lru[chunkKey, []byte]
	indexLoads flight[indexKey, *ShardIndex]
	chunkLoads flight[loadKey, [][]byte]
}

// NewReader returns a Reader over s. A nil opts selects
// DefaultMaxConcurrentReads and DefaultChunkCacheBytes.
func NewReader(s store.Store, opts *ReaderOptions) *Reader {
	o := ReaderOptions{ChunkCacheBytes: DefaultChunkCacheBytes}
	if opts != nil {
		o = *opts
	}
	if o.MaxConcurrentReads < 1 {
		o.MaxConcurrentReads = DefaultMaxConcurrentReads
	}
	return &Reader{
		store:   s,
		slots:   make(chan struct{}, o.MaxConcurrentReads),
		indexes: newLRU[indexKey, *ShardIndex](ShardIndexCacheBytes),
		chunks:  newLRU[chunkKey, []byte](o.ChunkCacheBytes),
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
	if a.reader.chunks.budget <= 0 && littleEndianHost {
		return readShardDirect(ctx, a, shard, first, end, lo, hi, start, dst)
	}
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

// readShardDirect reads rows [lo, hi) of a shard, which lie in the slots
// [first, end), into dst, which holds rows starting at start. It is
// readShard for a Reader without a chunk cache. A chunk that the rows cover
// whole decodes into dst, and any other chunk decodes into a buffer first.
// The host must be little-endian.
func readShardDirect[T Element](ctx context.Context, a *Array, shard int64,
	first, end int, lo, hi, start int64, dst []T) error {
	m := a.meta
	stored, err := a.loadStored(ctx, shard, first, end)
	if err != nil {
		return err
	}
	d := directDecoder[T]{
		array: a, shard: shard, first: first, lo: lo, hi: hi, start: start,
		dst: dst, stored: stored,
		chunkRows: m.ChunkRows(),
		fill:      fillValue[T](m.FillBits),
	}
	if workers := m.workersFor(len(stored), storedLen(stored)); workers > 1 {
		return d.decodeParallel(workers)
	}
	for k := range stored {
		if err := d.decode(k); err != nil {
			return err
		}
	}
	return nil
}

// minWorkerBytes is the fewest bytes of work that a goroutine decodes when
// a shard decodes on several goroutines. Less work than this costs more to
// start than it saves.
const minWorkerBytes = 8 << 10

// directDecoder decodes the chunks of one shard into the rows of dst.
type directDecoder[T Element] struct {
	array         *Array
	shard         int64
	first         int // slot of stored[0]
	lo, hi, start int64
	dst           []T
	stored        [][]byte
	chunkRows     int64
	fill          T
}

// decode decodes the chunk of stored[k].
func (d *directDecoder[T]) decode(k int) error {
	m := d.array.meta
	data := d.stored[k]
	width := m.RowWidth()
	from := d.shard*m.ChunkShape[0] + int64(d.first+k)*d.chunkRows
	rowLo, rowHi := max(d.lo, from), min(d.hi, from+d.chunkRows)
	out := d.dst[(rowLo-d.start)*width : (rowHi-d.start)*width]
	switch {
	case data == nil:
		for i := range out {
			out[i] = d.fill
		}
	case rowLo == from && rowHi == from+d.chunkRows:
		if err := m.decodeChunkInto(elementBytes(out), data); err != nil {
			return d.array.chunkError(d.shard, d.first+k, err)
		}
	default:
		chunk, err := m.DecodeChunk(data)
		if err != nil {
			return d.array.chunkError(d.shard, d.first+k, err)
		}
		rowBytes := width * int64(m.DType.Size())
		skip, upTo := (rowLo-from)*rowBytes, (rowHi-from)*rowBytes
		decodeElements(out, chunk[skip:upTo])
	}
	return nil
}

// decodeParallel decodes every chunk with the given number of goroutines.
func (d *directDecoder[T]) decodeParallel(workers int) error {
	// The copy keeps d on the stack of the caller, which the serial path
	// uses.
	shared := *d
	return forRanges(len(shared.stored), workers, shared.decode)
}

// workersFor returns the number of goroutines that decode n chunks that
// hold storedBytes bytes together. It is 1 for chunks that are not
// compressed, and when the work is too small to split. The work is the
// larger of the stored bytes and a sixteenth of the decoded bytes, because
// a chunk that compresses well still costs time to expand.
func (m *ArrayMetadata) workersFor(n int, storedBytes int64) int {
	if !m.Zstd {
		return 1
	}
	work := max(storedBytes, int64(n)*m.ChunkBytes()/16)
	perWorker := int64(minWorkerBytes)
	if m.workerBytes > 0 {
		perWorker = m.workerBytes
	}
	return int(max(1, min(int64(runtime.GOMAXPROCS(0)), int64(n),
		work/perWorker)))
}

// storedLen returns the summed length of the chunks.
func storedLen(chunks [][]byte) int64 {
	var n int64
	for _, c := range chunks {
		n += int64(len(c))
	}
	return n
}

// forRanges runs fn for every index in [0, n) on the given number of
// goroutines, each on a contiguous range. It returns the error of the
// lowest index that failed.
func forRanges(n, workers int, fn func(k int) error) error {
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := w * n / workers; k < (w+1)*n/workers; k++ {
				if errs[w] = fn(k); errs[w] != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// chunkError adds the location of a chunk to the error of its decode.
func (a *Array) chunkError(shard int64, slot int, err error) error {
	key := a.objectKey(shard)
	if !a.meta.Sharded {
		return fmt.Errorf("%q: %w", key, err)
	}
	return fmt.Errorf("%q chunk %d: %w", key, slot, err)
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
// A chunk that the store does not hold is nil. The caller must not change
// the chunks.
func (a *Array) loadChunks(ctx context.Context, shard int64, first,
	end int) ([][]byte, error) {
	if out, ok := a.cachedChunks(shard, first, end); ok {
		return out, nil
	}
	key := loadKey{a.path, shard, first, end}
	return a.reader.chunkLoads.do(ctx, key, func() ([][]byte, error) {
		return a.fetchChunks(ctx, shard, first, end)
	})
}

func (a *Array) chunkKey(shard int64, slot int) chunkKey {
	return chunkKey{a.path, shard*a.meta.SlotsPerShard() + int64(slot)}
}

// cachedChunks returns the chunks of the slots from the cache. It reports
// false unless the cache holds every one of them.
func (a *Array) cachedChunks(shard int64, first, end int) ([][]byte, bool) {
	out := make([][]byte, end-first)
	for slot := first; slot < end; slot++ {
		chunk, ok := a.reader.chunks.get(a.chunkKey(shard, slot))
		if !ok {
			return nil, false
		}
		out[slot-first] = chunk
	}
	return out, true
}

// loadStored returns the stored bytes of the chunks in slots [first, end)
// of a shard. A chunk that the store does not hold is nil. The caller must
// not change the bytes.
func (a *Array) loadStored(ctx context.Context, shard int64, first,
	end int) ([][]byte, error) {
	key := loadKey{a.path, shard, first, end}
	return a.reader.chunkLoads.do(ctx, key, func() ([][]byte, error) {
		r := a.reader
		if err := r.acquire(ctx); err != nil {
			return nil, err
		}
		defer r.release()
		need := make([]int, end-first)
		for i := range need {
			need[i] = first + i
		}
		return a.fetchStored(ctx, shard, first, end, need)
	})
}

// fetchChunks loads the chunks in slots [first, end) that the chunk cache
// lacks, and caches them.
func (a *Array) fetchChunks(ctx context.Context, shard int64, first,
	end int) ([][]byte, error) {
	r := a.reader
	if err := r.acquire(ctx); err != nil {
		return nil, err
	}
	defer r.release()

	out := make([][]byte, end-first)
	var need []int
	for slot := first; slot < end; slot++ {
		if chunk, ok := r.chunks.get(a.chunkKey(shard, slot)); ok {
			out[slot-first] = chunk
		} else {
			need = append(need, slot)
		}
	}
	if len(need) == 0 {
		return out, nil
	}
	stored, err := a.fetchStored(ctx, shard, first, end, need)
	if err != nil {
		return nil, err
	}
	decode := func(i int) error {
		slot := need[i]
		data := stored[slot-first]
		if data == nil {
			return nil
		}
		chunk, err := a.meta.DecodeChunk(data)
		if err != nil {
			return a.chunkError(shard, slot, err)
		}
		r.chunks.put(a.chunkKey(shard, slot), chunk, int64(len(chunk)))
		out[slot-first] = chunk
		return nil
	}
	if workers := a.meta.workersFor(len(need), storedLen(stored)); workers > 1 {
		if err := forRanges(len(need), workers, decode); err != nil {
			return nil, err
		}
		return out, nil
	}
	for i := range need {
		if err := decode(i); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// fetchStored reads the stored bytes of the chunks in the needed slots,
// which lie in [first, end). The result has one entry for each slot in
// [first, end). An entry is nil for a slot that is not needed and for a
// chunk that the store does not hold. The entries of a sharded array alias
// one buffer.
func (a *Array) fetchStored(ctx context.Context, shard int64, first,
	end int, need []int) ([][]byte, error) {
	r := a.reader
	out := make([][]byte, end-first)
	key := a.objectKey(shard)
	m := a.meta
	if !m.Sharded {
		data, err := r.store.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("zarr: read chunk %q: %w", key, err)
		}
		if data == nil {
			data = []byte{}
		}
		out[0] = data
		return out, nil
	}

	index, data, dataOffset, err := a.fetchShardBytes(ctx, key, shard, need)
	if err != nil {
		return nil, err
	}
	if index == nil {
		return out, nil
	}
	for _, slot := range need {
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
		out[slot-first] = data[from:to:to]
	}
	return out, nil
}

// fetchShardBytes returns the index of a shard and the bytes of the shard
// object that hold the chunks in the needed slots, with the offset of the
// first byte. When the index is not cached and every slot is needed, it
// reads the whole object. Otherwise it reads the index, if it is not
// cached, and one range from the lowest offset to the highest end of the
// present chunks, or no range when none is present. It returns a nil index
// when the shard object is absent.
func (a *Array) fetchShardBytes(ctx context.Context, key string, shard int64,
	need []int) (index *ShardIndex, data []byte, offset int64, err error) {
	r := a.reader
	slots := int(a.meta.SlotsPerShard())
	ikey := indexKey{a.path, shard}
	index, cached := r.indexes.get(ikey)
	if !cached && len(need) == slots {
		whole, err := r.store.Get(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, 0, nil
		}
		if err != nil {
			return nil, nil, 0, fmt.Errorf("zarr: read shard %q: %w", key,
				err)
		}
		index, err = indexFromObject(whole, slots)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("%q: %w", key, err)
		}
		r.indexes.put(ikey, index, index.Bytes())
		return index, whole, 0, nil
	}
	if !cached {
		index, err = r.indexLoads.do(ctx, ikey, func() (*ShardIndex, error) {
			if index, ok := r.indexes.get(ikey); ok {
				return index, nil
			}
			index, err := FetchShardIndex(ctx, r.store, key, slots)
			if err != nil {
				return nil, err
			}
			r.indexes.put(ikey, index, index.Bytes())
			return index, nil
		})
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, 0, nil
		}
		if err != nil {
			return nil, nil, 0, err
		}
	}
	start, end, ok := spanOf(index, need)
	if !ok {
		return index, nil, 0, nil
	}
	data, err = r.store.GetRange(ctx, key, start, end-start)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil, 0, nil
	}
	if err != nil {
		return nil, nil, 0, fmt.Errorf("zarr: read shard %q: %w", key, err)
	}
	if int64(len(data)) != end-start {
		return nil, nil, 0, invalidf("%q: range of %d bytes returned %d "+
			"bytes", key, end-start, len(data))
	}
	return index, data, start, nil
}

// spanOf returns the smallest byte range that holds the present chunks of
// the slots.
func spanOf(index *ShardIndex, slots []int) (start, end int64, ok bool) {
	for _, slot := range slots {
		offset, length, present := index.Entry(slot)
		if !present {
			continue
		}
		if !ok {
			start, end, ok = offset, offset+length, true
			continue
		}
		start = min(start, offset)
		end = max(end, offset+length)
	}
	return start, end, ok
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
