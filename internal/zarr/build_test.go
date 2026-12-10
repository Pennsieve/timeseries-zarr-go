package zarr

import (
	"encoding/binary"
	"math"
	"testing"
)

// layout describes a synthetic array that buildArray writes to a memStore
// under the node path "arr".
type layout struct {
	rows, width int64 // width 0 makes a rank 1 array
	chunkRows   int64
	perShard    int64 // inner chunks per shard, 0 for an unsharded array
	zstd        bool
	reverse     bool  // store the chunks of a shard in reverse order
	workerBytes int64 // ArrayMetadata.workerBytes

	missingChunk func(chunk int64) bool // chunk is a global chunk number
	absentShard  func(shard int64) bool // an unsharded chunk is a shard
	emptyShard   func(shard int64) bool // an index with no chunk
}

func (l layout) rowWidth() int64 { return max(l.width, 1) }

func (l layout) shardChunks() int64 { return max(l.perShard, 1) }

func appendElement[T Element](b []byte, v T) []byte {
	switch x := any(v).(type) {
	case float32:
		return binary.LittleEndian.AppendUint32(b, math.Float32bits(x))
	case int64:
		return binary.LittleEndian.AppendUint64(b, uint64(x))
	case uint32:
		return binary.LittleEndian.AppendUint32(b, x)
	case uint16:
		return binary.LittleEndian.AppendUint16(b, x)
	case uint8:
		return append(b, x)
	}
	return b
}

func bitsOf[T Element](v T) uint64 {
	switch x := any(v).(type) {
	case float32:
		return uint64(math.Float32bits(x))
	case int64:
		return uint64(x)
	case uint32:
		return uint64(x)
	case uint16:
		return uint64(x)
	case uint8:
		return uint64(x)
	}
	return 0
}

// fillOf returns the fill value that buildArray gives an array of T.
func fillOf[T Element]() T {
	var zero T
	if _, ok := any(zero).(float32); ok {
		return any(float32(math.NaN())).(T)
	}
	return zero
}

// buildArray writes an array to a memStore and returns its metadata. A row
// past the end of the array in the last chunk holds the fill value.
func buildArray[T Element](t testing.TB, l layout,
	value func(row, col int64) T) (*ArrayMetadata, *memStore) {
	t.Helper()
	fill := fillOf[T]()
	meta := &ArrayMetadata{
		Shape:           []int64{l.rows},
		DType:           dtypeOf[T](),
		ChunkShape:      []int64{l.shardChunks() * l.chunkRows},
		InnerChunkShape: []int64{l.chunkRows},
		Sharded:         l.perShard > 0,
		Zstd:            l.zstd,
		FillBits:        bitsOf(fill),
		workerBytes:     l.workerBytes,
	}
	if l.width > 0 {
		meta.Shape = append(meta.Shape, l.width)
		meta.ChunkShape = append(meta.ChunkShape, l.width)
		meta.InnerChunkShape = append(meta.InnerChunkShape, l.width)
	}
	s := newMemStore()
	chunks := (l.rows + l.chunkRows - 1) / l.chunkRows
	shards := (chunks + l.shardChunks() - 1) / l.shardChunks()
	for shard := range shards {
		if l.absentShard != nil && l.absentShard(shard) {
			continue
		}
		var body, table []byte
		offsets := make([][2]uint64, l.shardChunks())
		order := make([]int64, 0, l.shardChunks())
		for slot := range l.shardChunks() {
			order = append(order, slot)
		}
		if l.reverse {
			for i, j := 0, len(order)-1; i < j; i, j = i+1, j-1 {
				order[i], order[j] = order[j], order[i]
			}
		}
		for i := range offsets {
			offsets[i] = [2]uint64{none, none}
		}
		for _, slot := range order {
			chunk := shard*l.shardChunks() + slot
			if chunk >= chunks || (l.missingChunk != nil &&
				l.missingChunk(chunk)) ||
				(l.emptyShard != nil && l.emptyShard(shard)) {
				continue
			}
			var raw []byte
			for r := chunk * l.chunkRows; r < (chunk+1)*l.chunkRows; r++ {
				for c := range l.rowWidth() {
					v := fill
					if r < l.rows {
						v = value(r, c)
					}
					raw = appendElement(raw, v)
				}
			}
			stored := raw
			if l.zstd {
				stored = compress(t, raw)
			}
			offsets[slot] = [2]uint64{uint64(len(body)), uint64(len(stored))}
			body = append(body, stored...)
		}
		if l.perShard == 0 {
			if len(body) > 0 {
				s.objects[objectName(meta, shard)] = body
			}
			continue
		}
		table = encodeIndex(offsets)
		s.objects[objectName(meta, shard)] = append(body, table...)
	}
	return meta, s
}

func objectName(m *ArrayMetadata, n int64) string {
	a := &Array{path: "arr", meta: m}
	return a.objectKey(n)
}

// expected returns the rows a full read of the array returns.
func expected[T Element](l layout, value func(row, col int64) T) []T {
	fill := fillOf[T]()
	var want []T
	chunkOf := func(row int64) int64 { return row / l.chunkRows }
	for r := range l.rows {
		chunk := chunkOf(r)
		shard := chunk / l.shardChunks()
		gone := (l.missingChunk != nil && l.missingChunk(chunk)) ||
			(l.absentShard != nil && l.absentShard(shard)) ||
			(l.emptyShard != nil && l.emptyShard(shard))
		for c := range l.rowWidth() {
			if gone {
				want = append(want, fill)
			} else {
				want = append(want, value(r, c))
			}
		}
	}
	return want
}

func sameElements[T Element](got, want []T) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if bitsOf(got[i]) != bitsOf(want[i]) {
			return false
		}
	}
	return true
}
