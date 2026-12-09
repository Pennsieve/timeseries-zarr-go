package zarr

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

// missingEntry is the offset and the length of a slot that holds no chunk.
const missingEntry = math.MaxUint64

type shardEntry struct {
	offset, length uint64
}

func (e shardEntry) missing() bool {
	return e.offset == missingEntry && e.length == missingEntry
}

// ShardIndex holds the location of every inner chunk of one shard.
type ShardIndex struct {
	entries []shardEntry
}

// ParseShardIndex checks and decodes a shard index. The data is the index
// table of 16 bytes per slot followed by its CRC-32C, which is the last
// 16*slots+4 bytes of the shard object.
//
// A slot whose offset and length are both 2^64-1 holds no chunk. The
// offset plus the length of every other slot must not exceed 2^63-1.
func ParseShardIndex(data []byte, slots int) (*ShardIndex, error) {
	if slots < 1 || slots > (MaxIndexBytes-checksumBytes)/slotBytes {
		return nil, invalidf("shard index has %d slots, expected 1 to %d",
			slots, (MaxIndexBytes-checksumBytes)/slotBytes)
	}
	table := slotBytes * slots
	if len(data) != table+checksumBytes {
		return nil, invalidf("shard index has %d bytes, expected %d for %d "+
			"slots", len(data), table+checksumBytes, slots)
	}
	stored := binary.LittleEndian.Uint32(data[table:])
	if actual := crc32c(data[:table]); stored != actual {
		return nil, invalidf("shard index has CRC-32C %#08x, expected %#08x "+
			"from its entries", stored, actual)
	}
	entries := make([]shardEntry, slots)
	for i := range entries {
		e := shardEntry{
			offset: binary.LittleEndian.Uint64(data[slotBytes*i:]),
			length: binary.LittleEndian.Uint64(data[slotBytes*i+8:]),
		}
		if !e.missing() && (e.offset > math.MaxInt64 ||
			e.length > math.MaxInt64-e.offset) {
			return nil, invalidf("shard index slot %d at offset %d with "+
				"length %d ends past %d", i, e.offset, e.length,
				int64(math.MaxInt64))
		}
		entries[i] = e
	}
	return &ShardIndex{entries: entries}, nil
}

// FetchShardIndex reads the index of the shard stored under key. It reads
// the last 16*slots+4 bytes of the object. An absent shard returns an
// error that matches store.ErrNotFound.
func FetchShardIndex(ctx context.Context, s store.Store, key string,
	slots int) (*ShardIndex, error) {
	n := int64(slotBytes*slots + checksumBytes)
	data, err := s.GetSuffix(ctx, key, n)
	if err != nil {
		return nil, fmt.Errorf("zarr: read shard index of %q: %w", key, err)
	}
	index, err := ParseShardIndex(data, slots)
	if err != nil {
		return nil, fmt.Errorf("%q: %w", key, err)
	}
	return index, nil
}

// Len returns the number of slots.
func (x *ShardIndex) Len() int { return len(x.entries) }

// Bytes returns the size of the encoded index with its checksum.
func (x *ShardIndex) Bytes() int64 {
	return int64(slotBytes*len(x.entries) + checksumBytes)
}

// Entry returns the byte offset and length of the chunk in slot. It
// reports false when the slot holds no chunk or is out of range.
func (x *ShardIndex) Entry(slot int) (offset, length int64, ok bool) {
	if slot < 0 || slot >= len(x.entries) || x.entries[slot].missing() {
		return 0, 0, false
	}
	e := x.entries[slot]
	return int64(e.offset), int64(e.length), true
}

// Span returns the smallest byte range [start, end) of the shard object
// that holds every present chunk in slots [first, stop). The chunks may lie
// in any order. It reports false when no slot in the range holds a chunk.
func (x *ShardIndex) Span(first, stop int) (start, end int64, ok bool) {
	first = max(first, 0)
	stop = min(stop, len(x.entries))
	for slot := first; slot < stop; slot++ {
		offset, length, present := x.Entry(slot)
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
