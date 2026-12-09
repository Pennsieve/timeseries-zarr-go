package zarr

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

const none = math.MaxUint64

// encodeIndex returns the index table of (offset, length) pairs and its
// checksum.
func encodeIndex(entries [][2]uint64) []byte {
	table := make([]byte, 0, slotBytes*len(entries)+checksumBytes)
	for _, e := range entries {
		table = binary.LittleEndian.AppendUint64(table, e[0])
		table = binary.LittleEndian.AppendUint64(table, e[1])
	}
	return binary.LittleEndian.AppendUint32(table, crc32c(table))
}

func TestParseShardIndexReadsEntries(t *testing.T) {
	data := encodeIndex([][2]uint64{
		{100, 50}, {none, none}, {0, 100}, {150, 10},
	})
	index, err := ParseShardIndex(data, 4)
	if err != nil {
		t.Fatalf("ParseShardIndex: %v", err)
	}
	if index.Len() != 4 || index.Bytes() != int64(len(data)) {
		t.Errorf("Len=%d Bytes=%d, want 4 and %d", index.Len(),
			index.Bytes(), len(data))
	}
	entries := []struct {
		slot           int
		offset, length int64
		ok             bool
	}{
		{0, 100, 50, true}, {1, 0, 0, false}, {2, 0, 100, true},
		{3, 150, 10, true}, {4, 0, 0, false}, {-1, 0, 0, false},
	}
	for _, want := range entries {
		offset, length, ok := index.Entry(want.slot)
		if offset != want.offset || length != want.length || ok != want.ok {
			t.Errorf("Entry(%d) = %d, %d, %v; want %d, %d, %v", want.slot,
				offset, length, ok, want.offset, want.length, want.ok)
		}
	}
}

func TestShardIndexSpan(t *testing.T) {
	index, err := ParseShardIndex(encodeIndex([][2]uint64{
		{100, 50}, {none, none}, {0, 100}, {150, 10}, {none, none},
	}), 5)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name        string
		first, stop int
		start, end  int64
		ok          bool
	}{
		{"one chunk", 0, 1, 100, 150, true},
		{"chunks out of order", 0, 3, 0, 150, true},
		{"all slots", 0, 5, 0, 160, true},
		{"skips a missing slot", 1, 4, 0, 160, true},
		{"only missing slots", 4, 5, 0, 0, false},
		{"one missing slot", 1, 2, 0, 0, false},
		{"empty range", 2, 2, 0, 0, false},
		{"range past the slots", 3, 9, 150, 160, true},
		{"negative first", -3, 1, 100, 150, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start, end, ok := index.Span(tt.first, tt.stop)
			if start != tt.start || end != tt.end || ok != tt.ok {
				t.Errorf("Span(%d, %d) = %d, %d, %v; want %d, %d, %v",
					tt.first, tt.stop, start, end, ok, tt.start, tt.end,
					tt.ok)
			}
		})
	}
}

func TestParseShardIndexRejectsBadIndexes(t *testing.T) {
	good := encodeIndex([][2]uint64{{0, 10}, {none, none}})
	flipTable := append([]byte(nil), good...)
	flipTable[3] ^= 1
	flipChecksum := append([]byte(nil), good...)
	flipChecksum[len(flipChecksum)-1] ^= 1
	tests := []struct {
		name  string
		data  []byte
		slots int
	}{
		{"checksum mismatch from a table byte", flipTable, 2},
		{"checksum mismatch from a checksum byte", flipChecksum, 2},
		{"too short", good[:len(good)-1], 2},
		{"too long", append(append([]byte(nil), good...), 0), 2},
		{"wrong slot count", good, 3},
		{"zero slots", encodeIndex(nil), 0},
		{"negative slots", good, -1},
		{"too many slots", good, MaxIndexBytes},
		{"empty", nil, 2},
		{"offset and length overflow",
			encodeIndex([][2]uint64{{math.MaxInt64, 1}}), 1},
		{"offset past int64",
			encodeIndex([][2]uint64{{1 << 63, 0}}), 1},
		{"length past int64",
			encodeIndex([][2]uint64{{0, 1 << 63}}), 1},
		{"half missing slot",
			encodeIndex([][2]uint64{{none, 5}}), 1},
		{"half missing slot with zero length",
			encodeIndex([][2]uint64{{none, 0}}), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseShardIndex(tt.data, tt.slots)
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("ParseShardIndex error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestParseShardIndexAcceptsLargestEntry(t *testing.T) {
	data := encodeIndex([][2]uint64{{math.MaxInt64 - 1, 1}})
	if _, err := ParseShardIndex(data, 1); err != nil {
		t.Errorf("ParseShardIndex: %v", err)
	}
}

// shardObject is one shard file of a sharded array in testdata.
type shardObject struct {
	path  string
	slots int
	data  []byte
}

// shardObjects returns every shard file of every sharded array in testdata.
func shardObjects(t testing.TB) []shardObject {
	t.Helper()
	var objects []shardObject
	for _, path := range arrayFiles(t) {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		meta, err := ParseArrayMetadata(data)
		if err != nil {
			t.Fatal(err)
		}
		if !meta.Sharded {
			continue
		}
		dir := filepath.Dir(path)
		err = filepath.WalkDir(filepath.Join(dir, "c"), func(p string,
			d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			object, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			objects = append(objects, shardObject{p,
				int(meta.SlotsPerShard()), object})
			return nil
		})
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
	}
	return objects
}

func TestParseShardIndexReadsTestdataShards(t *testing.T) {
	objects := shardObjects(t)
	if len(objects) < 100 {
		t.Fatalf("found %d shards in testdata, want at least 100",
			len(objects))
	}
	for _, shard := range objects {
		table := slotBytes*shard.slots + checksumBytes
		if len(shard.data) < table {
			t.Errorf("%s: %d bytes, shorter than its index", shard.path,
				len(shard.data))
			continue
		}
		index, err := ParseShardIndex(shard.data[len(shard.data)-table:],
			shard.slots)
		if err != nil {
			t.Errorf("%s: %v", shard.path, err)
			continue
		}
		limit := int64(len(shard.data) - table)
		for slot := range index.Len() {
			offset, length, ok := index.Entry(slot)
			if ok && offset+length > limit {
				t.Errorf("%s: slot %d ends at %d, past the data at %d",
					shard.path, slot, offset+length, limit)
			}
		}
	}
}

func TestFetchShardIndexReadsTheSuffix(t *testing.T) {
	want := encodeIndex([][2]uint64{{0, 3}, {none, none}})
	s := newMemStore()
	s.objects["a/c/0"] = append([]byte("abc"), want...)
	index, err := FetchShardIndex(context.Background(), s, "a/c/0", 2)
	if err != nil {
		t.Fatalf("FetchShardIndex: %v", err)
	}
	if index.Len() != 2 {
		t.Errorf("Len = %d, want 2", index.Len())
	}
	if len(s.log) != 1 || s.log[0] != "suffix a/c/0 36" {
		t.Errorf("requests %q, want one suffix of 36 bytes", s.log)
	}
}

func TestFetchShardIndexReportsAbsentAndShortShards(t *testing.T) {
	s := newMemStore()
	s.objects["short"] = []byte("abc")
	ctx := context.Background()
	if _, err := FetchShardIndex(ctx, s, "absent", 2); !errors.Is(err,
		store.ErrNotFound) {
		t.Errorf("absent shard: error = %v, want store.ErrNotFound", err)
	}
	if _, err := FetchShardIndex(ctx, s, "short", 2); !errors.Is(err,
		ErrInvalid) {
		t.Errorf("short shard: error = %v, want ErrInvalid", err)
	}
	bad := encodeIndex([][2]uint64{{0, 3}, {none, none}})
	bad[0] ^= 1
	s.objects["corrupt"] = bad
	if _, err := FetchShardIndex(ctx, s, "corrupt", 2); !errors.Is(err,
		ErrInvalid) {
		t.Errorf("corrupt shard: error = %v, want ErrInvalid", err)
	}
}

func TestFetchShardIndexReadsFileStore(t *testing.T) {
	dir := filepath.Join(testutil.Testdata(t), "sample.zarr")
	s := store.NewFileStore(dir)
	index, err := FetchShardIndex(context.Background(), s, "3/raw/c/0", 3)
	if err != nil {
		t.Fatal(err)
	}
	object, err := os.ReadFile(filepath.Join(dir, "3", "raw", "c", "0"))
	if err != nil {
		t.Fatal(err)
	}
	want, err := ParseShardIndex(object[len(object)-52:], 3)
	if err != nil {
		t.Fatal(err)
	}
	for slot := range 3 {
		o1, l1, ok1 := index.Entry(slot)
		o2, l2, ok2 := want.Entry(slot)
		if o1 != o2 || l1 != l2 || ok1 != ok2 {
			t.Errorf("slot %d differs", slot)
		}
	}
}

func FuzzShardIndex(f *testing.F) {
	for _, shard := range shardObjects(f) {
		table := slotBytes*shard.slots + checksumBytes
		if len(shard.data) >= table && shard.slots <= math.MaxUint16 {
			f.Add(shard.data[len(shard.data)-table:], uint16(shard.slots))
		}
	}
	f.Add(encodeIndex([][2]uint64{{0, 3}, {none, none}}), uint16(2))
	f.Fuzz(func(t *testing.T, data []byte, slots uint16) {
		index, err := ParseShardIndex(data, int(slots))
		if err != nil {
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("error %v does not match ErrInvalid", err)
			}
			return
		}
		if index.Len() != int(slots) || index.Bytes() != int64(len(data)) {
			t.Fatalf("Len=%d Bytes=%d for %d slots and %d bytes",
				index.Len(), index.Bytes(), slots, len(data))
		}
		pairs := make([][2]uint64, index.Len())
		for slot := range pairs {
			offset, length, ok := index.Entry(slot)
			pairs[slot] = [2]uint64{none, none}
			if ok {
				if offset < 0 || length < 0 || offset+length < offset {
					t.Fatalf("slot %d has offset %d and length %d", slot,
						offset, length)
				}
				pairs[slot] = [2]uint64{uint64(offset), uint64(length)}
			}
		}
		if !bytes.Equal(encodeIndex(pairs), data) {
			t.Fatal("entries do not encode back to the input")
		}
		if start, end, ok := index.Span(0, index.Len()); ok && start > end {
			t.Fatalf("span [%d, %d) is reversed", start, end)
		}
	})
}
