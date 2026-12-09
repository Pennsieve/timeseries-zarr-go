package zarr

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

func TestReadRowsRejectsBadArguments(t *testing.T) {
	l := layout{rows: 20, width: 2, chunkRows: 8, perShard: 2, zstd: true}
	meta, s := buildArray(t, l, floatValue)
	arr := newTestReader(s, 2).Array("arr", meta)
	ctx := context.Background()
	tests := []struct {
		name        string
		start, stop int64
		dst         int
		want        string
	}{
		{"negative start", -1, 2, 6, "outside"},
		{"stop before start", 5, 4, 0, "outside"},
		{"stop past the end", 0, 21, 42, "outside"},
		{"short destination", 0, 3, 5, "dst has 5"},
		{"long destination", 0, 3, 7, "dst has 7"},
		{"destination for an empty range", 3, 3, 1, "dst has 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ReadRows(ctx, arr, tt.start, tt.stop,
				make([]float32, tt.dst))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want one that holds %q", err, tt.want)
			}
		})
	}
	t.Run("wrong element type", func(t *testing.T) {
		err := ReadRows(ctx, arr, 0, 1, make([]int64, 2))
		if err == nil || !strings.Contains(err.Error(), "holds float32") {
			t.Errorf("error = %v, want one that names float32", err)
		}
	})
	t.Run("empty range reads nothing", func(t *testing.T) {
		if err := ReadRows(ctx, arr, 4, 4, []float32{}); err != nil {
			t.Error(err)
		}
		if len(s.log) != 0 {
			t.Errorf("requests %q, want none", s.log)
		}
	})
}

func TestReadRowsReportsCorruptShards(t *testing.T) {
	l := layout{rows: 24, chunkRows: 8, perShard: 3, zstd: true}
	tests := []struct {
		name   string
		mutate func(object []byte) []byte
		want   string
	}{
		{"index checksum mismatch", func(o []byte) []byte {
			o[len(o)-1] ^= 0xff
			return o
		}, "CRC-32C"},
		{"index entry changed under its checksum", func(o []byte) []byte {
			o[len(o)-52] ^= 1
			return o
		}, "CRC-32C"},
		{"shard shorter than its index", func(o []byte) []byte {
			return o[len(o)-10:]
		}, "index"},
		{"chunk bytes corrupt", func(o []byte) []byte {
			for i := range 4 {
				o[i] ^= 0xff
			}
			return o
		}, "chunk 0"},
	}
	for _, tt := range tests {
		for _, window := range []struct {
			name string
			stop int64
		}{
			{"whole shard", 24}, {"one chunk", 8},
		} {
			t.Run(tt.name+" "+window.name, func(t *testing.T) {
				meta, s := buildArray(t, l, floatValue)
				key := objectName(meta, 0)
				s.objects[key] = tt.mutate(s.objects[key])
				arr := newTestReader(s, 2).Array("arr", meta)
				err := ReadRows(context.Background(), arr, 0, window.stop,
					make([]float32, window.stop))
				if !errors.Is(err, ErrInvalid) ||
					!strings.Contains(err.Error(), tt.want) {
					t.Fatalf("error = %v, want ErrInvalid that holds %q",
						err, tt.want)
				}
			})
		}
	}
}

func TestReadRowsReportsAChunkOutsideTheFetchedBytes(t *testing.T) {
	l := layout{rows: 24, chunkRows: 8, perShard: 3, zstd: true}
	meta, s := buildArray(t, l, floatValue)
	key := objectName(meta, 0)
	object := s.objects[key]
	// Move the index entry of slot 0 past the end of the shard.
	table := slotBytes*3 + checksumBytes
	entries := [][2]uint64{{uint64(len(object)), 40}, {0, 10}, {10, 10}}
	s.objects[key] = append(append([]byte(nil), object[:len(object)-table]...),
		encodeIndex(entries)...)
	arr := newTestReader(s, 2).Array("arr", meta)

	err := ReadRows(context.Background(), arr, 0, 24, make([]float32, 24))
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(),
		"chunk 0 lies at bytes") {
		t.Errorf("whole shard: error = %v, want a chunk outside the fetched "+
			"bytes", err)
	}
	if err := ReadRows(context.Background(), arr, 0, 8,
		make([]float32, 8)); err == nil {
		t.Error("one chunk: no error for a range past the end of the shard")
	}
}

// shortStore returns one byte fewer than it is asked for by GetRange.
type shortStore struct{ store.Store }

func (s shortStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	data, err := s.Store.GetRange(ctx, key, off, n)
	if err != nil || len(data) == 0 {
		return data, err
	}
	return data[:len(data)-1], nil
}

func TestReadRowsRejectsAShortRange(t *testing.T) {
	l := layout{rows: 24, chunkRows: 8, perShard: 3, zstd: true}
	meta, s := buildArray(t, l, floatValue)
	arr := newTestReader(shortStore{s}, 2).Array("arr", meta)
	err := ReadRows(context.Background(), arr, 0, 8, make([]float32, 8))
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("error = %v, want ErrInvalid", err)
	}
}

func TestReadRowsRejectsAChunkOfTheWrongSize(t *testing.T) {
	l := layout{rows: 8, chunkRows: 8, zstd: false}
	meta, s := buildArray(t, l, floatValue)
	s.objects[objectName(meta, 0)] = []byte{1, 2, 3}
	arr := newTestReader(s, 2).Array("arr", meta)
	err := ReadRows(context.Background(), arr, 0, 8, make([]float32, 8))
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("error = %v, want ErrInvalid", err)
	}
}

func TestReadRowsPassesStoreErrorsThrough(t *testing.T) {
	l := layout{rows: 70, chunkRows: 8, perShard: 3, zstd: true}
	meta, s := buildArray(t, l, floatValue)
	failing := &failStore{Store: s, key: objectName(meta, 1),
		err: store.ErrForbidden}
	arr := newTestReader(failing, 3).Array("arr", meta)
	err := ReadRows(context.Background(), arr, 0, 70, make([]float32, 70))
	if !errors.Is(err, store.ErrForbidden) {
		t.Errorf("error = %v, want store.ErrForbidden", err)
	}
	if errors.Is(err, ErrInvalid) {
		t.Errorf("error %v matches ErrInvalid", err)
	}
}

// failStore returns err for every request that names key.
type failStore struct {
	store.Store
	key string
	err error
}

func (f *failStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.Get(ctx, key)
}

func (f *failStore) GetRange(ctx context.Context, key string, off,
	n int64) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.GetRange(ctx, key, off, n)
}

func (f *failStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	if key == f.key {
		return nil, f.err
	}
	return f.Store.GetSuffix(ctx, key, n)
}
