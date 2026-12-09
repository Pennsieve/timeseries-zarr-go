package zarr

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
)

// requestsByKey groups the requests of a counting store by shard key.
func requestsByKey(c *testutil.CountingStore, key string) []string {
	var out []string
	for _, r := range c.ByKey(key) {
		out = append(out, r.String())
	}
	return out
}

func TestReadRowsRequestPatternCold(t *testing.T) {
	// 160 rows in 20 chunks of 8 rows, 4 chunks per shard: 5 shards of 32
	// rows. Each shard object is "arr/c/N".
	base := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	suffix := func(key string) string {
		return testutil.Request{Method: "GetSuffix", Key: key,
			N: 4*16 + 4}.String()
	}
	get := func(key string) string {
		return testutil.Request{Method: "Get", Key: key}.String()
	}
	tests := []struct {
		name        string
		l           layout
		start, stop int64
		// want maps a shard key to its requests. A range request is
		// written as "range" and checked against the index below.
		want map[string][]string
	}{
		{"every shard whole", base, 0, 160, map[string][]string{
			"arr/c/0": {get("arr/c/0")}, "arr/c/1": {get("arr/c/1")},
			"arr/c/2": {get("arr/c/2")}, "arr/c/3": {get("arr/c/3")},
			"arr/c/4": {get("arr/c/4")},
		}},
		{"part of one shard", base, 8, 24, map[string][]string{
			"arr/c/0": {suffix("arr/c/0"), "range"},
		}},
		{"partial edges and whole middle", base, 8, 100,
			map[string][]string{
				"arr/c/0": {suffix("arr/c/0"), "range"},
				"arr/c/1": {get("arr/c/1")},
				"arr/c/2": {get("arr/c/2")},
				"arr/c/3": {suffix("arr/c/3"), "range"},
			}},
		{"first chunk of a shard", base, 32, 33, map[string][]string{
			"arr/c/1": {suffix("arr/c/1"), "range"},
		}},
		{"chunks in reverse order",
			layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true,
				reverse: true}, 8, 24,
			map[string][]string{
				"arr/c/0": {suffix("arr/c/0"), "range"},
			}},
		{"missing chunk needs no range",
			layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true,
				missingChunk: func(c int64) bool { return c == 1 }}, 8, 16,
			map[string][]string{"arr/c/0": {suffix("arr/c/0")}}},
		{"absent shard read by suffix",
			layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true,
				absentShard: func(s int64) bool { return s == 0 }}, 0, 8,
			map[string][]string{"arr/c/0": {suffix("arr/c/0")}}},
		{"absent shard read whole",
			layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true,
				absentShard: func(s int64) bool { return s == 0 }}, 0, 32,
			map[string][]string{"arr/c/0": {get("arr/c/0")}}},
		{"partial last shard uses the index",
			layout{rows: 150, chunkRows: 8, perShard: 4, zstd: true},
			128, 150, map[string][]string{
				"arr/c/4": {suffix("arr/c/4"), "range"},
			}},
		{"unsharded array reads each chunk whole",
			layout{rows: 40, chunkRows: 8, zstd: true}, 4, 20,
			map[string][]string{
				"arr/c/0": {get("arr/c/0")}, "arr/c/1": {get("arr/c/1")},
				"arr/c/2": {get("arr/c/2")},
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta, mem := buildArray(t, tt.l, floatValue)
			counting := testutil.NewCountingStore(mem)
			arr := newTestReader(counting, 4).Array("arr", meta)
			got := make([]float32, tt.stop-tt.start)
			if err := ReadRows(context.Background(), arr, tt.start, tt.stop,
				got); err != nil {
				t.Fatal(err)
			}
			total := 0
			for key, want := range tt.want {
				requests := requestsByKey(counting, key)
				total += len(requests)
				if len(requests) != len(want) {
					t.Errorf("%s: requests %q, want %q", key, requests, want)
					continue
				}
				for i, w := range want {
					if w == "range" {
						w = expectedRange(t, tt.l, mem, meta, key, tt.start,
							tt.stop)
					}
					if requests[i] != w {
						t.Errorf("%s request %d = %q, want %q", key, i,
							requests[i], w)
					}
				}
			}
			if counting.Len() != total {
				t.Errorf("requests %v, want only the shards %v",
					counting.Requests(), tt.want)
			}
		})
	}
}

// expectedRange returns the range request that reads the chunks of one shard
// that rows [start, stop) touch: from the lowest offset to the highest end.
func expectedRange(t *testing.T, l layout, mem *memStore, meta *ArrayMetadata,
	key string, start, stop int64) string {
	t.Helper()
	object := mem.objects[key]
	slots := int(meta.SlotsPerShard())
	index, err := ParseShardIndex(object[len(object)-slotBytes*slots-
		checksumBytes:], slots)
	if err != nil {
		t.Fatal(err)
	}
	shard, err := strconv.ParseInt(strings.TrimPrefix(key, "arr/c/"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	base := shard * meta.ChunkShape[0]
	lo, hi := max(start, base), min(stop, base+meta.ChunkShape[0])
	first := int((lo - base) / l.chunkRows)
	end := int((hi - base + l.chunkRows - 1) / l.chunkRows)
	from, to, ok := index.Span(first, end)
	if !ok {
		t.Fatalf("%s: no chunk in slots [%d, %d)", key, first, end)
	}
	return testutil.Request{Method: "GetRange", Key: key, Off: from,
		N: to - from}.String()
}

func TestReadRowsRangeCoversOnlyTheNeededChunks(t *testing.T) {
	l := layout{rows: 160, chunkRows: 8, perShard: 4, zstd: true}
	meta, mem := buildArray(t, l, floatValue)
	counting := testutil.NewCountingStore(mem)
	arr := newTestReader(counting, 4).Array("arr", meta)
	if err := ReadRows(context.Background(), arr, 8, 24,
		make([]float32, 16)); err != nil {
		t.Fatal(err)
	}
	object := mem.objects["arr/c/0"]
	index, err := ParseShardIndex(object[len(object)-68:], 4)
	if err != nil {
		t.Fatal(err)
	}
	o1, l1, _ := index.Entry(1)
	o2, l2, _ := index.Entry(2)
	want := testutil.Request{Method: "GetRange", Key: "arr/c/0", Off: o1,
		N: o2 + l2 - o1}
	got := counting.ByKey("arr/c/0")
	if len(got) != 2 || got[1] != want {
		t.Errorf("requests %v, want a range %v after the suffix", got, want)
	}
	if o1+l1 != o2 {
		t.Errorf("chunks 1 and 2 are not adjacent: %d+%d, %d", o1, l1, o2)
	}
	if got[0].Method != "GetSuffix" {
		t.Errorf("first request is %s, want GetSuffix", got[0].Method)
	}
}
