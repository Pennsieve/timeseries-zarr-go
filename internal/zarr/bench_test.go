package zarr

import (
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/klauspost/compress/zstd"
)

const (
	// benchChunkRows is the length of an inner chunk of the benchmark
	// bundle, in rows.
	benchChunkRows = 8192

	// benchShardChunks is the number of inner chunks of a shard of about
	// 16 MiB at benchChunkRows float32 rows per chunk.
	benchShardChunks = 512
)

// benchSamples returns n quantized samples of noise on a sine, which
// compress about as well as a recorded signal.
func benchSamples(n int) []float32 {
	rng := rand.New(rand.NewPCG(1, 2))
	out := make([]float32, n)
	for i := range out {
		v := 100*math.Sin(2*math.Pi*float64(i)/3000) + 20*rng.NormFloat64()
		out[i] = float32(math.Round(v*4) / 4)
	}
	return out
}

func benchChunkBytes(n int) []byte {
	raw := make([]byte, 0, 4*n)
	for _, v := range benchSamples(n) {
		raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(v))
	}
	return raw
}

func BenchmarkDecodeChunk(b *testing.B) {
	raw := benchChunkBytes(benchChunkRows)
	for _, tc := range []struct {
		name string
		zstd bool
	}{{"zstd", true}, {"raw", false}} {
		b.Run(tc.name, func(b *testing.B) {
			meta := chunkMetadata(Float32, benchChunkRows, tc.zstd)
			stored := raw
			if tc.zstd {
				stored = compress(b, raw,
					zstd.WithEncoderLevel(zstd.SpeedDefault))
			}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				out, err := meta.DecodeChunk(stored)
				if err != nil {
					b.Fatal(err)
				}
				benchSink += int64(len(out))
			}
			b.ReportMetric(float64(benchChunkRows)*float64(b.N)/
				b.Elapsed().Seconds(), "samples/s")
		})
	}
}

func BenchmarkDecodeElements(b *testing.B) {
	raw := benchChunkBytes(benchChunkRows)
	b.Run("float32", func(b *testing.B) {
		dst := make([]float32, benchChunkRows)
		b.SetBytes(int64(len(raw)))
		for b.Loop() {
			decodeElements(dst, raw)
		}
		benchSink += int64(len(dst))
	})
	b.Run("int64", func(b *testing.B) {
		dst := make([]int64, benchChunkRows/2)
		b.SetBytes(int64(len(raw)))
		for b.Loop() {
			decodeElements(dst, raw)
		}
		benchSink += int64(len(dst))
	})
}

func BenchmarkParseShardIndex(b *testing.B) {
	entries := make([][2]uint64, benchShardChunks)
	var offset uint64
	for i := range entries {
		entries[i] = [2]uint64{offset, 20000}
		offset += 20000
	}
	data := encodeIndex(entries)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		index, err := ParseShardIndex(data, benchShardChunks)
		if err != nil {
			b.Fatal(err)
		}
		benchSink += int64(index.Len())
	}
}

// BenchmarkReadRows reads a sharded zstd array from memory with no chunk
// cache, so it measures the fetch plan, the decode, and the copy.
func BenchmarkReadRows(b *testing.B) {
	const rows = 4 * benchChunkRows * 16
	samples := benchSamples(rows)
	l := layout{rows: rows, chunkRows: benchChunkRows, perShard: 16,
		zstd: true}
	meta, s := buildArray(b, l, func(row, _ int64) float32 {
		return samples[row]
	})
	arr := newTestReader(s, 8).Array("arr", meta)
	dst := make([]float32, rows)
	ctx := context.Background()
	b.SetBytes(4 * rows)
	b.ReportAllocs()
	for b.Loop() {
		if err := ReadRows(ctx, arr, 0, rows, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(),
		"samples/s")
	benchSink += int64(dst[0])
}

// benchSink keeps the work of a benchmark from being optimized away.
var benchSink int64
