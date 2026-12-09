package zarr

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// chunkMetadata returns metadata for a rank-1 array whose chunks hold
// rows elements of dtype.
func chunkMetadata(dtype DType, rows int64, zstdChunks bool) *ArrayMetadata {
	return &ArrayMetadata{
		Shape:           []int64{rows},
		DType:           dtype,
		ChunkShape:      []int64{rows},
		InnerChunkShape: []int64{rows},
		Zstd:            zstdChunks,
	}
}

func compress(t testing.TB, data []byte, options ...zstd.EOption) []byte {
	t.Helper()
	encoder, err := zstd.NewWriter(nil, options...)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	return encoder.EncodeAll(data, nil)
}

// streamCompress writes a frame with no content size in its header.
func streamCompress(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	encoder, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestCRC32CMatchesCheckValue(t *testing.T) {
	if got := crc32c([]byte("123456789")); got != 0xe3069283 {
		t.Errorf("crc32c = %#x, want 0xe3069283", got)
	}
}

func TestDecodeChunkReturnsStoredBytes(t *testing.T) {
	payload := make([]byte, 64)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	tests := []struct {
		name   string
		meta   *ArrayMetadata
		stored func(t *testing.T) []byte
	}{
		{"plain", chunkMetadata(Float32, 16, false),
			func(t *testing.T) []byte { return payload }},
		{"zstd with content size", chunkMetadata(Float32, 16, true),
			func(t *testing.T) []byte { return compress(t, payload) }},
		{"zstd without content size", chunkMetadata(Float32, 16, true),
			func(t *testing.T) []byte { return streamCompress(t, payload) }},
		{"zstd with checksum", chunkMetadata(Float32, 16, true),
			func(t *testing.T) []byte {
				return compress(t, payload, zstd.WithEncoderCRC(true))
			}},
		{"zstd best level", chunkMetadata(Float32, 16, true),
			func(t *testing.T) []byte {
				return compress(t, payload,
					zstd.WithEncoderLevel(zstd.SpeedBestCompression))
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stored := tt.stored(t)
			original := append([]byte(nil), stored...)
			got, err := tt.meta.DecodeChunk(stored)
			if err != nil {
				t.Fatalf("DecodeChunk: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Errorf("decoded bytes differ from the payload")
			}
			if len(got) > 0 && len(stored) > 0 && &got[0] == &stored[0] {
				t.Error("result aliases the stored bytes")
			}
			if !bytes.Equal(stored, original) {
				t.Error("DecodeChunk changed the stored bytes")
			}
		})
	}
}

func TestDecodeChunkRejectsBadChunks(t *testing.T) {
	payload := make([]byte, 64)
	frame := compress(t, payload)
	corrupt := append([]byte(nil), frame...)
	corrupt[len(corrupt)/2] ^= 0xff
	checksummed := compress(t, payload, zstd.WithEncoderCRC(true))
	checksummed[len(checksummed)-1] ^= 0xff
	tests := []struct {
		name string
		meta *ArrayMetadata
		data []byte
	}{
		{"plain too short", chunkMetadata(Float32, 16, false), payload[:60]},
		{"plain too long", chunkMetadata(Float32, 16, false),
			append(append([]byte(nil), payload...), 0)},
		{"zstd empty", chunkMetadata(Float32, 16, true), nil},
		{"zstd not a frame", chunkMetadata(Float32, 16, true), payload},
		{"zstd declared size differs", chunkMetadata(Float32, 32, true),
			frame},
		{"zstd streamed size differs", chunkMetadata(Float32, 32, true),
			streamCompress(t, payload)},
		{"zstd truncated", chunkMetadata(Float32, 16, true),
			frame[:len(frame)-3]},
		{"zstd bad checksum", chunkMetadata(Float32, 16, true), checksummed},
		{"zstd two frames", chunkMetadata(Float32, 16, true),
			append(append([]byte(nil), frame...), frame...)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.meta.DecodeChunk(tt.data)
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("DecodeChunk error = %v, want ErrInvalid", err)
			}
		})
	}
	// A corrupt body either fails to decode or decodes to other bytes.
	meta := chunkMetadata(Float32, 16, true)
	got, err := meta.DecodeChunk(corrupt)
	if err == nil && bytes.Equal(got, payload) {
		t.Error("a corrupt frame decoded to the original payload")
	}
}

func TestDecodeChunkCapsExpansion(t *testing.T) {
	// A frame that declares no content size expands past the chunk size.
	big := make([]byte, 1<<20)
	meta := chunkMetadata(Uint8, 16, true)
	if _, err := meta.DecodeChunk(streamCompress(t, big)); !errors.Is(err,
		ErrInvalid) {
		t.Errorf("DecodeChunk error = %v, want ErrInvalid", err)
	}
}

func TestDecodeChunkIsSafeForConcurrentUse(t *testing.T) {
	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte(i)
	}
	meta := chunkMetadata(Uint8, 4096, true)
	frame := compress(t, payload)
	errs := make(chan error, 16)
	for range 16 {
		go func() {
			got, err := meta.DecodeChunk(frame)
			if err == nil && !bytes.Equal(got, payload) {
				err = errors.New("decoded bytes differ")
			}
			errs <- err
		}()
	}
	for range 16 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}

// eachElementPath runs fn once with the reinterpreting path and once with
// the portable path. The tests that use it must not run in parallel.
func eachElementPath(t *testing.T, fn func(t *testing.T)) {
	t.Helper()
	host := littleEndianHost
	t.Cleanup(func() { littleEndianHost = host })
	for _, path := range []struct {
		name   string
		little bool
	}{{"reinterpret", true}, {"portable", false}} {
		t.Run(path.name, func(t *testing.T) {
			if path.little && !host {
				t.Skip("the host is not little-endian")
			}
			littleEndianHost = path.little
			fn(t)
		})
	}
}

func TestDecodeElementsReadsLittleEndian(t *testing.T) {
	eachElementPath(t, func(t *testing.T) {
		t.Run("float32", func(t *testing.T) {
			want := []float32{0, -1.5, 3.25e10, float32(math.Inf(1))}
			src := make([]byte, 4*len(want))
			for i, v := range want {
				binary.LittleEndian.PutUint32(src[4*i:], math.Float32bits(v))
			}
			got := make([]float32, len(want))
			decodeElements(got, src)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
		t.Run("float32 NaN keeps its bits", func(t *testing.T) {
			src := []byte{0x00, 0x00, 0xc0, 0x7f}
			got := make([]float32, 1)
			decodeElements(got, src)
			if math.Float32bits(got[0]) != 0x7fc00000 {
				t.Errorf("bits %#x", math.Float32bits(got[0]))
			}
		})
		t.Run("int64", func(t *testing.T) {
			want := []int64{0, -1, math.MaxInt64, math.MinInt64}
			src := make([]byte, 8*len(want))
			for i, v := range want {
				binary.LittleEndian.PutUint64(src[8*i:], uint64(v))
			}
			got := make([]int64, len(want))
			decodeElements(got, src)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
		t.Run("uint32", func(t *testing.T) {
			got := make([]uint32, 2)
			decodeElements(got, []byte{1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff})
			want := []uint32{1, math.MaxUint32}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
		t.Run("uint16", func(t *testing.T) {
			got := make([]uint16, 2)
			decodeElements(got, []byte{0x34, 0x12, 0xff, 0xff})
			if want := []uint16{0x1234, 0xffff}; !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
		t.Run("uint8", func(t *testing.T) {
			got := make([]uint8, 3)
			decodeElements(got, []byte{9, 8, 7})
			if want := []uint8{9, 8, 7}; !reflect.DeepEqual(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	})
}

func TestDecodeChunkIntoStaysInsideItsDestination(t *testing.T) {
	payload := make([]byte, 64)
	for i := range payload {
		payload[i] = byte(i*7 + 1)
	}
	meta := chunkMetadata(Float32, 16, true)
	stored := map[string][]byte{
		"with content size":    compress(t, payload),
		"without content size": streamCompress(t, payload),
		"too long":             compress(t, append(payload, payload...)),
	}
	for name, data := range stored {
		t.Run(name, func(t *testing.T) {
			// The sentinel bytes before and after dst must survive.
			buf := bytes.Repeat([]byte{0xaa}, 3*len(payload))
			dst := buf[len(payload) : 2*len(payload)]
			err := meta.decodeChunkInto(dst, data)
			if name == "too long" {
				if err == nil {
					t.Error("accepted a frame longer than the chunk")
				}
			} else if err != nil || !bytes.Equal(dst, payload) {
				t.Errorf("decode = %v, bytes equal %v", err,
					bytes.Equal(dst, payload))
			}
			for i, b := range buf {
				outside := i < len(payload) || i >= 2*len(payload)
				if outside && b != 0xaa {
					t.Fatalf("byte %d outside dst changed to %#x", i, b)
				}
			}
		})
	}
}
