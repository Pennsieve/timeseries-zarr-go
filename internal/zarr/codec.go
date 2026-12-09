package zarr

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"sync"
	"unsafe"

	"github.com/klauspost/compress/zstd"
)

// Element is the set of Go types an array can decode into.
type Element interface {
	float32 | int64 | uint32 | uint16 | uint8
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func crc32c(data []byte) uint32 { return crc32.Checksum(data, castagnoli) }

// zstdDecoder is shared by every array. Its decoded size is capped at
// MaxChunkBytes, so a frame cannot expand past the largest chunk.
var zstdDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderMaxMemory(MaxChunkBytes))
})

// DecodeChunk returns the little-endian element bytes of one inner chunk
// from its stored bytes. The result holds exactly ChunkBytes bytes and does
// not alias data.
func (m *ArrayMetadata) DecodeChunk(data []byte) ([]byte, error) {
	if !m.Zstd {
		if want := m.ChunkBytes(); int64(len(data)) != want {
			return nil, invalidf("chunk has %d bytes, expected %d",
				len(data), want)
		}
		return append([]byte(nil), data...), nil
	}
	out := make([]byte, m.ChunkBytes())
	if err := m.decodeChunkInto(out, data); err != nil {
		return nil, err
	}
	return out, nil
}

// decodeChunkInto decodes the stored bytes of one inner chunk into dst,
// which must hold exactly ChunkBytes bytes. It does not write outside dst.
func (m *ArrayMetadata) decodeChunkInto(dst, data []byte) error {
	want := int64(len(dst))
	if !m.Zstd {
		if int64(len(data)) != want {
			return invalidf("chunk has %d bytes, expected %d", len(data),
				want)
		}
		copy(dst, data)
		return nil
	}
	var header zstd.Header
	if err := header.Decode(data); err != nil {
		return invalidf("chunk is not a zstd frame: %v", err)
	}
	if header.HasFCS && header.FrameContentSize != uint64(want) {
		return invalidf("chunk decodes to %d bytes, expected %d",
			header.FrameContentSize, want)
	}
	decoder, err := zstdDecoder()
	if err != nil {
		return invalidf("zstd decoder: %v", err)
	}
	decoded, err := decoder.DecodeAll(data, dst[:0:len(dst)])
	if err != nil {
		return invalidf("chunk does not decode as zstd: %v", err)
	}
	if int64(len(decoded)) != want {
		return invalidf("chunk decodes to %d bytes, expected %d",
			len(decoded), want)
	}
	if want > 0 && &decoded[0] != &dst[0] {
		copy(dst, decoded)
	}
	return nil
}

// littleEndianHost reports whether the host stores multibyte integers in
// little-endian order. Tests clear it to run the portable path.
var littleEndianHost = binary.NativeEndian.Uint16([]byte{1, 0}) == 1

// elementBytes returns the memory of s as bytes. The result aliases s and
// has the byte order of the host.
//
// This is the one place that reinterprets memory. Every Element has no
// pointers and no padding, and a byte slice has no alignment need, so the
// view is valid.
func elementBytes[T Element](s []T) []byte {
	var zero T
	return unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(s))),
		len(s)*int(unsafe.Sizeof(zero)))
}

// decodeElements converts little-endian bytes into dst. The length of src
// must be len(dst) times the element size.
func decodeElements[T Element](dst []T, src []byte) {
	if littleEndianHost {
		copy(elementBytes(dst), src)
		return
	}
	decodeElementsPortable(dst, src)
}

// decodeElementsPortable converts little-endian bytes into dst one element
// at a time, on a host of any byte order.
func decodeElementsPortable[T Element](dst []T, src []byte) {
	switch d := any(dst).(type) {
	case []float32:
		for i := range d {
			d[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[4*i:]))
		}
	case []int64:
		for i := range d {
			d[i] = int64(binary.LittleEndian.Uint64(src[8*i:]))
		}
	case []uint32:
		for i := range d {
			d[i] = binary.LittleEndian.Uint32(src[4*i:])
		}
	case []uint16:
		for i := range d {
			d[i] = binary.LittleEndian.Uint16(src[2*i:])
		}
	case []uint8:
		copy(d, src)
	}
}
