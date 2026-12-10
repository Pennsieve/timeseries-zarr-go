package zarr

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
)

const (
	// MaxIndexBytes is the largest shard index a reader accepts: the
	// 16-byte slots plus the 4-byte checksum.
	MaxIndexBytes = 64 << 20

	// MaxChunkBytes is the largest decoded inner chunk a reader accepts.
	MaxChunkBytes = 256 << 20

	slotBytes     = 16
	checksumBytes = 4
)

// ErrInvalid is wrapped by every error that reports unsupported or
// malformed metadata, a bad shard index, or a corrupt chunk.
var ErrInvalid = errors.New("zarr: invalid data")

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// DType is the element type of an array.
type DType int

// The element types an array can hold.
const (
	Float32 DType = iota + 1
	Int64
	Uint32
	Uint16
	Uint8
)

var dtypeNames = map[string]DType{
	"float32": Float32,
	"int64":   Int64,
	"uint32":  Uint32,
	"uint16":  Uint16,
	"uint8":   Uint8,
}

// String returns the Zarr name of the type.
func (d DType) String() string {
	for name, t := range dtypeNames {
		if t == d {
			return name
		}
	}
	return "DType(" + strconv.Itoa(int(d)) + ")"
}

// Size returns the bytes of one element, or 0 for an unknown type.
func (d DType) Size() int {
	switch d {
	case Float32, Uint32:
		return 4
	case Int64:
		return 8
	case Uint16:
		return 2
	case Uint8:
		return 1
	}
	return 0
}

// ArrayMetadata is the parsed zarr.json of an array.
type ArrayMetadata struct {
	// Shape is the length of each axis.
	Shape []int64

	// DType is the element type.
	DType DType

	// ChunkShape is the shape of one stored object: a shard when
	// Sharded is true, a chunk otherwise.
	ChunkShape []int64

	// InnerChunkShape is the shape of one chunk inside a shard. It
	// equals ChunkShape when Sharded is false. Axes after the first
	// span the whole array, so a chunk holds whole rows.
	InnerChunkShape []int64

	// Sharded reports whether the array uses sharding_indexed.
	Sharded bool

	// Zstd reports whether each chunk is zstd compressed.
	Zstd bool

	// FillBits is the fill value as the bits of its element type: the
	// IEEE 754 bits for float32, the two's complement value otherwise.
	FillBits uint64

	// DimensionNames holds one name per axis, empty for a null name. It
	// is nil when the array declares no names.
	DimensionNames []string

	// Attributes is the raw attributes object, or nil.
	Attributes json.RawMessage

	// workerBytes replaces minWorkerBytes when it is above 0.
	workerBytes int64
}

// Rank returns the number of axes.
func (m *ArrayMetadata) Rank() int { return len(m.Shape) }

// RowWidth returns the elements in one row: the product of the axes after
// the first.
func (m *ArrayMetadata) RowWidth() int64 {
	width := int64(1)
	for _, n := range m.Shape[1:] {
		width *= n
	}
	return width
}

// ChunkRows returns the rows of one inner chunk.
func (m *ArrayMetadata) ChunkRows() int64 { return m.InnerChunkShape[0] }

// SlotsPerShard returns the inner chunks in one shard, or 1 for an array
// that is not sharded.
func (m *ArrayMetadata) SlotsPerShard() int64 {
	return m.ChunkShape[0] / m.InnerChunkShape[0]
}

// ChunkBytes returns the decoded size of one inner chunk.
func (m *ArrayMetadata) ChunkBytes() int64 {
	return m.InnerChunkShape[0] * m.RowWidth() * int64(m.DType.Size())
}

// IndexBytes returns the size of a shard index with its checksum, or 0 for
// an array that is not sharded.
func (m *ArrayMetadata) IndexBytes() int64 {
	if !m.Sharded {
		return 0
	}
	return slotBytes*m.SlotsPerShard() + checksumBytes
}

// named is a Zarr extension point: an object with a name and an optional
// configuration, or a bare string that stands for the name alone.
type named struct {
	Name          string          `json:"name"`
	Configuration json.RawMessage `json:"configuration"`
}

func (n *named) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) > 0 && data[0] == '"' {
		return json.Unmarshal(data, &n.Name)
	}
	type plain named
	return json.Unmarshal(data, (*plain)(n))
}

type rawArray struct {
	ZarrFormat          *int64            `json:"zarr_format"`
	NodeType            string            `json:"node_type"`
	Shape               []int64           `json:"shape"`
	DataType            string            `json:"data_type"`
	ChunkGrid           *named            `json:"chunk_grid"`
	ChunkKeyEncoding    *named            `json:"chunk_key_encoding"`
	Codecs              []named           `json:"codecs"`
	FillValue           json.RawMessage   `json:"fill_value"`
	DimensionNames      []*string         `json:"dimension_names"`
	StorageTransformers []json.RawMessage `json:"storage_transformers"`
	Attributes          json.RawMessage   `json:"attributes"`
}

// ParseArrayMetadata parses the zarr.json of an array. It rejects every
// array outside the subset the package describes.
func ParseArrayMetadata(data []byte) (*ArrayMetadata, error) {
	var raw rawArray
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, invalidf("array metadata is not valid: %v", err)
	}
	if raw.ZarrFormat == nil || *raw.ZarrFormat != 3 {
		return nil, invalidf("zarr_format is not 3")
	}
	if raw.NodeType != "array" {
		return nil, invalidf("node_type is %q, expected \"array\"",
			raw.NodeType)
	}
	if len(raw.StorageTransformers) > 0 {
		return nil, invalidf("storage_transformers is not empty: %s",
			raw.StorageTransformers[0])
	}

	m := &ArrayMetadata{Shape: raw.Shape}
	if len(m.Shape) == 0 {
		return nil, invalidf("shape has no axes")
	}
	for _, n := range m.Shape {
		if n < 0 {
			return nil, invalidf("shape %v has a negative length", m.Shape)
		}
	}
	dtype, ok := dtypeNames[raw.DataType]
	if !ok {
		return nil, invalidf("unknown data_type %q", raw.DataType)
	}
	m.DType = dtype

	if err := parseGrid(m, raw.ChunkGrid); err != nil {
		return nil, err
	}
	if err := parseKeyEncoding(raw.ChunkKeyEncoding); err != nil {
		return nil, err
	}
	if err := parseCodecs(m, raw.Codecs); err != nil {
		return nil, err
	}
	if err := checkLimits(m); err != nil {
		return nil, err
	}
	fill, err := parseFill(m.DType, raw.FillValue)
	if err != nil {
		return nil, err
	}
	m.FillBits = fill

	if raw.DimensionNames != nil {
		if len(raw.DimensionNames) != len(m.Shape) {
			return nil, invalidf("dimension_names has %d names for %d axes",
				len(raw.DimensionNames), len(m.Shape))
		}
		m.DimensionNames = make([]string, len(raw.DimensionNames))
		for i, name := range raw.DimensionNames {
			if name != nil {
				m.DimensionNames[i] = *name
			}
		}
	}
	if len(raw.Attributes) > 0 && !bytes.Equal(raw.Attributes, []byte("null")) {
		m.Attributes = raw.Attributes
	}
	return m, nil
}

func parseGrid(m *ArrayMetadata, grid *named) error {
	if grid == nil || grid.Name != "regular" {
		name := ""
		if grid != nil {
			name = grid.Name
		}
		return invalidf("chunk_grid is %q, expected \"regular\"", name)
	}
	var config struct {
		ChunkShape []int64 `json:"chunk_shape"`
	}
	if err := json.Unmarshal(grid.Configuration, &config); err != nil {
		return invalidf("chunk_grid configuration is not valid: %v", err)
	}
	shape, err := checkChunkShape("chunk_grid", config.ChunkShape, m.Shape)
	if err != nil {
		return err
	}
	m.ChunkShape = shape
	m.InnerChunkShape = shape
	return nil
}

// checkChunkShape requires a positive length per axis and a first axis of
// any length. Every later axis must equal the array shape, so a chunk holds
// whole rows.
func checkChunkShape(where string, chunk, shape []int64) ([]int64, error) {
	if len(chunk) != len(shape) {
		return nil, invalidf("%s chunk_shape %v has %d axes, the array has %d",
			where, chunk, len(chunk), len(shape))
	}
	for i, n := range chunk {
		if n <= 0 {
			return nil, invalidf("%s chunk_shape %v must be positive",
				where, chunk)
		}
		if i > 0 && n != shape[i] {
			return nil, invalidf("%s chunk_shape %v must equal the "+
				"shape %v after the first axis", where, chunk, shape)
		}
	}
	return chunk, nil
}

func parseKeyEncoding(enc *named) error {
	if enc == nil || enc.Name != "default" {
		name := ""
		if enc != nil {
			name = enc.Name
		}
		return invalidf("chunk_key_encoding is %q, expected \"default\"", name)
	}
	if len(enc.Configuration) == 0 {
		return nil
	}
	var config struct {
		Separator *string `json:"separator"`
	}
	if err := json.Unmarshal(enc.Configuration, &config); err != nil {
		return invalidf("chunk_key_encoding configuration is not valid: %v",
			err)
	}
	if config.Separator != nil && *config.Separator != "/" {
		return invalidf("chunk_key_encoding separator is %q, expected \"/\"",
			*config.Separator)
	}
	return nil
}

func parseCodecs(m *ArrayMetadata, codecs []named) error {
	if len(codecs) == 0 {
		return invalidf("codecs is empty")
	}
	if codecs[0].Name != "sharding_indexed" {
		zstd, err := parseChain(m.DType, codecs)
		m.Zstd = zstd
		return err
	}
	if len(codecs) > 1 {
		return invalidf("codec %q follows sharding_indexed, expected none",
			codecs[1].Name)
	}
	var config struct {
		ChunkShape    []int64 `json:"chunk_shape"`
		Codecs        []named `json:"codecs"`
		IndexCodecs   []named `json:"index_codecs"`
		IndexLocation *string `json:"index_location"`
	}
	if err := json.Unmarshal(codecs[0].Configuration, &config); err != nil {
		return invalidf("sharding_indexed configuration is not valid: %v", err)
	}
	if config.IndexLocation != nil && *config.IndexLocation != "end" {
		return invalidf("sharding_indexed index_location is %q, expected "+
			"\"end\"", *config.IndexLocation)
	}
	if err := parseIndexCodecs(config.IndexCodecs); err != nil {
		return err
	}
	inner, err := checkChunkShape("sharding_indexed", config.ChunkShape,
		m.Shape)
	if err != nil {
		return err
	}
	if m.ChunkShape[0]%inner[0] != 0 {
		return invalidf("sharding_indexed chunk_shape %v does not divide the "+
			"chunk_grid chunk_shape %v", inner, m.ChunkShape)
	}
	zstd, err := parseChain(m.DType, config.Codecs)
	if err != nil {
		return err
	}
	m.Sharded = true
	m.Zstd = zstd
	m.InnerChunkShape = inner
	return nil
}

// parseChain checks a chain of bytes optionally followed by zstd and
// reports whether zstd is present.
func parseChain(dtype DType, codecs []named) (bool, error) {
	if len(codecs) == 0 || len(codecs) > 2 {
		return false, invalidf("codec chain has %d codecs, expected bytes "+
			"or bytes then zstd", len(codecs))
	}
	if err := checkKnown(codecs); err != nil {
		return false, err
	}
	if codecs[0].Name != "bytes" {
		return false, invalidf("codec %q starts the chain, expected \"bytes\"",
			codecs[0].Name)
	}
	if err := checkEndian(codecs[0], dtype.Size() == 1); err != nil {
		return false, err
	}
	if len(codecs) == 1 {
		return false, nil
	}
	if codecs[1].Name != "zstd" {
		return false, invalidf("codec %q follows bytes, expected \"zstd\"",
			codecs[1].Name)
	}
	return true, nil
}

func parseIndexCodecs(codecs []named) error {
	if err := checkKnown(codecs); err != nil {
		return err
	}
	if len(codecs) != 2 || codecs[0].Name != "bytes" ||
		codecs[1].Name != "crc32c" {
		return invalidf("sharding_indexed index_codecs must be bytes then "+
			"crc32c, found %d codecs", len(codecs))
	}
	return checkEndian(codecs[0], false)
}

func checkKnown(codecs []named) error {
	for _, c := range codecs {
		switch c.Name {
		case "bytes", "zstd", "crc32c", "sharding_indexed":
		default:
			return invalidf("unknown codec %q", c.Name)
		}
	}
	return nil
}

// checkEndian requires little endian. A one-byte type has no byte order,
// so its endian setting may be absent.
func checkEndian(codec named, optional bool) error {
	var config struct {
		Endian *string `json:"endian"`
	}
	if len(codec.Configuration) > 0 {
		if err := json.Unmarshal(codec.Configuration, &config); err != nil {
			return invalidf("bytes configuration is not valid: %v", err)
		}
	}
	switch {
	case config.Endian == nil && optional:
		return nil
	case config.Endian == nil:
		return invalidf("bytes endian is absent, expected \"little\"")
	case *config.Endian != "little":
		return invalidf("bytes endian is %q, expected \"little\"",
			*config.Endian)
	}
	return nil
}

func checkLimits(m *ArrayMetadata) error {
	if slots := m.SlotsPerShard(); m.Sharded &&
		slots > (MaxIndexBytes-checksumBytes)/slotBytes {
		return invalidf("shard index of %d slots exceeds the limit of %d "+
			"bytes", slots, MaxIndexBytes)
	}
	size := int64(m.DType.Size())
	for _, n := range m.InnerChunkShape {
		if n > MaxChunkBytes/size {
			return invalidf("chunk of shape %v exceeds the limit of %d bytes",
				m.InnerChunkShape, MaxChunkBytes)
		}
		size *= n
	}
	return nil
}

func parseFill(dtype DType, raw json.RawMessage) (uint64, error) {
	text := string(bytes.TrimSpace(raw))
	if text == "" || text == "null" {
		return 0, invalidf("fill_value is absent")
	}
	bad := func(err error) (uint64, error) {
		return 0, invalidf("fill_value %s does not fit %s: %v", text, dtype,
			err)
	}
	switch dtype {
	case Float32:
		var value float64
		switch text {
		case `"NaN"`:
			value = math.NaN()
		case `"Infinity"`:
			value = math.Inf(1)
		case `"-Infinity"`:
			value = math.Inf(-1)
		default:
			var err error
			if value, err = strconv.ParseFloat(text, 32); err != nil {
				return bad(err)
			}
		}
		return uint64(math.Float32bits(float32(value))), nil
	case Int64:
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return bad(err)
		}
		return uint64(value), nil
	default:
		value, err := strconv.ParseUint(text, 10, dtype.Size()*8)
		if err != nil {
			return bad(err)
		}
		return value, nil
	}
}
