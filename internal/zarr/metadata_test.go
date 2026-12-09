package zarr

import (
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/internal/testutil"
)

// metadataMap returns a valid sharded float32 array of 100 rows: shards of
// 64 rows that hold chunks of 16 rows.
func metadataMap() map[string]any {
	return map[string]any{
		"zarr_format": 3,
		"node_type":   "array",
		"shape":       []any{100},
		"data_type":   "float32",
		"chunk_grid": map[string]any{
			"name":          "regular",
			"configuration": map[string]any{"chunk_shape": []any{64}},
		},
		"chunk_key_encoding": map[string]any{
			"name":          "default",
			"configuration": map[string]any{"separator": "/"},
		},
		"fill_value": "NaN",
		"codecs": []any{map[string]any{
			"name": "sharding_indexed",
			"configuration": map[string]any{
				"chunk_shape": []any{16},
				"codecs": []any{
					bytesCodec("little"),
					map[string]any{"name": "zstd",
						"configuration": map[string]any{"level": 3}},
				},
				"index_codecs": []any{
					bytesCodec("little"),
					map[string]any{"name": "crc32c"},
				},
				"index_location": "end",
			},
		}},
		"dimension_names":      []any{"time"},
		"attributes":           map[string]any{"tsz": map[string]any{}},
		"storage_transformers": []any{},
	}
}

func bytesCodec(endian string) map[string]any {
	if endian == "" {
		return map[string]any{"name": "bytes"}
	}
	return map[string]any{
		"name":          "bytes",
		"configuration": map[string]any{"endian": endian},
	}
}

func sharding(m map[string]any) map[string]any {
	codec := m["codecs"].([]any)[0].(map[string]any)
	return codec["configuration"].(map[string]any)
}

func marshal(t testing.TB, m map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestParseArrayMetadataAcceptsSupportedArrays(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(m map[string]any)
		check  func(t *testing.T, m *ArrayMetadata)
	}{
		{
			name: "sharded zstd array",
			check: func(t *testing.T, m *ArrayMetadata) {
				if !m.Sharded || !m.Zstd || m.DType != Float32 {
					t.Errorf("got sharded=%v zstd=%v dtype=%v",
						m.Sharded, m.Zstd, m.DType)
				}
				if m.SlotsPerShard() != 4 || m.ChunkRows() != 16 {
					t.Errorf("slots=%d chunk rows=%d, want 4 and 16",
						m.SlotsPerShard(), m.ChunkRows())
				}
				if m.IndexBytes() != 68 || m.ChunkBytes() != 64 {
					t.Errorf("index bytes=%d chunk bytes=%d, want 68 and 64",
						m.IndexBytes(), m.ChunkBytes())
				}
				if !math.IsNaN(float64(math.Float32frombits(
					uint32(m.FillBits)))) {
					t.Errorf("fill bits %#x are not NaN", m.FillBits)
				}
				if len(m.DimensionNames) != 1 || m.DimensionNames[0] != "time" {
					t.Errorf("dimension names %v", m.DimensionNames)
				}
				if string(m.Attributes) != `{"tsz":{}}` {
					t.Errorf("attributes %s", m.Attributes)
				}
			},
		},
		{
			name: "unsharded raw array",
			mutate: func(m map[string]any) {
				m["codecs"] = []any{bytesCodec("little")}
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if m.Sharded || m.Zstd || m.SlotsPerShard() != 1 {
					t.Errorf("got sharded=%v zstd=%v slots=%d",
						m.Sharded, m.Zstd, m.SlotsPerShard())
				}
				if m.IndexBytes() != 0 || m.ChunkBytes() != 256 {
					t.Errorf("index bytes=%d chunk bytes=%d, want 0 and 256",
						m.IndexBytes(), m.ChunkBytes())
				}
			},
		},
		{
			name: "unsharded zstd array with codec names as strings",
			mutate: func(m map[string]any) {
				m["codecs"] = []any{
					bytesCodec("little"),
					"zstd",
				}
			},
			check: func(t *testing.T, m *ArrayMetadata) {},
		},
		{
			name: "uint8 bytes codec without endian",
			mutate: func(m map[string]any) {
				m["data_type"] = "uint8"
				m["fill_value"] = 0
				sharding(m)["codecs"] = []any{bytesCodec("")}
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if m.DType != Uint8 || m.Zstd {
					t.Errorf("got dtype=%v zstd=%v", m.DType, m.Zstd)
				}
			},
		},
		{
			name: "rank 2 array with whole rows",
			mutate: func(m map[string]any) {
				m["shape"] = []any{100, 8}
				m["chunk_grid"].(map[string]any)["configuration"] =
					map[string]any{"chunk_shape": []any{64, 8}}
				sharding(m)["chunk_shape"] = []any{16, 8}
				m["dimension_names"] = []any{"event", nil}
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if m.RowWidth() != 8 || m.ChunkBytes() != 16*8*4 {
					t.Errorf("row width=%d chunk bytes=%d",
						m.RowWidth(), m.ChunkBytes())
				}
				if m.DimensionNames[1] != "" {
					t.Errorf("null name read as %q", m.DimensionNames[1])
				}
			},
		},
		{
			name: "chunk key encoding without configuration",
			mutate: func(m map[string]any) {
				m["chunk_key_encoding"] = map[string]any{"name": "default"}
			},
			check: func(t *testing.T, m *ArrayMetadata) {},
		},
		{
			name: "index location absent",
			mutate: func(m map[string]any) {
				delete(sharding(m), "index_location")
			},
			check: func(t *testing.T, m *ArrayMetadata) {},
		},
		{
			name: "zero length array",
			mutate: func(m map[string]any) {
				m["shape"] = []any{0}
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if m.Shape[0] != 0 {
					t.Errorf("shape %v", m.Shape)
				}
			},
		},
		{
			name: "int64 fill value",
			mutate: func(m map[string]any) {
				m["data_type"] = "int64"
				m["fill_value"] = -5
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if int64(m.FillBits) != -5 {
					t.Errorf("fill bits %#x, want -5", m.FillBits)
				}
			},
		},
		{
			name: "absent attributes and dimension names",
			mutate: func(m map[string]any) {
				delete(m, "attributes")
				delete(m, "dimension_names")
			},
			check: func(t *testing.T, m *ArrayMetadata) {
				if m.Attributes != nil || m.DimensionNames != nil {
					t.Errorf("attributes %s names %v", m.Attributes,
						m.DimensionNames)
				}
			},
		},
		{
			name: "chunk wider than the array",
			mutate: func(m map[string]any) {
				m["shape"] = []any{3}
			},
			check: func(t *testing.T, m *ArrayMetadata) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := metadataMap()
			if tt.mutate != nil {
				tt.mutate(doc)
			}
			m, err := ParseArrayMetadata(marshal(t, doc))
			if err != nil {
				t.Fatalf("ParseArrayMetadata: %v", err)
			}
			tt.check(t, m)
		})
	}
}

func TestParseArrayMetadataRejectsUnsupportedArrays(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(m map[string]any)
		want   string
	}{
		{"zarr format 2", func(m map[string]any) { m["zarr_format"] = 2 },
			"zarr_format"},
		{"group node", func(m map[string]any) { m["node_type"] = "group" },
			"node_type"},
		{"storage transformer", func(m map[string]any) {
			m["storage_transformers"] = []any{map[string]any{"name": "x"}}
		}, "storage_transformers"},
		{"no axes", func(m map[string]any) { m["shape"] = []any{} },
			"no axes"},
		{"negative shape", func(m map[string]any) {
			m["shape"] = []any{-1}
		}, "negative"},
		{"unknown data type", func(m map[string]any) {
			m["data_type"] = "float64"
		}, `"float64"`},
		{"unknown codec", func(m map[string]any) {
			sharding(m)["codecs"] = []any{bytesCodec("little"),
				map[string]any{"name": "blosc"}}
		}, `unknown codec "blosc"`},
		{"unknown outer codec", func(m map[string]any) {
			m["codecs"] = []any{bytesCodec("little"),
				map[string]any{"name": "gzip"}}
		}, `unknown codec "gzip"`},
		{"codec after sharding", func(m map[string]any) {
			m["codecs"] = append(m["codecs"].([]any),
				map[string]any{"name": "zstd"})
		}, `"zstd" follows sharding_indexed`},
		{"zstd before bytes", func(m map[string]any) {
			m["codecs"] = []any{map[string]any{"name": "zstd"},
				bytesCodec("little")}
		}, "expected \"bytes\""},
		{"three codecs", func(m map[string]any) {
			m["codecs"] = []any{bytesCodec("little"),
				map[string]any{"name": "zstd"},
				map[string]any{"name": "zstd"}}
		}, "3 codecs"},
		{"no codecs", func(m map[string]any) { m["codecs"] = []any{} },
			"codecs is empty"},
		{"big endian", func(m map[string]any) {
			sharding(m)["codecs"] = []any{bytesCodec("big")}
		}, `endian is "big"`},
		{"absent endian on float32", func(m map[string]any) {
			sharding(m)["codecs"] = []any{bytesCodec("")}
		}, "endian is absent"},
		{"big endian on uint8", func(m map[string]any) {
			m["data_type"] = "uint8"
			m["fill_value"] = 0
			sharding(m)["codecs"] = []any{bytesCodec("big")}
		}, `endian is "big"`},
		{"big endian index", func(m map[string]any) {
			sharding(m)["index_codecs"] = []any{bytesCodec("big"),
				map[string]any{"name": "crc32c"}}
		}, `endian is "big"`},
		{"index without checksum", func(m map[string]any) {
			sharding(m)["index_codecs"] = []any{bytesCodec("little")}
		}, "index_codecs"},
		{"index location start", func(m map[string]any) {
			sharding(m)["index_location"] = "start"
		}, `index_location is "start"`},
		{"irregular grid", func(m map[string]any) {
			m["chunk_grid"] = map[string]any{"name": "rectilinear"}
		}, `chunk_grid is "rectilinear"`},
		{"grid rank mismatch", func(m map[string]any) {
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{64, 2}}
		}, "2 axes"},
		{"zero chunk length", func(m map[string]any) {
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{0}}
		}, "positive"},
		{"inner chunk does not divide shard", func(m map[string]any) {
			sharding(m)["chunk_shape"] = []any{15}
		}, "does not divide"},
		{"chunked trailing axis", func(m map[string]any) {
			m["shape"] = []any{100, 8}
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{64, 4}}
			sharding(m)["chunk_shape"] = []any{16, 4}
		}, "after the first axis"},
		{"key encoding v2", func(m map[string]any) {
			m["chunk_key_encoding"] = map[string]any{"name": "v2"}
		}, `chunk_key_encoding is "v2"`},
		{"dot separator", func(m map[string]any) {
			m["chunk_key_encoding"] = map[string]any{
				"name":          "default",
				"configuration": map[string]any{"separator": "."},
			}
		}, `separator is "."`},
		{"missing fill value", func(m map[string]any) {
			delete(m, "fill_value")
		}, "fill_value is absent"},
		{"fill value out of range", func(m map[string]any) {
			m["data_type"] = "uint8"
			m["fill_value"] = 256
			sharding(m)["codecs"] = []any{bytesCodec("")}
		}, "fill_value 256"},
		{"fill value text for integer", func(m map[string]any) {
			m["data_type"] = "int64"
			m["fill_value"] = "NaN"
		}, "fill_value"},
		{"dimension names length", func(m map[string]any) {
			m["dimension_names"] = []any{"a", "b"}
		}, "dimension_names"},
		{"oversized shard index", func(m map[string]any) {
			m["shape"] = []any{int64(1) << 40}
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{1 << 30}}
			sharding(m)["chunk_shape"] = []any{1}
		}, "shard index"},
		{"shard index size overflow", func(m map[string]any) {
			m["shape"] = []any{int64(1) << 61}
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{
					int64(1)<<60 + int64(1)<<59}}
			sharding(m)["chunk_shape"] = []any{1}
		}, "shard index"},
		{"oversized chunk", func(m map[string]any) {
			m["codecs"] = []any{bytesCodec("little")}
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{MaxChunkBytes/4 + 1}}
		}, "exceeds the limit"},
		{"oversized rank 2 chunk", func(m map[string]any) {
			m["shape"] = []any{4, int64(1) << 40}
			m["codecs"] = []any{bytesCodec("little")}
			m["chunk_grid"].(map[string]any)["configuration"] =
				map[string]any{"chunk_shape": []any{1, int64(1) << 40}}
		}, "exceeds the limit"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := metadataMap()
			tt.mutate(doc)
			_, err := ParseArrayMetadata(marshal(t, doc))
			if err == nil {
				t.Fatal("ParseArrayMetadata succeeded, want an error")
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not match ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q lacks %q", err, tt.want)
			}
		})
	}
}

func TestParseArrayMetadataRejectsMalformedJSON(t *testing.T) {
	for _, input := range []string{
		"", "null", "[]", "{", `{"zarr_format": 3} trailing`,
		`{"zarr_format": 3, "node_type": "array", "shape": "x"}`,
		`{"zarr_format": 3, "node_type": "array", "shape": [1],` +
			` "data_type": "uint8", "chunk_grid": 5}`,
	} {
		_, err := ParseArrayMetadata([]byte(input))
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("input %q: error %v does not match ErrInvalid",
				input, err)
		}
	}
}

// arrayFiles returns the path of every array zarr.json under testdata.
func arrayFiles(t testing.TB) []string {
	t.Helper()
	var paths []string
	root := testutil.Testdata(t)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry,
		err error) error {
		if err != nil || d.IsDir() || d.Name() != "zarr.json" {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var node struct {
			NodeType string `json:"node_type"`
		}
		if json.Unmarshal(data, &node) == nil && node.NodeType == "array" {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func TestParseArrayMetadataParsesEveryTestdataArray(t *testing.T) {
	paths := arrayFiles(t)
	if len(paths) < 100 {
		t.Fatalf("found %d arrays in testdata, want at least 100", len(paths))
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseArrayMetadata(data); err != nil {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestParseArrayMetadataReadsSampleRaw(t *testing.T) {
	path := filepath.Join(testutil.Testdata(t), "sample.zarr", "3", "raw",
		"zarr.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseArrayMetadata(data)
	if err != nil {
		t.Fatal(err)
	}
	if m.Shape[0] != 22000 || m.ChunkShape[0] != 24576 ||
		m.InnerChunkShape[0] != 8192 || !m.Sharded || !m.Zstd ||
		m.DType != Float32 || m.SlotsPerShard() != 3 {
		t.Errorf("unexpected metadata %+v", m)
	}
}

func FuzzParseArrayMetadata(f *testing.F) {
	for _, path := range arrayFiles(f) {
		data, err := os.ReadFile(path)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Add(marshal(f, metadataMap()))
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := ParseArrayMetadata(data)
		if err != nil {
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("error %v does not match ErrInvalid", err)
			}
			return
		}
		rank := m.Rank()
		if rank < 1 || len(m.ChunkShape) != rank ||
			len(m.InnerChunkShape) != rank {
			t.Fatalf("inconsistent ranks in %+v", m)
		}
		if m.DType.Size() == 0 {
			t.Fatalf("unknown dtype in %+v", m)
		}
		if n := m.ChunkBytes(); n <= 0 || n > MaxChunkBytes {
			t.Fatalf("chunk bytes %d out of range", n)
		}
		if n := m.IndexBytes(); n < 0 || n > MaxIndexBytes {
			t.Fatalf("index bytes %d out of range", n)
		}
		if m.SlotsPerShard() < 1 || m.ChunkShape[0]%m.ChunkRows() != 0 {
			t.Fatalf("bad slots in %+v", m)
		}
	})
}
