package tszarr

import (
	"context"
	"errors"
	"fmt"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

const (
	// DefaultCacheBytes is the byte budget of the decoded chunk cache
	// when Options does not set one.
	DefaultCacheBytes = zarr.DefaultChunkCacheBytes

	// DefaultMaxConcurrentReads is the number of shard fetches that run
	// at once when Options does not set a limit.
	DefaultMaxConcurrentReads = zarr.DefaultMaxConcurrentReads
)

// Options configures Open. A nil *Options selects every default.
type Options struct {
	// CacheBytes is the byte budget of the cache of decoded chunks. A
	// value of 0 selects DefaultCacheBytes. A negative value turns the
	// cache off.
	CacheBytes int64

	// MaxConcurrentReads limits the shard fetches that run at once. A
	// value below 1 selects DefaultMaxConcurrentReads.
	MaxConcurrentReads int
}

// Bundle is an open TS-Zarr bundle. A Bundle is safe for concurrent use.
// The channels that it returns are shared, and their exported fields are
// read-only: a caller must not change them.
type Bundle struct {
	version  string
	channels []Channel
	byIndex  map[int]Channel

	recording *Recording
}

// env holds what every channel of a bundle shares.
type env struct {
	reader *zarr.Reader

	// readAhead is the number of pieces that a read fetches ahead of the
	// caller.
	readAhead int

	// guideBytes is the fewest bytes of level 1 counts that a window must
	// span before a raw read uses the counts of a coarser level.
	guideBytes int64
}

// fetched is the result of one Get call.
type fetched struct {
	data []byte
	err  error
}

// openCatalog reads and parses the root zarr.json.
func openCatalog(ctx context.Context, s store.Store,
	env *env) (*catalog, error) {
	data, err := s.Get(ctx, "zarr.json")
	if errors.Is(err, store.ErrNotFound) {
		return nil, fmt.Errorf("%w: zarr.json: %w", ErrNotBundle, err)
	}
	if err != nil {
		return nil, fmt.Errorf("tszarr: read zarr.json: %w", err)
	}
	return parseCatalog(data, env)
}

// Open opens the bundle that the store holds. It reads the root zarr.json
// and the optional recording.json, and no other object. A store error,
// such as store.ErrForbidden, matches with errors.Is.
func Open(ctx context.Context, s store.Store, opts *Options) (*Bundle,
	error) {
	var o Options
	if opts != nil {
		o = *opts
	}
	switch {
	case o.CacheBytes == 0:
		o.CacheBytes = DefaultCacheBytes
	case o.CacheBytes < 0:
		o.CacheBytes = 0
	}
	if o.MaxConcurrentReads < 1 {
		o.MaxConcurrentReads = DefaultMaxConcurrentReads
	}
	shared := &env{
		reader: zarr.NewReader(s, &zarr.ReaderOptions{
			MaxConcurrentReads: o.MaxConcurrentReads,
			ChunkCacheBytes:    o.CacheBytes,
		}),
		readAhead:  o.MaxConcurrentReads,
		guideBytes: defaultGuideBytes,
	}

	// recording.json is fetched while the root zarr.json is read and
	// parsed. The goroutine ends before Open returns.
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	recording := make(chan fetched, 1)
	go func() {
		data, err := s.Get(fetchCtx, recordingKey)
		recording <- fetched{data, err}
	}()

	cat, err := openCatalog(ctx, s, shared)
	if err != nil {
		cancel()
		<-recording
		return nil, err
	}
	var rec *Recording
	switch got := <-recording; {
	case errors.Is(got.err, store.ErrNotFound):
	case got.err != nil:
		return nil, fmt.Errorf("tszarr: read %s: %w", recordingKey, got.err)
	default:
		if rec, err = parseRecording(got.data); err != nil {
			return nil, err
		}
	}
	b := &Bundle{
		version:   cat.version,
		channels:  cat.channels,
		recording: rec,
		byIndex:   make(map[int]Channel, len(cat.channels)),
	}
	for _, c := range cat.channels {
		b.byIndex[c.Info().Index] = c
	}
	return b, nil
}

// Version returns the version string of the bundle, such as "1.0".
func (b *Bundle) Version() string { return b.version }

// Channels returns the channels in index order. A channel whose kind this
// package does not know is absent.
func (b *Bundle) Channels() []Channel {
	return append([]Channel(nil), b.channels...)
}

// Continuous returns the continuous channels in index order.
func (b *Bundle) Continuous() []*ContinuousChannel {
	var out []*ContinuousChannel
	for _, c := range b.channels {
		if c, ok := c.(*ContinuousChannel); ok {
			out = append(out, c)
		}
	}
	return out
}

// Events returns the event channels in index order.
func (b *Bundle) Events() []*EventChannel {
	var out []*EventChannel
	for _, c := range b.channels {
		if c, ok := c.(*EventChannel); ok {
			out = append(out, c)
		}
	}
	return out
}

// Channel returns the channel with the index. It reports false when the
// bundle has no such channel or the channel has an unknown kind.
func (b *Bundle) Channel(index int) (Channel, bool) {
	c, ok := b.byIndex[index]
	return c, ok
}
