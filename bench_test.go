package tszarr_test

import (
	"context"
	"math"
	"os"
	"testing"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

// benchBundleEnv names the environment variable that holds the path of
// the large bundle. Build one with `make bench-data`.
const benchBundleEnv = "TSZARR_BENCH_BUNDLE"

const (
	// warmCacheBytes holds every chunk of a whole channel of the large
	// bundle, so a warm read decodes nothing.
	warmCacheBytes = 1 << 30

	microsPerSecond = 1_000_000

	// scanStepUs is the distance between the windows of a scan. It is
	// prime, so the windows do not fall on a grid.
	scanStepUs = 7_919_000

	runChannel = 3
)

// benchSink keeps the work of a benchmark from being optimized away.
var benchSink int64

// benchBundles runs fn on the small bundle in testdata and, when
// TSZARR_BENCH_BUNDLE is set, on the large bundle.
func benchBundles(b *testing.B, fn func(b *testing.B, dir string)) {
	b.Run("sample", func(b *testing.B) { fn(b, "testdata/sample.zarr") })
	b.Run("large", func(b *testing.B) {
		dir := os.Getenv(benchBundleEnv)
		if dir == "" {
			b.Skip(benchBundleEnv + " is not set")
		}
		fn(b, dir)
	})
}

func openBench(b testing.TB, dir string, cacheBytes int64) *tszarr.Bundle {
	b.Helper()
	bundle, err := tszarr.Open(context.Background(), store.NewFileStore(dir),
		&tszarr.Options{CacheBytes: cacheBytes})
	if err != nil {
		b.Fatal(err)
	}
	return bundle
}

// benchModes runs a read in three modes. In cold, each iteration reads
// from a fresh bundle with no chunk cache, so it also fetches shard
// indexes and the runs table. In nocache, the bundle is reused and has no
// chunk cache, so each iteration fetches and decodes every chunk. In warm,
// the chunks are in the cache.
//
// read returns the number of units it read. The benchmark reports units
// per second as unit, and bytesPerUnit sets the throughput.
func benchModes(b *testing.B, dir, unit string, bytesPerUnit int64,
	read func(ctx context.Context, bundle *tszarr.Bundle) (int64, error)) {
	ctx := context.Background()
	report := func(b *testing.B, units int64) {
		b.SetBytes(units * bytesPerUnit)
		b.ReportMetric(float64(units)*float64(b.N)/b.Elapsed().Seconds(),
			unit)
	}
	loop := func(b *testing.B, bundle *tszarr.Bundle, fresh bool) {
		var units int64
		var err error
		for b.Loop() {
			if fresh {
				b.StopTimer()
				bundle = openBench(b, dir, -1)
				b.StartTimer()
			}
			if units, err = read(ctx, bundle); err != nil {
				b.Fatal(err)
			}
		}
		benchSink += units
		report(b, units)
	}
	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		loop(b, nil, true)
	})
	b.Run("nocache", func(b *testing.B) {
		bundle := openBench(b, dir, -1)
		if _, err := read(ctx, bundle); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		loop(b, bundle, false)
	})
	b.Run("warm", func(b *testing.B) {
		bundle := openBench(b, dir, warmCacheBytes)
		if _, err := read(ctx, bundle); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		loop(b, bundle, false)
	})
}

// window is a read window of a channel.
type window struct {
	name         string
	startUs, end int64
}

// windowsOf returns windows of 1 s, 60 s, and the whole of channel c. A
// short window lies in the middle of the channel.
func windowsOf(b testing.TB, c *tszarr.ContinuousChannel) []window {
	end, err := c.EndUs(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	mid := c.OffsetUs + (end-c.OffsetUs)/2
	return []window{
		{"1s", mid, mid + microsPerSecond},
		{"60s", mid, mid + 60*microsPerSecond},
		{"whole", c.OffsetUs, end},
	}
}

func BenchmarkOpen(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		s := store.NewFileStore(dir)
		ctx := context.Background()
		b.ReportAllocs()
		for b.Loop() {
			bundle, err := tszarr.Open(ctx, s, nil)
			if err != nil {
				b.Fatal(err)
			}
			benchSink += int64(len(bundle.Channels()))
		}
	})
}

func BenchmarkReadRaw(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		c := openBench(b, dir, -1).Continuous()[0]
		for _, w := range windowsOf(b, c) {
			b.Run(w.name, func(b *testing.B) {
				benchModes(b, dir, "samples/s", 4, func(ctx context.Context,
					bundle *tszarr.Bundle) (int64, error) {
					c := bundle.Continuous()[0]
					var n int64
					for s, err := range c.Read(ctx, w.startUs, w.end, nil) {
						if err != nil {
							return 0, err
						}
						n += int64(len(s.Values))
					}
					return n, nil
				})
			})
		}
	})
}

func BenchmarkReadRawWithRuns(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		c := openBench(b, dir, -1).Continuous()[runChannel]
		w := windowsOf(b, c)[2]
		benchModes(b, dir, "samples/s", 4, func(ctx context.Context,
			bundle *tszarr.Bundle) (int64, error) {
			c := bundle.Continuous()[runChannel]
			var n int64
			for s, err := range c.Read(ctx, w.startUs, w.end, nil) {
				if err != nil {
					return 0, err
				}
				n += int64(len(s.Values))
			}
			return n, nil
		})
	})
}

func BenchmarkReadLevel(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		c := openBench(b, dir, -1).Continuous()[0]
		windows := windowsOf(b, c)
		levels := c.Levels()
		viewer := c.LevelFor(windows[2].startUs, windows[2].end, 1000)
		cases := []struct {
			name  string
			level int
			w     window
		}{
			{"level1-60s", 1, windows[1]},
			{"level1-whole", 1, windows[2]},
			{"viewer-whole", max(viewer, 1), windows[2]},
			{"coarsest-whole", len(levels), windows[2]},
		}
		for _, tc := range cases {
			b.Run(tc.name, func(b *testing.B) {
				// A bin holds min, max, mean, variance, and count.
				benchModes(b, dir, "bins/s", 20, func(ctx context.Context,
					bundle *tszarr.Bundle) (int64, error) {
					c := bundle.Continuous()[0]
					var n int64
					for bins, err := range c.ReadLevel(ctx, tc.level,
						tc.w.startUs, tc.w.end, nil) {
						if err != nil {
							return 0, err
						}
						n += int64(len(bins.Min))
					}
					return n, nil
				})
			})
		}
	})
}

func BenchmarkSpans(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		c := openBench(b, dir, -1).Continuous()[runChannel]
		w := windowsOf(b, c)[2]
		levels := c.Levels()
		cases := []struct {
			name    string
			level   int
			entries int64
		}{
			{"raw", 0, c.NumSamples},
			{"level1", 1, levels[0].Bins},
			{"coarsest", tszarr.CoarsestLevel, levels[len(levels)-1].Bins},
		}
		for _, tc := range cases {
			b.Run(tc.name, func(b *testing.B) {
				benchModes(b, dir, "entries/s", 0, func(ctx context.Context,
					bundle *tszarr.Bundle) (int64, error) {
					c := bundle.Continuous()[runChannel]
					spans, err := c.Spans(ctx, w.startUs, w.end, tc.level, 0)
					benchSink += int64(len(spans))
					return tc.entries, err
				})
			})
		}
	})
}

func BenchmarkReadEvents(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		e := openBench(b, dir, -1).Events()[0]
		first, last := eventBounds(b, e)
		mid := first + (last-first)/2
		windows := []window{
			{"1s", mid, mid + microsPerSecond},
			{"1s-scan", first, first + microsPerSecond},
			{"whole", math.MinInt64, math.MaxInt64},
		}
		for _, w := range windows {
			b.Run(w.name, func(b *testing.B) {
				// A scan moves its window on at each read, so successive
				// reads search different places of the channel.
				scan, reads := w.name == "1s-scan", int64(0)
				// An event holds a time and a label.
				benchModes(b, dir, "events/s", 10, func(ctx context.Context,
					bundle *tszarr.Bundle) (int64, error) {
					e := bundle.Events()[0]
					startUs, endUs := w.startUs, w.end
					if scan {
						reads++
						span := last - first - microsPerSecond
						startUs = first + reads*scanStepUs%span
						endUs = startUs + microsPerSecond
					}
					var n int64
					for batch, err := range e.Read(ctx, startUs, endUs,
						nil) {
						if err != nil {
							return 0, err
						}
						n += int64(len(batch.TimesUs))
					}
					return n, nil
				})
			})
		}
	})
}

// eventBounds returns the times of the first and last event of e.
func eventBounds(b testing.TB, e *tszarr.EventChannel) (first, last int64) {
	ctx := context.Background()
	first, last = math.MaxInt64, math.MinInt64
	for batch, err := range e.Read(ctx, math.MinInt64, math.MaxInt64, nil) {
		if err != nil {
			b.Fatal(err)
		}
		if len(batch.TimesUs) > 0 {
			first = min(first, batch.TimesUs[0])
			last = max(last, batch.TimesUs[len(batch.TimesUs)-1])
		}
	}
	return first, last
}

func BenchmarkReadCounts(b *testing.B) {
	benchBundles(b, func(b *testing.B, dir string) {
		e := openBench(b, dir, -1).Events()[0]
		levels := e.CountLevels()
		if len(levels) == 0 {
			b.Skip("the event channel has no count levels")
		}
		first, last := eventBounds(b, e)
		viewer, err := e.CountLevelFor(context.Background(), math.MinInt64,
			math.MaxInt64, 1000)
		if err != nil {
			b.Fatal(err)
		}
		cases := []struct {
			name         string
			level        int
			startUs, end int64
		}{
			{"level1-whole", 1, first, last + 1},
			{"viewer-whole", max(viewer, 1), first, last + 1},
			{"coarsest-whole", len(levels), first, last + 1},
		}
		for _, tc := range cases {
			b.Run(tc.name, func(b *testing.B) {
				benchModes(b, dir, "bins/s", 4, func(ctx context.Context,
					bundle *tszarr.Bundle) (int64, error) {
					e := bundle.Events()[0]
					counts, err := e.ReadCounts(ctx, tc.level, tc.startUs,
						tc.end)
					return int64(counts.Len() * counts.NumLabels), err
				})
			})
		}
	})
}
