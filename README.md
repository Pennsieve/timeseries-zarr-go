# timeseries-zarr-go

A Go library that reads TS-Zarr bundles. A bundle is a Zarr v3 group that
holds neurophysiology time series: continuous channels (regularly sampled
signals with optional min/max pyramids) and event channels (spikes, marks,
and intervals with labels, text, waveforms, and count pyramids). The library
reads from a directory, an HTTP server, or any store you write. It needs no
Zarr library.

## Specification

The library reads version 1 of the TS-Zarr specification. It is built and
tested against [the specification at timeseries-zarr-py v0.1.0a14][spec],
which defines version 1.0. A bundle of any 1.x version opens, and the library
ignores parts that version 1.0 does not define. A bundle with another major
version fails with `ErrUnsupportedVersion`.

## Install

The module needs Go 1.24 or later.

    go get github.com/pennsieve/timeseries-zarr-go

## Example

This program opens a bundle in a directory, lists its continuous channels,
and prints the first 5 ms of the first channel. Replace `bundle.zarr` with
the path of a bundle.

```go
package main

import (
	"context"
	"fmt"
	"log"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	for _, c := range bundle.Continuous() {
		fmt.Printf("%d %q: %.0f Hz, %d samples\n", c.Index, c.Name,
			c.RateHz, c.NumSamples)
	}

	channel := bundle.Continuous()[0]
	for samples, err := range channel.Read(ctx, 0, 5_000, nil) {
		if err != nil {
			log.Fatal(err)
		}
		for k, v := range samples.Values {
			fmt.Printf("%.0f us: %.4f %s\n", samples.TimeUs(k), v,
				channel.Unit)
		}
	}
}
```

On the sample bundle in `testdata/sample.zarr` it prints:

    0 "Sine A": 1000 Hz, 30000 samples
    1 "Sine B": 1000 Hz, 30000 samples
    2 "Noise": 1000 Hz, 30000 samples
    3 "Paused A": 1000 Hz, 22000 samples
    0 us: 0.0000 uV
    1000 us: 1.5705 uV
    2000 us: 3.1395 uV
    3000 us: 4.7054 uV
    4000 us: 6.2667 uV

## Units and defaults

Every time is an integer number of microseconds from the reference time of
the bundle, as stored. The library never adds the reference time.
`Bundle.Recording` reports it. A time window is half-open: `[startUs,
endUs)` includes a sample that starts at `startUs` and excludes one that
starts at `endUs`.

Sample values are `float32` in the unit of the channel. NaN marks a sample
that holds no value, for example the gap between two runs of a channel that
paused.

`ContinuousChannel.Read`, `ContinuousChannel.ReadLevel`, and
`EventChannel.Read` return iterators. Each yields pieces of at most a set size
and fetches a few pieces ahead. The table lists the defaults and the largest
values the library accepts. A larger value counts as the largest.

| Setting | Default | Largest |
| --- | --- | --- |
| `Options.CacheBytes` (decoded chunk cache) | 64 MiB (67108864) | none |
| `Options.MaxConcurrentReads` | 8 | none |
| `SampleReadOptions.MaxSamples` | 1048576 samples | 67108864 |
| `LevelReadOptions.MaxBins` | 1048576 bins | 33554432 |
| `EventReadOptions.MaxEvents` | 65536 events | 67108864 |

A value of 0 or less selects the default, except for `CacheBytes`, where a
negative value turns the cache off. A wide text or channels column of an event
channel lowers the largest `MaxEvents` further.
[docs/api.md](docs/api.md) is the reference. It covers the stores, every read,
caching, concurrency, limits on untrusted bundles, and errors.

## Development

    make check      # gofmt, vet, staticcheck, race tests, ASCII check
    make test       # go test ./...
    make bench      # benchmarks
    make fixtures   # rebuild testdata; see testdata/README.md
    make bench-data # write the large benchmark bundle to .bench/

`make bench` runs the benchmarks on `testdata/sample.zarr`. Set
`TSZARR_BENCH_BUNDLE` to the path of `.bench/large.zarr` to add the
large-bundle benchmarks, which skip without it. `make bench-data` takes the
same `PYTHON` setting as `make fixtures`.

## License

Apache-2.0. See [LICENSE](LICENSE).

[spec]: https://github.com/Pennsieve/timeseries-zarr-py/blob/v0.1.0a14/docs/spec.md
