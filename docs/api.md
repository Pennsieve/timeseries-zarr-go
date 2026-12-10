# API reference

This page describes how to read a bundle with the `tszarr` package and the
`store` package. The [README](../README.md) has an install line and a first
example. The format itself is defined by [the TS-Zarr specification at
timeseries-zarr-py v0.1.0a14][spec].

Every example on this page is a complete program. The examples read the
bundle in the directory `bundle.zarr`.

## Stores

A `store.Store` reads named byte objects. A key is a relative path of
slash-separated elements, for example `0/raw/c/0`. The interface has three
methods:

- `Get(ctx, key)` returns the whole object.
- `GetRange(ctx, key, off, n)` returns the `n` bytes that start at byte
  `off`. It fails when the object ends before `off+n`.
- `GetSuffix(ctx, key, n)` returns the last `n` bytes, or the whole object
  when it is shorter than `n`.

A missing object returns an error that matches `store.ErrNotFound` with
`errors.Is`. The caller owns every returned slice.

### File store

`store.NewFileStore(dir)` reads the files below `dir`. A key maps to the file
at the same slash-separated path on every operating system. `Get` returns
`store.ErrNotFound` for a missing file or a directory. The store rejects an
absolute key, a key with a `..` element, and a key with a backslash.

### HTTP store

`store.NewHTTPStore(root, opts)` reads the object for a key from `root/key`.
The server must support range requests. `GetRange` and `GetSuffix` need a
206 answer, and a 200 answer is an error. The query string of `root` goes
with every request. A `root` that is not an http or https URL makes every read
fail.

`store.HTTPOptions` has four fields, and a nil pointer selects the defaults:

- `Client` sends the requests. The default is `http.DefaultClient`.
- `Query` returns query parameters, such as a signature, to add to every
  request. It runs before each attempt, so a retry gets a refreshed signature.
- `OnForbidden` runs when the server answers 403. It returns `true` to send
  the request once more. Otherwise the read fails with `store.ErrForbidden`.
- `Retries` is the number of extra attempts after a network error or a 5xx
  status. The default is 0. The wait before the first retry is 100 ms and
  doubles for each later one, up to 30 s.

A 404 answer is `store.ErrNotFound`. Another status below 500 is an error
that names the status. Errors from the HTTP client do not include the URL,
which can hold a signature.

### Disk cache

`store.NewDiskCache(inner, dir)` keeps the answers of another store in files
below `dir`. A repeated read sends no request to `inner`. The cache never
expires an entry, so use it only for objects that do not change. It stores a
whole object, the last `N` bytes of an object, a byte range, and the absence
of an object. It does not store any other error. A write error leaves the
entry uncached and does not fail the read. Several caches in one process or in
several processes can share a directory.

```go
package main

import (
	"context"
	"log"
	"net/http"
	"time"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	remote := store.NewHTTPStore("https://example.com/bundle.zarr",
		&store.HTTPOptions{
			Client:  &http.Client{Timeout: 30 * time.Second},
			Retries: 3,
		})
	cached := store.NewDiskCache(remote, "/var/cache/tszarr/bundle")

	bundle, err := tszarr.Open(context.Background(), cached, nil)
	if err != nil {
		log.Fatal(err)
	}
	log.Println(bundle.Version())
}
```

### Writing your own store

Implement the three methods of `store.Store`. The reader calls them from
several goroutines, so each must be safe for concurrent use. Return an error
that wraps `store.ErrNotFound` for a missing object. The reader treats a
missing chunk or shard as a run of fill values. A missing root `zarr.json`
means the store holds no bundle, and a missing `recording.json` means the
bundle has no recording.

This store serves a bundle from memory.

```go
package main

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

type memoryStore map[string][]byte

func (m memoryStore) Get(_ context.Context, key string) ([]byte, error) {
	data, ok := m[key]
	if !ok {
		return nil, fmt.Errorf("memory: get %q: %w", key, store.ErrNotFound)
	}
	return append([]byte(nil), data...), nil
}

func (m memoryStore) GetRange(ctx context.Context, key string,
	off, n int64) ([]byte, error) {
	data, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if off < 0 || n < 0 || off+n > int64(len(data)) {
		return nil, fmt.Errorf("memory: range %d+%d of %q outside %d bytes",
			off, n, key, len(data))
	}
	return data[off : off+n], nil
}

func (m memoryStore) GetSuffix(ctx context.Context, key string,
	n int64) ([]byte, error) {
	data, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return data[max(0, int64(len(data))-n):], nil
}

func main() {
	files := memoryStore{}
	root := "bundle.zarr"
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry,
		err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	bundle, err := tszarr.Open(context.Background(), files, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(len(bundle.Channels()), "channels")
}
```

## Opening a bundle

`tszarr.Open(ctx, store, opts)` reads the root `zarr.json` and the optional
`recording.json`, and no other object. The root file holds the metadata of
every node, so `Open` also checks the shape of every channel, level, and
column. A nil `opts` selects the defaults. `Options` has two fields:

- `CacheBytes` is the byte budget of the cache of decoded chunks. 0 selects
  `DefaultCacheBytes` (64 MiB), and a negative value turns the cache off.
- `MaxConcurrentReads` limits the shard fetches that run at once. A value
  below 1 selects `DefaultMaxConcurrentReads` (8).

`Open` fails with `ErrNotBundle` when the root `zarr.json` is missing, is an
array, or has no `consolidated_metadata`. It fails with
`ErrUnsupportedVersion` when the major version is not 1.

A `Bundle` lists its channels in index order. `Channels` returns every
channel as a `tszarr.Channel`, which is a `*ContinuousChannel` or an
`*EventChannel`. `Continuous` and `Events` return the channels of one kind.
`Channel(index)` finds a channel by the number of its group. A channel with an
unknown kind is absent from every list.

Both channel types embed `ChannelInfo`: `Index`, `Kind`, `Name`, `ID`,
`Unit` (empty when the channel declares none), and `Provenance` (a raw JSON
object, or nil). The fields of a channel are read-only.

`Recording` returns the content of `recording.json`, or false when the bundle
has none. It reports `ReferenceTime`, `SessionStartTime`, the raw JSON of
`Subject`, `Session`, and `Source`, and the whole file in `JSON`. A time that
the file omits is the zero `time.Time`.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	opts := &tszarr.Options{CacheBytes: 256 << 20, MaxConcurrentReads: 16}
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("version", bundle.Version())

	for _, ch := range bundle.Channels() {
		switch c := ch.(type) {
		case *tszarr.ContinuousChannel:
			fmt.Printf("%d %s: continuous, %d samples\n", c.Index, c.Name,
				c.NumSamples)
		case *tszarr.EventChannel:
			fmt.Printf("%d %s: event, %d events\n", c.Index, c.Name,
				c.NumEvents)
		}
	}

	if rec, ok := bundle.Recording(); ok {
		at := rec.ReferenceTime.Add(1_500_000 * time.Microsecond)
		fmt.Println("time 1500000 us is", at.Format(time.RFC3339Nano))
	}
}
```

## Times and windows

Every time and duration is an integer number of microseconds from the
reference time of the bundle, as stored. The library never adds the
reference time. Add `Recording.ReferenceTime` yourself to get a wall-clock
time, as the example above does.

A window `[startUs, endUs)` is half-open. A sample, bin, or event that starts
at `endUs` is outside it. A window that ends at or before its start is empty.
A read that returns whole samples or bins covers every one that overlaps the
window, so the first and the last can start before `startUs` or end after
`endUs`. For example, a window that starts in the middle of a bin returns that
bin.

Times of samples and bins are `float64` values from the `TimeUs` methods of
`Samples`, `Bins`, `Counts`, and `WaveformInfo`. A sample rate such as
24414 Hz puts samples between whole microseconds, and the methods keep that
fraction. Round the value yourself to get a whole microsecond.

`EventChannel.Read` and `EventChannel.CountLevelFor` take `math.MinInt64` as
an open start and `math.MaxInt64` as an open end. Every other window method
takes the bounds as given.

A continuous channel reports `OffsetUs`, the time of sample 0. A channel
with runs (a recording that paused) stores the time of the first sample of
each run, so the time of a sample is not always the grid time.

- `ContinuousChannel.EndUs(ctx)` returns the end of the last sample, rounded
  up to a whole microsecond. A window from `OffsetUs` to `EndUs` holds every
  sample. A channel without samples ends at `OffsetUs`.
- `ContinuousChannel.IndexRange(ctx, startUs, endUs)` returns the half-open
  range of raw sample indices that overlap the window. A window outside the
  channel gives an empty range.

Both methods read the runs array on their first call.

## Raw samples

`ContinuousChannel.Read(ctx, startUs, endUs, opts)` returns an iterator over
`Samples`. Each `Samples` holds consecutive samples:

- `First` is the index of `Values[0]` among the samples of the channel.
- `Values` is a `[]float32` that you own.
- `RateHz`, `OriginUs`, and `OriginIndex` date the samples. Use
  `Samples.TimeUs(k)` to get the time of `Values[k]`.

Pieces come in time order. A piece never crosses the start or the end of a
run, and it holds at most `MaxSamples` samples. A channel without runs is one
run.

`SampleReadOptions` has one field, and a nil pointer selects the defaults.
`MaxSamples` is the most samples in one `Samples`. A value of 0 or less
selects `DefaultMaxSamples` (1048576), and a value above 67108864 counts as
67108864.

The samples between two runs hold NaN and have grid times. They form pieces of
their own.

The iterator yields an error as its second value and then stops. A canceled
context ends the iteration with the error of the context. A loop that stops
early cancels the fetches in progress, and `Read` returns after they end, so
no goroutine outlives the loop.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	channel := bundle.Continuous()[3]

	opts := &tszarr.SampleReadOptions{MaxSamples: 4096}
	var total, finite int
	for samples, err := range channel.Read(ctx, 0, math.MaxInt64, opts) {
		if err != nil {
			log.Fatal(err)
		}
		for _, v := range samples.Values {
			total++
			if !math.IsNaN(float64(v)) {
				finite++
			}
		}
	}
	fmt.Printf("%d samples, %d with a value\n", total, finite)
}
```

### Runs

`ContinuousChannel.Runs(ctx)` returns the runs in time order, or nil for a
channel without a runs array. A `Run` has `FirstSample`, `NumSamples`, and
`TimeUs`, the time of its first sample. The first call reads the array and
checks it against the specification. A table that breaks it returns an error
that matches `ErrInvalidBundle`, and every later call returns the same error.
A failed read is not remembered, so the next call tries again.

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
	channel := bundle.Continuous()[3]

	runs, err := channel.Runs(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range runs {
		fmt.Printf("samples [%d, %d) start at %d us\n", r.FirstSample,
			r.FirstSample+r.NumSamples, r.TimeUs)
	}
	end, err := channel.EndUs(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("ends at", end, "us")
}
```

## Levels

A level is a pyramid of statistics. Level `n` splits the raw samples into
bins of `SamplesPerBin` samples and stores, for each bin, the minimum and
maximum of its finite samples. A level can also hold the mean, the variance,
and the count of finite samples. `ContinuousChannel.Levels()` lists the
levels of a channel in order, or returns nil when it has none. A `Level`
reports its `Number` (counted from 1), `SamplesPerBin`, `PeriodUs` (the bin
width in microseconds), `Bins`, and `Members`. `Members` lists the arrays the
level holds, in the order `minmax`, `mean`, `var`, `count`. Every level holds
`minmax`. The last bin of a level can hold fewer samples than the others.

Levels always use the sample grid. A channel with runs does not date its bins
by run.

`ContinuousChannel.ReadLevel(ctx, level, startUs, endUs, opts)` returns an
iterator over `Bins`. It does not read raw samples. Level numbers start at 1,
and `ReadLevel` yields one error and no bins for a level the channel lacks.
Each `Bins` holds the bins `First` to `First+len(Min)-1`:

- `Min` and `Max` hold the extremes of each bin.
- `Mean`, `Var`, and `Count` are nil when the level lacks the member or the
  read left it out.
- A bin without a finite sample has a count of 0 and NaN statistics.
- `Bins.TimeUs(k)` returns the start time of bin `First+k`.

`LevelReadOptions` has two fields, and a nil pointer selects the defaults.
`Members` names the members to read besides `minmax`, which every read
returns. A nil slice reads every member the level holds. `MaxBins` is the
most bins in one `Bins`. A value of 0 or less selects `DefaultMaxBins`
(1048576), and a value above 33554432 counts as 33554432. Prefetching and
early exit work as for `Read`. A request for a member that the level lacks
yields an error.

### Choosing a level

`ContinuousChannel.LevelFor(startUs, endUs, bins)` returns the coarsest level
whose bins number at least `bins` in the window. It returns 0, the raw
samples, when no level holds that many. A value of `bins` below 1 counts as 1.
Use it to draw a window in about `bins` points: read the level it returns,
or the raw samples for 0.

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
	channel := bundle.Continuous()[0]

	const startUs, endUs = 0, 30_000_000
	level := channel.LevelFor(startUs, endUs, 1000)
	fmt.Println("level", level)
	if level == 0 {
		return
	}

	opts := &tszarr.LevelReadOptions{Members: []string{"count"}}
	bins := 0
	for b, err := range channel.ReadLevel(ctx, level, startUs, endUs, opts) {
		if err != nil {
			log.Fatal(err)
		}
		bins += len(b.Min)
	}
	fmt.Println(bins, "bins")
}
```

## Spans of data

`ContinuousChannel.Spans(ctx, startUs, endUs, level, gapUs)` returns the
time ranges of the window that hold data, in time order, as `Span` values
with a half-open `[StartUs, EndUs)`. It returns nil when nothing holds data.

- Level 0 reads the raw samples, and a raw sample holds data when it is
  finite. When level 1 has a count member, a raw read takes the bins whose
  count is 0 or the number of samples in the bin from the counts, and reads
  the samples of the other bins. A window that spans at least 1 MiB of level 1
  counts first reads the counts of a coarser level, and reads the level 1
  counts only where those counts leave the bins undecided. A level from 1
  reads that level, and `tszarr.CoarsestLevel` (-1) reads the coarsest
  level. A channel without levels uses its raw samples for `CoarsestLevel`.
- A bin holds data when its count is above 0. A level without a count member
  holds data when a `minmax` value is finite.
- A span runs from the floor of the start of its first entry to the ceiling of
  the end of its last entry, in whole microseconds. It stays inside the
  window and inside the channel, which spans `OffsetUs` to `EndUs`.
- A span that starts at most `gapUs` after the previous span ends joins it.
  A `gapUs` below 0 is an error.

Use `CoarsestLevel` to find where a long recording has data. A coarse level
reads far fewer bytes than the raw samples. The edges of a span are as precise
as the bins of the level.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	channel := bundle.Continuous()[3]

	spans, err := channel.Spans(ctx, math.MinInt64, math.MaxInt64,
		tszarr.CoarsestLevel, 1_000_000)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range spans {
		fmt.Printf("[%d, %d)\n", s.StartUs, s.EndUs)
	}
}
```

## Events

An `EventChannel` is a series of events sorted by time. It reports
`NumEvents`, `LabelNames` (nil when the channel names no labels), and
`MaxDurationUs` (the bound the channel states on every duration, or 0). Which
columns exist is in `HasDurations`, `HasLabels`, `HasValues`, `HasText`, and
`HasChannels`. `TextWidth` is the width in bytes of a text row, or 0.

`EventChannel.Read(ctx, startUs, endUs, opts)` returns an iterator over
`EventBatch` values in time order.

- A point event, which has no duration or a duration of 0, is in the window
  when its time is at or after `startUs` and before `endUs`.
- An interval is in the window when it starts before `endUs` and ends after
  `startUs`.
- `math.MinInt64` for `startUs` and `math.MaxInt64` for `endUs` leave that
  side open.

An `EventBatch` holds consecutive events. Entry `i` of every non-nil column
describes event `i` of the batch. A column is nil when the channel lacks it.

| Field | Type | Meaning |
| --- | --- | --- |
| `TimesUs` | `[]int64` | start time in microseconds |
| `DurationsUs` | `[]int64` | duration in microseconds |
| `Labels` | `[]uint16` | label number |
| `Values` | `[]float32` | value, in the unit of the channel |
| `Text` | `[]string` | text |
| `Channels` | `[][]int` | indices of the channels the event applies to |
| `Waveforms` | `[]float32` | snippets, `Waveform.Samples` values per event |

`Channels` lists the indices in ascending order. An empty slice names no
channel. `Waveforms` is nil unless the read asked for waveforms and the
channel holds them.

`EventReadOptions` has two fields, and a nil pointer selects the defaults.
`MaxEvents` is the most events in one batch. A value of 0 or less selects
`DefaultMaxEvents` (65536). A value above 67108864 counts as 67108864. A batch
holds fewer events when its text or channels column would pass 64 Mi bytes
(67108864). `Waveforms` asks for the snippets. A batch then holds at most
`DefaultMaxSamples` waveform values. The option does nothing on a channel
without waveforms.

An event that violates the specification is an error that matches
`ErrInvalidBundle`: a label at or above `len(LabelNames)`, a channel bit at or
above the number of channels, and text that is not valid UTF-8. Text ends at
the first zero byte of its row.

`EventChannel.NumLabels(ctx)` returns the number of label categories. It is
`len(LabelNames)` for a channel with names. Otherwise it is one more than the
largest label, or 1 for a channel without labels or events. That last case
reads the whole labels column on the first call.

`EventChannel.TimeRangeUs(ctx)` returns the start time of the first event and
the start time of the last event, in microseconds as stored. The last time
leaves out the duration of the last event. A channel without events returns
0 and 0, so check `NumEvents` first. The first call reads one row at each end
of the events array, and later calls read nothing.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	marks := bundle.Events()[1]

	opts := &tszarr.EventReadOptions{MaxEvents: 100}
	for batch, err := range marks.Read(ctx, math.MinInt64, math.MaxInt64,
		opts) {
		if err != nil {
			log.Fatal(err)
		}
		for i, t := range batch.TimesUs {
			name := marks.LabelNames[batch.Labels[i]]
			fmt.Printf("%d us: %s (%s)\n", t, batch.Text[i], name)
		}
	}
}
```

### Waveforms

An event channel can hold a snippet of samples around each event
(`HasWaveforms`) and a mean snippet for each label (`HasWaveformMean`).
`EventChannel.Waveform` is nil when the channel holds neither. Otherwise it is
a `WaveformInfo`:

- `Samples` is the number of samples in a snippet.
- `PeriodUs` is the time between two samples of a snippet.
- `EventSample` is the index of the sample recorded at the time of the event.
- `WaveformInfo.TimeUs(k)` returns the time of sample `k` in microseconds from
  the time of the event.

To read the snippets of events, set `EventReadOptions.Waveforms`. Row `i` of
`EventBatch.Waveforms` is `Waveforms[i*Samples : (i+1)*Samples]`.

`EventChannel.WaveformMean(ctx)` returns the mean snippets in row-major order.
Row `j` is the mean of the snippets of the events with label `j`, and holds NaN
for a sample with no finite value. It returns nil when the channel has no
`waveform_mean` array.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	spikes := bundle.Events()[0]
	info := spikes.Waveform
	if info == nil {
		log.Fatal("channel has no waveforms")
	}

	means, err := spikes.WaveformMean(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for label := range len(means) / info.Samples {
		row := means[label*info.Samples : (label+1)*info.Samples]
		fmt.Printf("label %d: first %.4f, at event %.4f\n", label, row[0],
			row[info.EventSample])
	}

	opts := &tszarr.EventReadOptions{Waveforms: true, MaxEvents: 1000}
	for batch, err := range spikes.Read(ctx, 0, math.MaxInt64, opts) {
		if err != nil {
			log.Fatal(err)
		}
		if batch.Waveforms == nil {
			fmt.Println("no snippet for each event")
			break
		}
		first := batch.Waveforms[:info.Samples]
		fmt.Printf("event 0 at %d us: %.4f\n", batch.TimesUs[0], first[0])
		break
	}
}
```

### Count levels

A count level is a pyramid of event counts. `EventChannel.CountLevels()`
lists them in order, or returns nil. A `CountLevel` has a `Number` (from 1), a
`PeriodUs` bin width, an `OffsetUs` that is a multiple of the period and can be
negative, `Bins`, and `NumLabels`. Bin `i` covers `[OffsetUs + i*PeriodUs,
OffsetUs + (i+1)*PeriodUs)` and counts the events of each label that start in
it.

`EventChannel.CountLevelFor(ctx, startUs, endUs, bins)` returns the coarsest
count level whose bins number at least `bins` in the window. It returns 0,
the events, when no level holds that many, and for a channel without events
or count levels. A value of `bins` below 1 counts as 1. A `startUs` of
`math.MinInt64` stands for the time of the first event, and an `endUs` of
`math.MaxInt64` stands for 1 microsecond after the last event. Only an open
bound reads from the store.

`EventChannel.ReadCounts(ctx, level, startUs, endUs)` returns one `Counts`
with the bins that overlap the window. A window outside the level, or one that
ends at or before its start, gives no bins. A window of more than 64 Mi
counts (67108864) is an error. `Counts` holds:

- `First`, the index of the first bin, and `Len()`, the number of bins.
- `Count`, a `[]uint32` in row-major order. Entry `i*NumLabels+j` is bin
  `First+i` and label `j`.
- `LabelNames`, which is nil when the channel names no labels.
- `Counts.TimeUs(k)`, the start time of bin `First+k`.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	bundle, err := tszarr.Open(ctx, store.NewFileStore("bundle.zarr"), nil)
	if err != nil {
		log.Fatal(err)
	}
	spikes := bundle.Events()[0]

	level, err := spikes.CountLevelFor(ctx, math.MinInt64, math.MaxInt64, 100)
	if err != nil {
		log.Fatal(err)
	}
	if level == 0 {
		log.Fatal("read the events instead")
	}
	counts, err := spikes.ReadCounts(ctx, level, 0, 40_000_000)
	if err != nil {
		log.Fatal(err)
	}
	for i := range counts.Len() {
		row := counts.Count[i*counts.NumLabels : (i+1)*counts.NumLabels]
		fmt.Printf("%.0f us: %v\n", counts.TimeUs(i), row)
	}
}
```

## Caching and the request pattern

The reader keeps two caches in memory for each `Bundle`. They hold decoded
chunks and shard indexes. Neither expires an entry, so a `Bundle` suits a
store whose objects do not change. Each `EventChannel` also remembers the
times of up to 255 events that its window searches read, whatever the chunk
cache holds. A load that fails is not cached. Concurrent loads of the same
bytes share one fetch.

- The chunk cache holds decoded chunks up to `Options.CacheBytes`. It evicts
  the least recently used chunk first. A chunk larger than the budget is not
  cached.
- The shard index cache holds up to 64 MiB. You cannot change it.

Reads of an array go to the store as follows.

- `Open` reads `zarr.json` and `recording.json`. No read of a channel touches
  another metadata object.
- A sharded array reads the index of a shard with one `GetSuffix` of
  `16*slots+4` bytes, then the chunks it needs with one `GetRange` from the
  lowest offset to the highest end of the present chunks. A shard whose index
  the cache lacks and whose chunks are all needed is one `Get` of the whole
  object.
- An array without shards reads each chunk it needs with one `Get`.
- A shard or chunk that the store does not hold reads as the fill value of the
  array: NaN for `float32` and 0 for integers.
- Reads that touch several shards fetch them concurrently, up to
  `Options.MaxConcurrentReads` across the whole `Bundle`.

A second read of the same window, or of a window in the same chunks, sends no
request while the chunk cache holds them. Put a `store.DiskCache` below the
reader to keep the answers across runs. Over a network, read a level that
`LevelFor` chooses when you draw a long window.

## Concurrency

A `Bundle` and the channels it returns are safe for concurrent use. Their
exported fields are read-only. Every `Store` must also be safe for concurrent
use, and the three stores in this module are.

`Read` and `ReadLevel` fetch up to `Options.MaxConcurrentReads` pieces ahead
of the caller. They hold at most that many pieces plus the one the caller has.
Call a read from any goroutine. Stop a loop with `break` or cancel the context,
and the read returns after the fetches in progress end.

A read decodes the chunks of one shard on up to `GOMAXPROCS` goroutines.

## Limits on untrusted bundles

The reader checks the sizes that a bundle declares before it allocates
memory. A bundle that exceeds one of these limits fails with an error that
matches `ErrInvalidBundle`.

- A shard index is at most 64 MiB (16 bytes for each slot and a 4-byte
  checksum).
- A decoded chunk is at most 256 MiB. The zstd decoder stops at the same
  size.
- The runs array is at most 256 MiB.
- The magnitude of every time and duration attribute is below 2^53
  microseconds.
- A level has fewer than 2^32 samples in a bin.

A read also has limits. One read of a column holds at most 64 Mi elements
(67108864), and a larger request is an error that asks for a narrower window.
That error does not match `ErrInvalidBundle`.
The options `MaxSamples`, `MaxBins`, and `MaxEvents` bound the size of each
piece that a read yields. The window of `ReadCounts` has its own limit, which
the count levels section gives.

The reader does not check that the samples outside runs are NaN. The
specification allows a reader to accept such a bundle.

## Errors

Match the errors of this module with `errors.Is`.

| Error | Meaning |
| --- | --- |
| `tszarr.ErrNotBundle` | The store has no bundle: the root `zarr.json` is missing, is an array, or lacks consolidated metadata. |
| `tszarr.ErrUnsupportedVersion` | The major version of the bundle is not 1. |
| `tszarr.ErrInvalidBundle` | The bundle breaks the specification in a way the reader detects. The message names the node. |
| `store.ErrNotFound` | The store has no object under the key. |
| `store.ErrForbidden` | The server refused access to an object. |

A store error passes through the reader wrapped, so `errors.Is` finds it. A
missing root `zarr.json` matches both `ErrNotBundle` and `store.ErrNotFound`.
A corrupt chunk, a failed checksum, and unsupported array metadata match
`ErrInvalidBundle`. An error from the context, such as `context.Canceled`,
matches `errors.Is` too.

An argument that cannot be right returns an error that matches none of these:
an unknown level, a negative `gapUs`, or a request that is too large.
Every message starts with `tszarr:`, `store:`, or `zarr:`, and names what is
wrong and what is valid.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func main() {
	ctx := context.Background()
	_, err := tszarr.Open(ctx, store.NewFileStore("missing.zarr"), nil)
	switch {
	case err == nil:
		fmt.Println("opened")
	case errors.Is(err, tszarr.ErrNotBundle):
		fmt.Println("not a bundle:", err)
	case errors.Is(err, store.ErrForbidden):
		log.Fatal("access denied: ", err)
	default:
		log.Fatal(err)
	}
}
```

[spec]: https://github.com/Pennsieve/timeseries-zarr-py/blob/v0.1.0a14/docs/spec.md
