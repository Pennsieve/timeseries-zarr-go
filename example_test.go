package tszarr_test

import (
	"context"
	"fmt"
	"log"
	"math"

	tszarr "github.com/pennsieve/timeseries-zarr-go"
	"github.com/pennsieve/timeseries-zarr-go/store"
)

func openSample() *tszarr.Bundle {
	s := store.NewFileStore("testdata/sample.zarr")
	b, err := tszarr.Open(context.Background(), s, nil)
	if err != nil {
		log.Fatal(err)
	}
	return b
}

func ExampleOpen() {
	s := store.NewFileStore("testdata/sample.zarr")
	b, err := tszarr.Open(context.Background(), s, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("version %s with %d channels\n", b.Version(),
		len(b.Channels()))
	// Output:
	// version 1.0 with 6 channels
}

func ExampleBundle_Channels() {
	b := openSample()
	for _, c := range b.Channels() {
		info := c.Info()
		fmt.Printf("%d %s %q %q\n", info.Index, info.Kind, info.Name,
			info.Unit)
	}
	// Output:
	// 0 continuous "Sine A" "uV"
	// 1 continuous "Sine B" "uV"
	// 2 continuous "Noise" "uV"
	// 3 continuous "Paused A" "uV"
	// 4 event "Unit A" ""
	// 5 event "Marks" ""
}

func ExampleContinuousChannel_Read() {
	c := openSample().Continuous()[0]
	for s, err := range c.Read(context.Background(), 0, 5000, nil) {
		if err != nil {
			log.Fatal(err)
		}
		for k, v := range s.Values {
			fmt.Printf("%.0f us: %.4f\n", s.TimeUs(k), v)
		}
	}
	// Output:
	// 0 us: 0.0000
	// 1000 us: 1.5705
	// 2000 us: 3.1395
	// 3000 us: 4.7054
	// 4000 us: 6.2667
}

func ExampleContinuousChannel_ReadLevel() {
	c := openSample().Continuous()[0]
	level := c.LevelFor(0, 30_000_000, 1000)
	fmt.Println("level", level)
	for b, err := range c.ReadLevel(context.Background(), 1, 0, 12_000,
		nil) {
		if err != nil {
			log.Fatal(err)
		}
		for k := range b.Min {
			fmt.Printf("%.0f us: min %.4f max %.4f count %d\n", b.TimeUs(k),
				b.Min[k], b.Max[k], b.Count[k])
		}
	}
	// Output:
	// level 2
	// 0 us: min 0.0000 max 4.7054 count 4
	// 4000 us: min 6.2667 max 10.9072 count 4
	// 8000 us: min 12.4345 max 16.9369 count 4
}

func ExampleContinuousChannel_Spans() {
	c := openSample().Continuous()[3]
	spans, err := c.Spans(context.Background(), math.MinInt64,
		math.MaxInt64, 0, 0)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range spans {
		fmt.Printf("[%d, %d)\n", s.StartUs, s.EndUs)
	}
	// Output:
	// [0, 10000000)
	// [12000400, 22000400)
}

func ExampleEventChannel_Read() {
	e := openSample().Events()[1]
	for b, err := range e.Read(context.Background(), 10_000_000, 21_000_000,
		nil) {
		if err != nil {
			log.Fatal(err)
		}
		for i, t := range b.TimesUs {
			fmt.Printf("%d us: %s, label %d, channels %v\n", t, b.Text[i],
				b.Labels[i], b.Channels[i])
		}
	}
	// Output:
	// 10000000 us: seizure, label 0, channels [0]
	// 12000000 us: spike, label 1, channels [0]
	// 15500000 us: spike, label 1, channels [1]
	// 20000000 us: note: reviewed, label 2, channels []
}

func ExampleEventChannel_ReadCounts() {
	e := openSample().Events()[0]
	level, err := e.CountLevelFor(context.Background(), math.MinInt64,
		math.MaxInt64, 100)
	if err != nil {
		log.Fatal(err)
	}
	counts, err := e.ReadCounts(context.Background(), level, 0, 40_000_000)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("level", level, "bins", counts.Len())
	for i := range 2 {
		fmt.Printf("%.0f us: %v\n", counts.TimeUs(i),
			counts.Count[i*counts.NumLabels:(i+1)*counts.NumLabels])
	}
	// Output:
	// level 4 bins 3
	// 0 us: [40 40 39]
	// 16384000 us: [40 40 40]
}
