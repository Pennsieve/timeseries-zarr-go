package tszarr

import (
	"math"
	"math/big"
	"testing"
)

// bruteRange finds the range of the entries that overlap [startUs, endUs)
// by testing every entry against the window with exact ratios.
func bruteRange(startUs, endUs, offsetUs int64, period *big.Rat,
	length int64) (first, stop int64) {
	start := new(big.Rat).SetInt64(startUs)
	end := new(big.Rat).SetInt64(endUs)
	first, stop = length, length
	for i := int64(0); i < length; i++ {
		begin := new(big.Rat).Mul(period, new(big.Rat).SetInt64(i))
		begin.Add(begin, new(big.Rat).SetInt64(offsetUs))
		finish := new(big.Rat).Add(begin, period)
		if first == length && finish.Cmp(start) > 0 {
			first = i
		}
		if begin.Cmp(end) >= 0 {
			stop = i
			break
		}
	}
	if endUs <= startUs {
		return first, first
	}
	return first, max(stop, first)
}

func TestIndexRangeMatchesBruteForce(t *testing.T) {
	rates := []struct {
		name string
		hz   float64
	}{
		{"30 kHz", 30000},
		{"24414.0625 Hz", 24414.0625},
		{"1 kHz", 1000},
		{"a rate that is not exact in binary", 22050.1},
	}
	const length = 48
	for _, rate := range rates {
		for _, offset := range []int64{0, 7, -3333} {
			for _, perBin := range []int64{1, 4} {
				period := entryPeriod(rate.hz, perBin)
				t.Run(rate.name, func(t *testing.T) {
					checkBruteForce(t, offset, period, length)
				})
			}
		}
	}
}

func checkBruteForce(t *testing.T, offset int64, period *big.Rat,
	length int64) {
	t.Helper()
	// Times at and next to the start of every entry, before the grid, and
	// past its end, plus windows that grow from there.
	var times []int64
	for i := int64(-3); i <= length+3; i++ {
		begin, _ := new(big.Float).Mul(new(big.Float).SetRat(period),
			big.NewFloat(float64(i))).Float64()
		center := offset + int64(math.Round(begin))
		for d := int64(-2); d <= 2; d++ {
			times = append(times, center+d)
		}
	}
	for _, start := range times {
		for _, width := range []int64{0, 1, 2, 3, 50} {
			end := start + width
			first, stop := indexRange(start, end, offset, period, length)
			wantFirst, wantStop := bruteRange(start, end, offset, period,
				length)
			if first != wantFirst || stop != wantStop {
				t.Fatalf("indexRange(%d, %d, offset %d, period %v) = "+
					"[%d, %d), want [%d, %d)", start, end, offset,
					period.FloatString(6), first, stop, wantFirst, wantStop)
			}
		}
	}
}

func TestIndexRangeEdges(t *testing.T) {
	period := entryPeriod(1000, 1)
	tests := []struct {
		name                string
		start, end          int64
		offset, length      int64
		wantFirst, wantStop int64
	}{
		{"whole grid", 0, 10000, 0, 10, 0, 10},
		{"empty window at a sample", 3000, 3000, 0, 10, 3, 3},
		{"empty window inside a sample", 3500, 3500, 0, 10, 3, 3},
		{"end before start", 5000, 2000, 0, 10, 5, 5},
		{"sample that overlaps the start is included", 2500, 4000, 0, 10,
			2, 4},
		{"sample that starts at the end is excluded", 2000, 4000, 0, 10,
			2, 4},
		{"sample that starts before the end is included", 2000, 4001, 0, 10,
			2, 5},
		{"before the grid", -9000, -5000, 0, 10, 0, 0},
		{"past the grid", 20000, 30000, 0, 10, 10, 10},
		{"starts before and ends inside", -5000, 3000, 0, 10, 0, 3},
		{"offset shifts the grid", 5000, 8000, 5000, 10, 0, 3},
		{"negative offset", -2500, 500, -3000, 10, 0, 4},
		{"extreme bounds cover the grid", math.MinInt64, math.MaxInt64, 0,
			10, 0, 10},
		{"extreme start", math.MinInt64, 2000, 0, 10, 0, 2},
		{"extreme end", 2000, math.MaxInt64, 0, 10, 2, 10},
		{"extreme offset", 0, 1000, math.MinInt64, 10, 10, 10},
		{"empty grid", 0, 1000, 0, 0, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			first, stop := indexRange(tc.start, tc.end, tc.offset, period,
				tc.length)
			if first != tc.wantFirst || stop != tc.wantStop {
				t.Errorf("indexRange() = [%d, %d), want [%d, %d)", first,
					stop, tc.wantFirst, tc.wantStop)
			}
		})
	}
}

func TestEntryPeriodIsExact(t *testing.T) {
	if got := entryPeriod(1000, 4); got.Cmp(big.NewRat(4000, 1)) != 0 {
		t.Errorf("entryPeriod(1000, 4) = %v, want 4000", got)
	}
	// 24414.0625 Hz is 390625 / 16 Hz, so the period is 16e6 / 390625.
	if got := entryPeriod(24414.0625, 1); got.Cmp(
		big.NewRat(16000000, 390625)) != 0 {
		t.Errorf("entryPeriod(24414.0625, 1) = %v, want 16e6/390625", got)
	}
	// 0.1 is not exact in binary64: the period differs from 10 s.
	if got := entryPeriod(0.1, 1); got.Cmp(big.NewRat(10000000, 1)) == 0 {
		t.Error("entryPeriod(0.1, 1) rounded the rate")
	}
	for _, bad := range []float64{0, -1, math.Inf(1), math.NaN()} {
		if got := entryPeriod(bad, 1); got != nil {
			t.Errorf("entryPeriod(%v, 1) = %v, want nil", bad, got)
		}
	}
}

func TestGridTimeUs(t *testing.T) {
	tests := []struct {
		name          string
		index, offset int64
		rateHz        float64
		perBin        int64
		want          float64
	}{
		{"first sample", 0, 500, 1000, 1, 500},
		{"1 kHz", 7, 0, 1000, 1, 7000},
		{"30 kHz rounds once", 1, 0, 30000, 1, 1e6 / 30000},
		{"30 kHz sample 3", 3, 0, 30000, 1, 3e6 / 30000},
		{"24414.0625 Hz", 1, 0, 24414.0625, 1, 40.96},
		{"bin start", 5, -10, 30000, 4, -10 + 20e6/30000},
		{"negative offset", 2, -5000, 1000, 1, -3000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := gridTimeUs(tc.index, tc.offset, tc.rateHz, tc.perBin)
			if math.Float64bits(got) != math.Float64bits(tc.want) {
				t.Errorf("gridTimeUs() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOriginTimeUsAgreesWithTheGridAtTheOrigin(t *testing.T) {
	for _, rate := range []float64{1000, 30000, 24414.0625, 22050.1} {
		for _, index := range []int64{0, 1, 2, 999, 123456789} {
			grid := gridTimeUs(index, 250, rate, 1)
			origin := originTimeUs(index, 0, 250, rate)
			if math.Float64bits(grid) != math.Float64bits(origin) {
				t.Errorf("rate %v index %d: grid %v, origin %v", rate,
					index, grid, origin)
			}
		}
	}
	if got := originTimeUs(2204, 2200, 2200400, 1000); got != 2204400 {
		t.Errorf("originTimeUs() = %v, want 2204400", got)
	}
}
