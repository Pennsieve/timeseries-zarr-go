package tszarr

import (
	"math/big"
)

// microsecondsPerSecond converts a rate in hertz to a period.
const microsecondsPerSecond = 1e6

// entryPeriod returns the exact number of microseconds that one entry of a
// grid spans. An entry is one raw sample, or one bin of samplesPerBin
// samples. The period is the exact binary64 value of rateHz as a ratio, so
// it is not rounded.
func entryPeriod(rateHz float64, samplesPerBin int64) *big.Rat {
	rate := new(big.Rat).SetFloat64(rateHz)
	if rate == nil || rate.Sign() <= 0 {
		return nil
	}
	period := new(big.Rat).SetInt64(samplesPerBin)
	period.Mul(period, new(big.Rat).SetFloat64(microsecondsPerSecond))
	return period.Quo(period, rate)
}

// floorIndex returns the largest integer that is at most
// (timeUs - offsetUs) / period.
func floorIndex(timeUs, offsetUs int64, period *big.Rat) *big.Int {
	n := new(big.Int).Sub(big.NewInt(timeUs), big.NewInt(offsetUs))
	n.Mul(n, period.Denom())
	return n.Div(n, period.Num())
}

// ceilIndex returns the smallest integer that is at least
// (timeUs - offsetUs) / period.
func ceilIndex(timeUs, offsetUs int64, period *big.Rat) *big.Int {
	n := new(big.Int).Sub(big.NewInt(offsetUs), big.NewInt(timeUs))
	n.Mul(n, period.Denom())
	n.Div(n, period.Num())
	return n.Neg(n)
}

// clampIndex returns v limited to [0, limit].
func clampIndex(v *big.Int, limit int64) int64 {
	if v.Sign() <= 0 {
		return 0
	}
	if !v.IsInt64() || v.Int64() > limit {
		return limit
	}
	return v.Int64()
}

// indexRange returns the half-open range of the entries of a grid that
// overlap the window [startUs, endUs). Entry i of the grid starts at
// offsetUs + i*period and the grid holds length entries. An entry that
// starts at endUs is outside the range. A window that ends at or before its
// start, or that lies outside the grid, gives an empty range.
func indexRange(startUs, endUs, offsetUs int64, period *big.Rat,
	length int64) (first, stop int64) {
	first = clampIndex(floorIndex(startUs, offsetUs, period), length)
	if endUs <= startUs {
		return first, first
	}
	stop = clampIndex(ceilIndex(endUs, offsetUs, period), length)
	return first, max(stop, first)
}

// gridTimeUs returns the time in microseconds of entry index of a grid
// whose entries span samplesPerBin samples. Each rounding step is explicit:
// the product of the index and the width, the scaling to microseconds, the
// division by the rate, and the sum with the offset.
func gridTimeUs(index, offsetUs int64, rateHz float64,
	samplesPerBin int64) float64 {
	samples := float64(float64(index) * float64(samplesPerBin))
	scaled := float64(samples * microsecondsPerSecond)
	return float64(offsetUs) + float64(scaled/rateHz)
}

// originTimeUs returns the time in microseconds of sample index when the
// sample at originIndex is at originUs and the samples between them are one
// sample period apart.
func originTimeUs(index, originIndex, originUs int64,
	rateHz float64) float64 {
	elapsed := float64(float64(index-originIndex) * microsecondsPerSecond)
	return float64(originUs) + float64(elapsed/rateHz)
}

// ceilRat returns the smallest integer that is at least r.
func ceilRat(r *big.Rat) *big.Int {
	n := new(big.Int).Neg(r.Num())
	n.Div(n, r.Denom())
	return n.Neg(n)
}
