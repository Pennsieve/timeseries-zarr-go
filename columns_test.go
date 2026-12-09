package tszarr

import (
	"math"
	"strings"
	"testing"
)

func TestReadElementsBoundsTheAllocation(t *testing.T) {
	tests := []struct {
		name        string
		shape       []int64
		start, stop int64
		want        int64
		wantErr     string
	}{
		{"rank 1 range", []int64{100}, 10, 30, 20, ""},
		{"rank 2 range", []int64{100, 3}, 10, 30, 60, ""},
		{"empty range", []int64{100, 3}, 5, 5, 0, ""},
		{"zero width", []int64{100, 0}, 0, 100, 0, ""},
		{"exactly the limit", []int64{maxReadElements, 2}, 0,
			maxReadElements / 2, maxReadElements, ""},
		{"one element over the limit", []int64{maxReadElements + 1}, 0,
			maxReadElements + 1, 0, "more than"},
		{"huge row count", []int64{1 << 62, 3}, 0, 1 << 62, 0,
			"more than"},
		{"widest range", []int64{math.MaxInt64, 3}, math.MinInt64 + 1,
			math.MaxInt64, 0, "not a range"},
		{"product wraps", []int64{1 << 62, 8}, 0, 1 << 62, 0, "more than"},
		{"huge row width", []int64{4, 1 << 62}, 0, 4, 0, "more than"},
		{"reversed range", []int64{100}, 30, 10, 0, "not a range"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readElements("a", tt.shape, tt.start, tt.stop)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err,
						tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Errorf("got %d, %v; want %d", got, err, tt.want)
			}
		})
	}
}
