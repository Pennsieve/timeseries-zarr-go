package tszarr

import (
	"context"
	"strconv"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// WaveformInfo describes the snippets of an event channel: one trace of
// Samples values around each event, and one mean trace for each label.
type WaveformInfo struct {
	// Samples is the number of samples in a snippet.
	Samples int

	// PeriodUs is the time between two samples of a snippet in
	// microseconds.
	PeriodUs float64

	// EventSample is the index of the sample that was recorded at the time
	// of the event.
	EventSample int
}

// TimeUs returns the time of sample k of a snippet in microseconds from
// the time of the event, one binary64 rounding per operation. It does not
// check k.
func (w WaveformInfo) TimeUs(k int) float64 {
	return float64(float64(k-w.EventSample) * w.PeriodUs)
}

// parseSnippets returns the array name of an event channel with its
// timing, or nil when the channel lacks the array. A negative rows accepts
// any number of rows.
func (e *EventChannel) parseSnippets(name string, rows int64) (*zarr.Array,
	*WaveformInfo, error) {
	array, err := e.column(name, floatRows, rows)
	if err != nil || array == nil {
		return nil, nil, err
	}
	where := "channel " + strconv.Itoa(e.Index) + " " + name
	meta := array.Metadata()
	fields, err := parseTSZ(meta.Attributes, where)
	if err != nil {
		return nil, nil, err
	}
	period, err := fields.positiveNumber(where, "period_us")
	if err != nil {
		return nil, nil, err
	}
	sample, err := fields.nonnegativeInteger(where, "event_sample", 0)
	if err != nil {
		return nil, nil, err
	}
	if samples := meta.Shape[1]; sample >= samples {
		return nil, nil, invalidf("%s: tsz.event_sample must be below the "+
			"%d samples of a snippet, got %d", where, samples, sample)
	}
	return array, &WaveformInfo{Samples: int(meta.Shape[1]),
		PeriodUs: period, EventSample: int(sample)}, nil
}

// parseWaveforms reads the waveforms and waveform_mean arrays of the
// channel and checks them against the labels and against each other.
func (e *EventChannel) parseWaveforms() error {
	var mean *WaveformInfo
	var err error
	if e.waveforms, e.Waveform, err = e.parseSnippets("waveforms",
		e.NumEvents); err != nil {
		return err
	}
	if e.waveformMean, mean, err = e.parseSnippets("waveform_mean",
		-1); err != nil {
		return err
	}
	e.HasWaveforms = e.waveforms != nil
	e.HasWaveformMean = e.waveformMean != nil
	if mean == nil {
		return nil
	}
	where := "channel " + strconv.Itoa(e.Index) + " waveform_mean"
	if e.labels != nil {
		if err := e.checkMeanRows(where); err != nil {
			return err
		}
	}
	if e.Waveform != nil {
		want := e.Waveform
		switch {
		case mean.Samples != want.Samples:
			return invalidf("%s: samples must match waveforms, which has "+
				"%d, got %d", where, want.Samples, mean.Samples)
		case mean.PeriodUs != want.PeriodUs:
			return invalidf("%s: period_us must match waveforms, which has "+
				"%v, got %v", where, want.PeriodUs, mean.PeriodUs)
		case mean.EventSample != want.EventSample:
			return invalidf("%s: event_sample must match waveforms, which "+
				"has %d, got %d", where, want.EventSample, mean.EventSample)
		}
	}
	e.Waveform = mean
	return nil
}

// checkMeanRows checks that waveform_mean has one row per label. The
// number of labels comes from the metadata of the channel, or from count
// level 1 when only the data fixes it.
func (e *EventChannel) checkMeanRows(where string) error {
	shape := e.waveformMean.Metadata().Shape
	if want, reason := e.knownLabels(); want > 0 {
		if shape[0] != want {
			return invalidf("%s: must have %d rows, %s, got shape %v",
				where, want, reason, shape)
		}
	} else if len(e.countLevels) > 0 &&
		shape[0] != int64(e.countLevels[0].NumLabels) {
		return invalidf("%s: must have the %d label columns of count level "+
			"1 as rows, got shape %v", where, e.countLevels[0].NumLabels,
			shape)
	}
	return nil
}

// WaveformMean returns the mean snippet of each label in row-major order:
// row j holds the mean of the snippets of the events with label j. A row
// holds NaN for a sample with no finite value. It returns nil when the
// channel has no waveform_mean array.
func (e *EventChannel) WaveformMean(ctx context.Context) ([]float32, error) {
	if e.waveformMean == nil {
		return nil, nil
	}
	rows := e.waveformMean.Metadata().Shape[0]
	return readFloats(ctx, e.waveformMean, 0, rows)
}
