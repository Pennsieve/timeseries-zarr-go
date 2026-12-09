package tszarr

import (
	"strconv"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// EventChannel is a time-sorted series of events with optional columns.
//
// An EventChannel is safe for concurrent use.
type EventChannel struct {
	ChannelInfo

	reader       *zarr.Reader
	nodes        *channelNodes
	channelCount int
}

// parseEvent returns the event channel that a channel group describes.
// The count is the number of channel groups of the bundle.
func parseEvent(index int, fields tszFields, nodes *channelNodes,
	reader *zarr.Reader, count int) (*EventChannel, error) {
	where := "channel " + strconv.Itoa(index)
	info, err := parseInfo(index, KindEvent, fields)
	if err != nil {
		return nil, err
	}
	if info.Unit, err = fields.optionalString(where, "unit"); err != nil {
		return nil, err
	}
	return &EventChannel{
		ChannelInfo:  info,
		reader:       reader,
		nodes:        nodes,
		channelCount: count,
	}, nil
}
