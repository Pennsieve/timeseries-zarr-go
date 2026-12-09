package tszarr

import "strconv"

// EventChannel is a time-sorted series of events with optional columns.
//
// An EventChannel is safe for concurrent use.
type EventChannel struct {
	ChannelInfo

	env          *env
	nodes        *channelNodes
	channelCount int
}

// parseEvent returns the event channel that a channel group describes.
// The count is the number of channel groups of the bundle.
func parseEvent(index int, fields tszFields, nodes *channelNodes,
	env *env, count int) (*EventChannel, error) {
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
		env:          env,
		nodes:        nodes,
		channelCount: count,
	}, nil
}
