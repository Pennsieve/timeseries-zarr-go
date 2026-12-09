package tszarr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// recordingKey is the key of the optional recording.json of a bundle.
const recordingKey = "recording.json"

// leapSecond matches second 60 of an uppercase RFC 3339 time. Group 1
// holds the date separator, the hours, and the minutes before it.
var leapSecond = regexp.MustCompile(`([T ]\d{2}:\d{2}:)60(?:[.Z+-]|$)`)

// Recording is the content of the recording.json of a bundle.
type Recording struct {
	// ReferenceTime is the instant that time 0 of the bundle stands for.
	// It is the zero time when the file omits it.
	ReferenceTime time.Time

	// SessionStartTime is session.start_time, the instant acquisition
	// began. It is the zero time when the file omits it.
	SessionStartTime time.Time

	// Subject, Session, and Source are the JSON objects of the same
	// name. Each is nil when the file omits it.
	Subject, Session, Source json.RawMessage

	// JSON is the content of the file.
	JSON []byte
}

// Recording returns the content of the recording.json of the bundle. It
// reports false when the bundle has none.
func (b *Bundle) Recording() (Recording, bool) {
	if b.recording == nil {
		return Recording{}, false
	}
	r := *b.recording
	r.Subject = bytes.Clone(r.Subject)
	r.Session = bytes.Clone(r.Session)
	r.Source = bytes.Clone(r.Source)
	r.JSON = bytes.Clone(r.JSON)
	return r, true
}

// parseRecording parses the content of a recording.json file.
func parseRecording(data []byte) (*Recording, error) {
	if !utf8.Valid(data) {
		return nil, invalidf("%s is not valid UTF-8", recordingKey)
	}
	trimmed := bytes.TrimSpace(data)
	var document map[string]json.RawMessage
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, invalidf("%s must hold a JSON object", recordingKey)
	}
	if err := json.Unmarshal(trimmed, &document); err != nil {
		return nil, invalidf("%s is not valid JSON: %v", recordingKey, err)
	}
	r := &Recording{JSON: bytes.Clone(data)}
	var err error
	if r.Subject, err = recordingObject(document, "subject"); err != nil {
		return nil, err
	}
	if r.Session, err = recordingObject(document, "session"); err != nil {
		return nil, err
	}
	if r.Source, err = recordingObject(document, "source"); err != nil {
		return nil, err
	}
	r.ReferenceTime, err = recordingTime(document, "reference_time",
		"reference_time")
	if err != nil {
		return nil, err
	}
	if r.Session != nil {
		var session map[string]json.RawMessage
		if err := json.Unmarshal(r.Session, &session); err != nil {
			return nil, invalidf("%s: session must be an object",
				recordingKey)
		}
		r.SessionStartTime, err = recordingTime(session, "start_time",
			"session.start_time")
		if err != nil {
			return nil, err
		}
	}
	return r, nil
}

// recordingObject returns the object under key, or nil when the key is
// absent.
func recordingObject(document map[string]json.RawMessage,
	key string) (json.RawMessage, error) {
	raw, ok := document[key]
	if !ok {
		return nil, nil
	}
	var object map[string]json.RawMessage
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &object) != nil {
		return nil, invalidf("%s: %s must be an object, got %s",
			recordingKey, key, shorten(raw))
	}
	return raw, nil
}

// recordingTime returns the RFC 3339 time under key, or the zero time when
// the key is absent. The name identifies the key in error messages.
func recordingTime(document map[string]json.RawMessage, key,
	name string) (time.Time, error) {
	raw, ok := document[key]
	if !ok {
		return time.Time{}, nil
	}
	var text string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &text) != nil {
		return time.Time{}, invalidf("%s: %s must be a string, got %s",
			recordingKey, name, shorten(raw))
	}
	t, err := parseTime(text)
	if err != nil {
		return time.Time{}, invalidf("%s: %s must be an RFC 3339 time with "+
			"a UTC offset, got %q: %v", recordingKey, name, text, err)
	}
	return t, nil
}

// parseTime parses an RFC 3339 time. The letters T and Z may be lowercase,
// and a space may replace the T. Second 60 is the first instant of the
// next minute. The result drops any fraction finer than a microsecond and
// keeps the UTC offset of the text.
func parseTime(text string) (time.Time, error) {
	text = strings.ToUpper(text)
	if len(text) > 10 && text[10] == ' ' {
		text = text[:10] + "T" + text[11:]
	}
	t, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		match := leapSecond.FindStringSubmatchIndex(text)
		if match == nil {
			return time.Time{}, err
		}
		// Group 1 ends where the digits "60" start.
		at := match[3]
		t, err = time.Parse(time.RFC3339Nano,
			text[:at]+"59"+text[at+2:])
		if err != nil {
			return time.Time{}, err
		}
		t = t.Add(time.Second)
	}
	_, offset := t.Zone()
	if offset <= -24*3600 || offset >= 24*3600 {
		return time.Time{}, fmt.Errorf("the UTC offset is 24 hours or more")
	}
	if t.Year() < 1 || t.Year() > 9999 {
		return time.Time{}, fmt.Errorf("the year is outside 1 through 9999")
	}
	zone := time.UTC
	if offset != 0 {
		zone = time.FixedZone("", offset)
	}
	return t.Truncate(time.Microsecond).In(zone), nil
}
