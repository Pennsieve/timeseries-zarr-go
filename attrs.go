package tszarr

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
)

// timeLimitUs is the exclusive bound on the magnitude of every time and
// duration attribute, in microseconds.
const timeLimitUs = 1 << 53

// tszFields is the tsz object of the attributes of a node.
type tszFields map[string]json.RawMessage

// parseTSZ returns the tsz object of node attributes. The where string
// names the node in error messages.
func parseTSZ(attributes json.RawMessage, where string) (tszFields, error) {
	var attrs map[string]json.RawMessage
	if len(attributes) > 0 {
		if err := json.Unmarshal(attributes, &attrs); err != nil {
			return nil, invalidf("%s: attributes must be an object", where)
		}
	}
	raw, ok := attrs["tsz"]
	if !ok {
		return nil, invalidf("%s: tsz is missing; it must be an object", where)
	}
	var fields tszFields
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, invalidf("%s: tsz must be an object, got %s", where,
			shorten(raw))
	}
	return fields, nil
}

// shorten returns raw JSON for an error message, cut to a readable length.
func shorten(raw json.RawMessage) string {
	const limit = 40
	if len(raw) > limit {
		return string(raw[:limit]) + "..."
	}
	return string(raw)
}

func (f tszFields) invalid(where, key, want string) error {
	return invalidf("%s: tsz.%s must be %s, got %s", where, key, want,
		shorten(f[key]))
}

// requiredString returns the string under key.
func (f tszFields) requiredString(where, key string) (string, error) {
	if _, ok := f[key]; !ok {
		return "", invalidf("%s: tsz.%s is missing; it must be a string",
			where, key)
	}
	return f.optionalString(where, key)
}

// optionalString returns the string under key, or "" when the key is
// absent.
func (f tszFields) optionalString(where, key string) (string, error) {
	raw, ok := f[key]
	if !ok {
		return "", nil
	}
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", f.invalid(where, key, "a string")
	}
	return s, nil
}

// optionalObject returns the JSON object under key, or nil when the key is
// absent.
func (f tszFields) optionalObject(where, key string) (json.RawMessage,
	error) {
	raw, ok := f[key]
	if !ok {
		return nil, nil
	}
	var object map[string]json.RawMessage
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &object) != nil {
		return nil, f.invalid(where, key, "an object")
	}
	return raw, nil
}

// positiveNumber returns the finite number above 0 under key.
func (f tszFields) positiveNumber(where, key string) (float64, error) {
	raw, ok := f[key]
	if !ok {
		return 0, invalidf("%s: tsz.%s is missing; it must be a finite "+
			"number above 0", where, key)
	}
	var v float64
	if len(raw) == 0 || raw[0] == '"' || json.Unmarshal(raw, &v) != nil ||
		!(v > 0) || math.IsInf(v, 0) {
		return 0, f.invalid(where, key, "a finite number above 0")
	}
	return v, nil
}

// timeValue returns the integer under key in (-2^53, 2^53), or def when
// the key is absent. An integral number written with a fraction, such as
// 500000.0, is an integer.
func (f tszFields) timeValue(where, key string, def int64) (int64, error) {
	raw, ok := f[key]
	if !ok {
		return def, nil
	}
	const want = "an integer from -(2^53 - 1) to 2^53 - 1"
	text := string(bytes.TrimSpace(raw))
	if text == "" || text[0] == '"' {
		return 0, f.invalid(where, key, want)
	}
	if v, err := strconv.ParseInt(text, 10, 64); err == nil {
		if v <= -timeLimitUs || v >= timeLimitUs {
			return 0, f.invalid(where, key, want)
		}
		return v, nil
	}
	v, err := strconv.ParseFloat(text, 64)
	if err != nil || v != math.Trunc(v) || math.Abs(v) >= timeLimitUs {
		return 0, f.invalid(where, key, want)
	}
	return int64(v), nil
}

// optionalStringList returns the non-empty list of strings under key, or
// nil when the key is absent.
func (f tszFields) optionalStringList(where, key string) ([]string, error) {
	raw, ok := f[key]
	if !ok {
		return nil, nil
	}
	var list []string
	if len(raw) == 0 || raw[0] != '[' || json.Unmarshal(raw, &list) != nil ||
		len(list) == 0 {
		return nil, f.invalid(where, key, "a non-empty list of strings")
	}
	return list, nil
}

// optionalNonnegativeTime returns the integer from 0 to 2^53 - 1 under
// key. It reports false when the key is absent.
func (f tszFields) optionalNonnegativeTime(where, key string) (int64, bool,
	error) {
	if _, ok := f[key]; !ok {
		return 0, false, nil
	}
	v, err := f.timeValue(where, key, 0)
	if err != nil || v < 0 {
		return 0, false, f.invalid(where, key,
			"an integer from 0 to 2^53 - 1")
	}
	return v, true, nil
}

// nonnegativeInteger returns the integer from 0 to 2^63 - 1 under key, or
// def when the key is absent. An integral number written with a fraction
// is an integer.
func (f tszFields) nonnegativeInteger(where, key string,
	def int64) (int64, error) {
	raw, ok := f[key]
	if !ok {
		return def, nil
	}
	const want = "an integer from 0 to 2^63 - 1"
	text := string(bytes.TrimSpace(raw))
	if text == "" || text[0] == '"' {
		return 0, f.invalid(where, key, want)
	}
	if v, err := strconv.ParseInt(text, 10, 64); err == nil {
		if v < 0 {
			return 0, f.invalid(where, key, want)
		}
		return v, nil
	}
	v, err := strconv.ParseFloat(text, 64)
	if err != nil || v != math.Trunc(v) || v < 0 || v >= 1<<63 {
		return 0, f.invalid(where, key, want)
	}
	return int64(v), nil
}

// positiveTime returns the integer from 1 to 2^53 - 1 under key.
func (f tszFields) positiveTime(where, key string) (int64, error) {
	if _, ok := f[key]; !ok {
		return 0, invalidf("%s: tsz.%s is missing; it must be an integer "+
			"from 1 to 2^53 - 1", where, key)
	}
	v, err := f.timeValue(where, key, 0)
	if err != nil || v < 1 {
		return 0, f.invalid(where, key, "an integer from 1 to 2^53 - 1")
	}
	return v, nil
}
