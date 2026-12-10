package tszarr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/pennsieve/timeseries-zarr-go/internal/zarr"
)

// Kind is the kind of a channel.
type Kind int

// The kinds of channel a bundle holds.
const (
	KindContinuous Kind = iota + 1
	KindEvent
)

// String returns the value of tsz.kind for the kind.
func (k Kind) String() string {
	switch k {
	case KindContinuous:
		return "continuous"
	case KindEvent:
		return "event"
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

// ChannelInfo holds the attributes that every channel carries.
type ChannelInfo struct {
	// Index is the name of the channel group.
	Index int

	// Kind is the kind of the channel.
	Kind Kind

	// Name is the display label of the channel.
	Name string

	// ID is the producer identifier of the channel, or "" when the
	// channel has none.
	ID string

	// Unit is the unit of the sample values. It is "" when the channel
	// declares no unit.
	Unit string

	// Provenance is the JSON object that describes what produced the
	// channel, or nil when the channel has none.
	Provenance json.RawMessage
}

// Info returns the attributes of the channel.
func (i ChannelInfo) Info() ChannelInfo { return i }

// Channel is a continuous or an event channel. A bundle returns a
// *ContinuousChannel or an *EventChannel. Channel has an unexported
// method, so a type outside the package implements it only by embedding
// one of those two types.
type Channel interface {
	Info() ChannelInfo
	isChannel()
}

func (*ContinuousChannel) isChannel() {}

func (*EventChannel) isChannel() {}

// catalog is the parsed channel list of a bundle.
type catalog struct {
	version  string
	count    int
	channels []Channel
}

// rootDocument is the part of the root zarr.json that Open reads.
type rootDocument struct {
	ZarrFormat   *int64          `json:"zarr_format"`
	NodeType     string          `json:"node_type"`
	Attributes   json.RawMessage `json:"attributes"`
	Consolidated *struct {
		Kind     string                     `json:"kind"`
		Metadata map[string]json.RawMessage `json:"metadata"`
	} `json:"consolidated_metadata"`
}

// nodeHeader is the part of a node entry of the consolidated metadata that
// the catalog reads.
type nodeHeader struct {
	ZarrFormat *int64          `json:"zarr_format"`
	NodeType   string          `json:"node_type"`
	Attributes json.RawMessage `json:"attributes"`
}

// channelNodes holds the nodes below one channel group, keyed by the path
// relative to the group, such as "raw" or "1/minmax".
type channelNodes struct {
	// path is the node path of the channel group.
	path string

	// groups holds the attributes of each group below the channel group.
	groups map[string]json.RawMessage

	// arrays holds the metadata document of each array below it.
	arrays map[string]json.RawMessage

	// parsed holds the arrays parsed so far.
	parsed *parsedArrays
}

// parsedArrays remembers the metadata parsed from each distinct array
// document. The channels of a bundle usually share most of their documents,
// and the parsed value is read-only. It is safe for concurrent use.
type parsedArrays struct {
	seed maphash.Seed
	mu   sync.Mutex

	// byHash holds the documents with the same hash together. The
	// documents are the ones that the channel nodes already hold, so the
	// memo keeps no copy.
	byHash map[uint64][]parsedArray
}

// parsedArray is the metadata that one document parsed to.
type parsedArray struct {
	doc  json.RawMessage
	meta *zarr.ArrayMetadata
}

func newParsedArrays() *parsedArrays {
	return &parsedArrays{seed: maphash.MakeSeed(),
		byHash: map[uint64][]parsedArray{}}
}

// find returns the metadata of a document that was parsed before.
func (p *parsedArrays) find(hash uint64, raw json.RawMessage) (
	*zarr.ArrayMetadata, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.byHash[hash] {
		if bytes.Equal(entry.doc, raw) {
			return entry.meta, true
		}
	}
	return nil, false
}

// parse returns the metadata of an array document. The document must stay
// unchanged. A document that fails to parse is parsed again on the next
// call.
func (p *parsedArrays) parse(raw json.RawMessage) (*zarr.ArrayMetadata,
	error) {
	hash := maphash.Bytes(p.seed, raw)
	if meta, ok := p.find(hash, raw); ok {
		return meta, nil
	}
	meta, err := zarr.ParseArrayMetadata(raw)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.byHash[hash] = append(p.byHash[hash], parsedArray{raw, meta})
	p.mu.Unlock()
	return meta, nil
}

// array parses the metadata of the array at the relative path. It returns
// nil and no error when the channel has no such array.
func (n *channelNodes) array(rel string) (*zarr.ArrayMetadata, error) {
	raw, ok := n.arrays[rel]
	if !ok {
		return nil, nil
	}
	meta, err := n.parsed.parse(raw)
	if err != nil {
		return nil, nodeError(n.nodePath(rel), err)
	}
	return meta, nil
}

// nodePath returns the node path of the node at a relative path.
func (n *channelNodes) nodePath(rel string) string {
	return n.path + "/" + rel
}

// parseRoot parses the root zarr.json. It returns the root attributes and
// the nodes of the consolidated metadata.
func parseRoot(data []byte) (json.RawMessage, map[string]json.RawMessage,
	error) {
	var root rootDocument
	if err := json.Unmarshal(data, &root); err != nil {
		return nil, nil, invalidf("zarr.json is not valid: %v", err)
	}
	if root.ZarrFormat == nil || *root.ZarrFormat != 3 {
		return nil, nil, fmt.Errorf("%w: zarr.json does not declare "+
			"zarr_format 3", ErrNotBundle)
	}
	if root.NodeType == "array" {
		return nil, nil, fmt.Errorf("%w: the root node is an array",
			ErrNotBundle)
	}
	if root.NodeType != "group" {
		return nil, nil, invalidf("zarr.json has node_type %q, expected "+
			"\"group\"", root.NodeType)
	}
	if root.Consolidated == nil {
		return nil, nil, fmt.Errorf("%w: zarr.json has no "+
			"consolidated_metadata", ErrNotBundle)
	}
	if root.Consolidated.Kind != "inline" ||
		root.Consolidated.Metadata == nil {
		return nil, nil, invalidf("consolidated_metadata must have kind " +
			"\"inline\" and a metadata object")
	}
	return root.Attributes, root.Consolidated.Metadata, nil
}

// parseVersion returns tsz.version of the root attributes. A major version
// other than 1 returns ErrUnsupportedVersion.
func parseVersion(attributes json.RawMessage) (string, error) {
	fields, err := parseTSZ(attributes, "root group")
	if err != nil {
		return "", err
	}
	version, err := fields.requiredString("root group", "version")
	if err != nil {
		return "", err
	}
	major, minor, ok := strings.Cut(version, ".")
	if !ok || !isDigits(major) || !isDigits(minor) {
		return "", fields.invalid("root group", "version",
			"a string of the form major.minor")
	}
	if strings.TrimLeft(major, "0") != "1" {
		return "", fmt.Errorf("%w: bundle version %q has major version "+
			"%s, and this package reads major version 1",
			ErrUnsupportedVersion, version, major)
	}
	return version, nil
}

// isDigits reports whether s is a non-empty string of ASCII digits.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// canonicalNumber returns the number that an integer name spells. An
// integer name has only ASCII digits and no leading zero.
func canonicalNumber(name string) (int, bool) {
	if !isDigits(name) || (len(name) > 1 && name[0] == '0') {
		return 0, false
	}
	n, err := strconv.Atoi(name)
	return n, err == nil
}

// parseCatalog reads the version and the channels from the root zarr.json.
func parseCatalog(data []byte, env *env) (*catalog, error) {
	attributes, metadata, err := parseRoot(data)
	if err != nil {
		return nil, err
	}
	version, err := parseVersion(attributes)
	if err != nil {
		return nil, err
	}
	headers, groups, err := splitNodes(metadata)
	if err != nil {
		return nil, err
	}
	numbers := make([]int, 0, len(groups))
	for number := range groups {
		numbers = append(numbers, number)
	}
	sort.Ints(numbers)
	for want, got := range numbers {
		if want != got {
			return nil, invalidf("channel groups must be named 0 through "+
				"%d with no gap, got %s", len(numbers)-1, listNumbers(numbers))
		}
	}
	for path, raw := range metadata {
		top, below, ok := strings.Cut(path, "/")
		number, isChannel := canonicalNumber(top)
		if !ok || !isChannel {
			continue
		}
		nodes := groups[number]
		if nodes == nil {
			continue
		}
		switch headers[path].NodeType {
		case "group":
			nodes.groups[below] = headers[path].Attributes
		case "array":
			nodes.arrays[below] = raw
		}
	}
	cat := &catalog{version: version, count: len(numbers)}
	for _, number := range numbers {
		channel, err := parseChannel(number, headers[strconv.Itoa(number)],
			groups[number], env, len(numbers))
		if err != nil {
			return nil, err
		}
		if channel != nil {
			cat.channels = append(cat.channels, channel)
		}
	}
	return cat, nil
}

func listNumbers(numbers []int) string {
	parts := make([]string, len(numbers))
	for i, n := range numbers {
		parts[i] = strconv.Itoa(n)
	}
	return strings.Join(parts, ", ")
}

// splitNodes parses the header of every node and returns them by path. It
// also returns the nodes of every channel group, by channel number. A
// channel group is a group at the top level with an integer name.
func splitNodes(metadata map[string]json.RawMessage) (
	map[string]nodeHeader, map[int]*channelNodes, error) {
	headers := make(map[string]nodeHeader, len(metadata))
	groups := map[int]*channelNodes{}
	parsed := newParsedArrays()
	for path, raw := range metadata {
		var header nodeHeader
		if err := json.Unmarshal(raw, &header); err != nil {
			return nil, nil, invalidf("%s: zarr.json is not valid: %v",
				path, err)
		}
		if header.ZarrFormat == nil || *header.ZarrFormat != 3 {
			return nil, nil, invalidf("%s: zarr_format is not 3", path)
		}
		if header.NodeType != "group" && header.NodeType != "array" {
			return nil, nil, invalidf("%s: node_type is %q, expected "+
				"\"group\" or \"array\"", path, header.NodeType)
		}
		headers[path] = header
		number, ok := canonicalNumber(path)
		if ok && header.NodeType == "group" {
			groups[number] = &channelNodes{
				path:   path,
				groups: map[string]json.RawMessage{},
				arrays: map[string]json.RawMessage{},
				parsed: parsed,
			}
		}
	}
	return headers, groups, nil
}

// parseChannel returns the channel that a channel group describes, or nil
// when the kind of the channel is not one this package knows.
func parseChannel(index int, header nodeHeader, nodes *channelNodes,
	env *env, count int) (Channel, error) {
	where := "channel " + strconv.Itoa(index)
	fields, err := parseTSZ(header.Attributes, where)
	if err != nil {
		return nil, err
	}
	kind, err := fields.requiredString(where, "kind")
	if err != nil {
		return nil, err
	}
	switch kind {
	case "continuous":
		return parseContinuous(index, fields, nodes, env)
	case "event":
		return parseEvent(index, fields, nodes, env, count)
	}
	return nil, nil
}

// parseInfo reads the attributes that every channel carries.
func parseInfo(index int, kind Kind, fields tszFields) (ChannelInfo,
	error) {
	where := "channel " + strconv.Itoa(index)
	info := ChannelInfo{Index: index, Kind: kind}
	var err error
	if info.Name, err = fields.requiredString(where, "name"); err != nil {
		return info, err
	}
	if info.ID, err = fields.optionalString(where, "id"); err != nil {
		return info, err
	}
	info.Provenance, err = fields.optionalObject(where, "provenance")
	return info, err
}
