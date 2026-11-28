package go2rtc

// Info represents the metadata returned by GET /api.
type Info struct {
	Version  string `json:"version"`
	Revision string `json:"revision"`
}

// Codec represents media codec metadata on a receiver or sender track.
type Codec struct {
	CodecName string `json:"codec_name"`
	CodecType string `json:"codec_type"`
}

// MediaTrack represents a receiver or sender track on a go2rtc connection.
type MediaTrack struct {
	ID      uint32 `json:"id"`
	Codec   Codec  `json:"codec"`
	Bytes   uint64 `json:"bytes"`
	Packets uint64 `json:"packets"`
	Drops   uint64 `json:"drops"`
}

// Connection represents a producer or consumer entry in GET /api/streams.
// Configured-only (idle) producers have ID == 0.
type Connection struct {
	ID         uint32       `json:"id"`
	FormatName string       `json:"format_name"`
	URL        string       `json:"url"`
	BytesRecv  uint64       `json:"bytes_recv"`
	BytesSend  uint64       `json:"bytes_send"`
	Receivers  []MediaTrack `json:"receivers"`
	Senders    []MediaTrack `json:"senders"`
}

// Stream represents a single stream entry in GET /api/streams.
type Stream struct {
	Producers []Connection `json:"producers"`
	Consumers []Connection `json:"consumers"`
}
