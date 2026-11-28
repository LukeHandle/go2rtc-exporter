package collector

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LukeHandle/go2rtc-exporter/internal/go2rtc"
)

// Scraper fetches go2rtc API data.
type Scraper interface {
	GetInfo(ctx context.Context) (go2rtc.Info, error)
	GetStreams(ctx context.Context) (map[string]go2rtc.Stream, error)
}

type entityKind uint8

const (
	kindProducer entityKind = iota
	kindConsumer
	kindReceiver
	kindSender
)

type entityKey struct {
	kind entityKind
	id   uint32
}

type entityCounters struct {
	bytesRecv uint64
	bytesSend uint64
	bytes     uint64
	packets   uint64
	drops     uint64
}

type streamFormatKey struct {
	stream string
	format string
}

// DefaultStreamTTL is how long an absent stream's counter series are retained
// before being evicted.
const DefaultStreamTTL = 24 * time.Hour

// Collector implements prometheus.Collector for go2rtc using scrape-on-demand
// and ID-delta tracking for monotonic counters.
type Collector struct {
	scraper   Scraper
	timeout   time.Duration
	streamTTL time.Duration
	logger    *slog.Logger
	now       func() time.Time

	mu              sync.Mutex
	lastSeen        map[entityKey]entityCounters
	lastProducerIDs map[streamFormatKey]map[uint32]struct{}
	lastStreamSeen  map[string]time.Time

	// Gauge descriptors (emitted as ConstMetrics to avoid stale label sets).
	upDesc               *prometheus.Desc
	infoDesc             *prometheus.Desc
	scrapeDurationDesc   *prometheus.Desc
	streamProducersDesc  *prometheus.Desc
	producersByFmtDesc   *prometheus.Desc
	streamConsumersDesc  *prometheus.Desc

	// Monotonic counters.
	scrapeErrorsTotal     prometheus.Counter
	producerReconnects    *prometheus.CounterVec
	producerRecvBytes     *prometheus.CounterVec
	producerSentBytes     *prometheus.CounterVec
	consumerSentBytes     *prometheus.CounterVec
	consumerRecvBytes     *prometheus.CounterVec
	trackRecvBytes        *prometheus.CounterVec
	trackRecvPackets      *prometheus.CounterVec
	trackSentBytes        *prometheus.CounterVec
	trackSentPackets      *prometheus.CounterVec
	trackDroppedPackets   *prometheus.CounterVec
}

// New creates a new go2rtc Prometheus Collector.
func New(scraper Scraper, timeout time.Duration, logger *slog.Logger) *Collector {
	if logger == nil {
		logger = slog.Default()
	}
	return &Collector{
		scraper:         scraper,
		timeout:         timeout,
		streamTTL:       DefaultStreamTTL,
		logger:          logger,
		now:             time.Now,
		lastSeen:        make(map[entityKey]entityCounters),
		lastProducerIDs: make(map[streamFormatKey]map[uint32]struct{}),
		lastStreamSeen:  make(map[string]time.Time),

		upDesc: prometheus.NewDesc(
			"go2rtc_up",
			"Whether the last scrape of go2rtc /api/streams succeeded (1 = up, 0 = down).",
			nil, nil,
		),
		infoDesc: prometheus.NewDesc(
			"go2rtc_info",
			"Metadata about the running go2rtc instance.",
			[]string{"version", "revision"}, nil,
		),
		scrapeDurationDesc: prometheus.NewDesc(
			"go2rtc_exporter_scrape_duration_seconds",
			"Duration of the last scrape against go2rtc in seconds.",
			nil, nil,
		),
		streamProducersDesc: prometheus.NewDesc(
			"go2rtc_stream_producers",
			"Number of producers per stream by state (active or configured).",
			[]string{"stream", "state"}, nil,
		),
		producersByFmtDesc: prometheus.NewDesc(
			"go2rtc_stream_producers_by_format",
			"Number of active producers per stream by format.",
			[]string{"stream", "format"}, nil,
		),
		streamConsumersDesc: prometheus.NewDesc(
			"go2rtc_stream_consumers",
			"Number of active consumers per stream by format.",
			[]string{"stream", "format"}, nil,
		),

		scrapeErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "go2rtc_exporter_scrape_errors_total",
			Help: "Total number of failed scrapes against go2rtc.",
		}),
		producerReconnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_producer_reconnects_total",
			Help: "Total number of active producer ID changes (reconnects) per stream and format.",
		}, []string{"stream", "format"}),
		producerRecvBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_producer_received_bytes_total",
			Help: "Total bytes received from producers.",
		}, []string{"stream", "format"}),
		producerSentBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_producer_sent_bytes_total",
			Help: "Total bytes sent to producers (e.g., two-way audio backchannel).",
		}, []string{"stream", "format"}),
		consumerSentBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_consumer_sent_bytes_total",
			Help: "Total bytes sent to consumers.",
		}, []string{"stream", "format"}),
		consumerRecvBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_consumer_received_bytes_total",
			Help: "Total bytes received from consumers (e.g., WebRTC backchannel audio).",
		}, []string{"stream", "format"}),
		trackRecvBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_stream_track_received_bytes_total",
			Help: "Total bytes received per stream receiver track.",
		}, []string{"stream", "media_type", "codec"}),
		trackRecvPackets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_stream_track_received_packets_total",
			Help: "Total packets received per stream receiver track.",
		}, []string{"stream", "media_type", "codec"}),
		trackSentBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_stream_track_sent_bytes_total",
			Help: "Total bytes sent per stream sender track.",
		}, []string{"stream", "media_type", "codec"}),
		trackSentPackets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_stream_track_sent_packets_total",
			Help: "Total packets sent per stream sender track.",
		}, []string{"stream", "media_type", "codec"}),
		trackDroppedPackets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "go2rtc_stream_track_dropped_packets_total",
			Help: "Total packets dropped per stream sender track due to backpressure.",
		}, []string{"stream", "media_type", "codec"}),
	}
}

// WithStreamTTL configures how long counter series for disappeared streams are
// retained before eviction. A non-positive duration disables eviction.
func (c *Collector) WithStreamTTL(ttl time.Duration) *Collector {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.streamTTL = ttl
	return c
}

// Describe sends all metric descriptors to ch.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.upDesc
	ch <- c.infoDesc
	ch <- c.scrapeDurationDesc
	ch <- c.streamProducersDesc
	ch <- c.producersByFmtDesc
	ch <- c.streamConsumersDesc

	c.scrapeErrorsTotal.Describe(ch)
	for _, vec := range c.counterVecs() {
		vec.Describe(ch)
	}
}

// Collect scrapes go2rtc on-demand and emits all Prometheus metrics.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()

	start := c.now()
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	streams, err := c.scraper.GetStreams(ctx)
	if err != nil {
		c.logger.Warn("failed to scrape go2rtc streams", "error", err)
		c.scrapeErrorsTotal.Inc()
		ch <- prometheus.MustNewConstMetric(c.upDesc, prometheus.GaugeValue, 0)
		ch <- prometheus.MustNewConstMetric(c.scrapeDurationDesc, prometheus.GaugeValue, c.now().Sub(start).Seconds())
		c.collectCounters(ch)
		return
	}

	if info, infoErr := c.scraper.GetInfo(ctx); infoErr != nil {
		c.logger.Warn("failed to scrape go2rtc info", "error", infoErr)
	} else {
		ch <- prometheus.MustNewConstMetric(c.infoDesc, prometheus.GaugeValue, 1, info.Version, info.Revision)
	}

	nextSeen := make(map[entityKey]entityCounters, len(c.lastSeen))
	currProducerIDs := make(map[streamFormatKey]map[uint32]struct{})

	for streamName, stream := range streams {
		c.lastStreamSeen[streamName] = start
		configuredCount := len(stream.Producers)
		activeCount := 0
		producerByFmt := make(map[string]int)

		for _, p := range stream.Producers {
			if p.ID == 0 {
				continue
			}
			activeCount++
			format := normalizeLabel(p.FormatName, "unknown")
			producerByFmt[format]++

			sfKey := streamFormatKey{stream: streamName, format: format}
			if currProducerIDs[sfKey] == nil {
				currProducerIDs[sfKey] = make(map[uint32]struct{})
			}
			currProducerIDs[sfKey][p.ID] = struct{}{}

			eKey := entityKey{kind: kindProducer, id: p.ID}
			curr := entityCounters{bytesRecv: p.BytesRecv, bytesSend: p.BytesSend}
			nextSeen[eKey] = curr
			prev, ok := c.lastSeen[eKey]

			c.producerRecvBytes.WithLabelValues(streamName, format).Add(float64(calcDelta(ok, prev.bytesRecv, curr.bytesRecv)))
			c.producerSentBytes.WithLabelValues(streamName, format).Add(float64(calcDelta(ok, prev.bytesSend, curr.bytesSend)))

			for _, r := range p.Receivers {
				if r.ID == 0 {
					continue
				}
				mediaType := normalizeLabel(r.Codec.CodecType, "unknown")
				codec := normalizeLabel(r.Codec.CodecName, "unknown")

				rKey := entityKey{kind: kindReceiver, id: r.ID}
				rCurr := entityCounters{bytes: r.Bytes, packets: r.Packets}
				nextSeen[rKey] = rCurr
				rPrev, rOK := c.lastSeen[rKey]

				c.trackRecvBytes.WithLabelValues(streamName, mediaType, codec).Add(float64(calcDelta(rOK, rPrev.bytes, rCurr.bytes)))
				c.trackRecvPackets.WithLabelValues(streamName, mediaType, codec).Add(float64(calcDelta(rOK, rPrev.packets, rCurr.packets)))
			}

			for _, s := range p.Senders {
				c.recordSender(streamName, s, nextSeen)
			}
		}

		ch <- prometheus.MustNewConstMetric(c.streamProducersDesc, prometheus.GaugeValue, float64(configuredCount), streamName, "configured")
		ch <- prometheus.MustNewConstMetric(c.streamProducersDesc, prometheus.GaugeValue, float64(activeCount), streamName, "active")
		for format, count := range producerByFmt {
			ch <- prometheus.MustNewConstMetric(c.producersByFmtDesc, prometheus.GaugeValue, float64(count), streamName, format)
		}

		consumerByFmt := make(map[string]int)
		for _, con := range stream.Consumers {
			if con.ID == 0 {
				continue
			}
			format := normalizeLabel(con.FormatName, "unknown")
			consumerByFmt[format]++

			eKey := entityKey{kind: kindConsumer, id: con.ID}
			curr := entityCounters{bytesRecv: con.BytesRecv, bytesSend: con.BytesSend}
			nextSeen[eKey] = curr
			prev, ok := c.lastSeen[eKey]

			c.consumerSentBytes.WithLabelValues(streamName, format).Add(float64(calcDelta(ok, prev.bytesSend, curr.bytesSend)))
			c.consumerRecvBytes.WithLabelValues(streamName, format).Add(float64(calcDelta(ok, prev.bytesRecv, curr.bytesRecv)))

			for _, s := range con.Senders {
				c.recordSender(streamName, s, nextSeen)
			}
		}

		for format, count := range consumerByFmt {
			ch <- prometheus.MustNewConstMetric(c.streamConsumersDesc, prometheus.GaugeValue, float64(count), streamName, format)
		}
	}

	// Detect producer reconnects: any new active producer ID for a previously seen (stream, format).
	for sfKey, currIDs := range currProducerIDs {
		if prevIDs, seenBefore := c.lastProducerIDs[sfKey]; seenBefore {
			var reconnects uint64
			for id := range currIDs {
				if _, existed := prevIDs[id]; !existed {
					reconnects++
				}
			}
			if reconnects > 0 {
				c.producerReconnects.WithLabelValues(sfKey.stream, sfKey.format).Add(float64(reconnects))
			}
		}
		c.lastProducerIDs[sfKey] = currIDs
	}

	c.lastSeen = nextSeen
	c.evictStaleStreams(start)

	ch <- prometheus.MustNewConstMetric(c.upDesc, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(c.scrapeDurationDesc, prometheus.GaugeValue, c.now().Sub(start).Seconds())
	c.collectCounters(ch)
}

func (c *Collector) recordSender(streamName string, s go2rtc.MediaTrack, nextSeen map[entityKey]entityCounters) {
	if s.ID == 0 {
		return
	}
	// Skip unnegotiated placeholder ANY senders with zero traffic.
	if strings.EqualFold(s.Codec.CodecName, "ANY") && s.Bytes == 0 && s.Packets == 0 && s.Drops == 0 {
		return
	}

	mediaType := normalizeLabel(s.Codec.CodecType, "unknown")
	codec := normalizeLabel(s.Codec.CodecName, "unknown")

	sKey := entityKey{kind: kindSender, id: s.ID}
	curr := entityCounters{bytes: s.Bytes, packets: s.Packets, drops: s.Drops}
	nextSeen[sKey] = curr
	prev, ok := c.lastSeen[sKey]

	c.trackSentBytes.WithLabelValues(streamName, mediaType, codec).Add(float64(calcDelta(ok, prev.bytes, curr.bytes)))
	c.trackSentPackets.WithLabelValues(streamName, mediaType, codec).Add(float64(calcDelta(ok, prev.packets, curr.packets)))
	c.trackDroppedPackets.WithLabelValues(streamName, mediaType, codec).Add(float64(calcDelta(ok, prev.drops, curr.drops)))
}

func (c *Collector) counterVecs() []*prometheus.CounterVec {
	return []*prometheus.CounterVec{
		c.producerReconnects,
		c.producerRecvBytes,
		c.producerSentBytes,
		c.consumerSentBytes,
		c.consumerRecvBytes,
		c.trackRecvBytes,
		c.trackRecvPackets,
		c.trackSentBytes,
		c.trackSentPackets,
		c.trackDroppedPackets,
	}
}

func (c *Collector) evictStaleStreams(now time.Time) {
	if c.streamTTL <= 0 {
		return
	}
	vecs := c.counterVecs()
	for streamName, seenAt := range c.lastStreamSeen {
		if now.Sub(seenAt) <= c.streamTTL {
			continue
		}
		labels := prometheus.Labels{"stream": streamName}
		for _, vec := range vecs {
			vec.DeletePartialMatch(labels)
		}
		for sfKey := range c.lastProducerIDs {
			if sfKey.stream == streamName {
				delete(c.lastProducerIDs, sfKey)
			}
		}
		delete(c.lastStreamSeen, streamName)
	}
}

func (c *Collector) collectCounters(ch chan<- prometheus.Metric) {
	c.scrapeErrorsTotal.Collect(ch)
	for _, vec := range c.counterVecs() {
		vec.Collect(ch)
	}
}

func calcDelta(seen bool, prev, curr uint64) uint64 {
	if !seen || curr < prev {
		return curr
	}
	return curr - prev
}

func normalizeLabel(val, fallback string) string {
	v := strings.ToLower(strings.TrimSpace(val))
	if v == "" {
		return fallback
	}
	return v
}
