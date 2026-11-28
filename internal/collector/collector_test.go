package collector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/LukeHandle/go2rtc-exporter/internal/go2rtc"
)

type mockScraper struct {
	info      go2rtc.Info
	infoErr   error
	streams   map[string]go2rtc.Stream
	streamErr error
}

func (m *mockScraper) GetInfo(_ context.Context) (go2rtc.Info, error) {
	if m.infoErr != nil {
		return go2rtc.Info{}, m.infoErr
	}
	return m.info, nil
}

func (m *mockScraper) GetStreams(_ context.Context) (map[string]go2rtc.Stream, error) {
	if m.streamErr != nil {
		return nil, m.streamErr
	}
	return m.streams, nil
}

func mustParseStreams(t *testing.T, raw string) map[string]go2rtc.Stream {
	t.Helper()
	var s map[string]go2rtc.Stream
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		t.Fatalf("unmarshal fixture: %v", err)
	}
	return s
}

func gatherMetrics(t *testing.T, reg *prometheus.Registry) []*dto.MetricFamily {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return mfs
}

func metricValue(mfs []*dto.MetricFamily, name string, labels map[string]string) (float64, bool) {
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if matchLabels(m.GetLabel(), labels) {
				if m.GetGauge() != nil {
					return m.GetGauge().GetValue(), true
				}
				if m.GetCounter() != nil {
					return m.GetCounter().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func matchLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(want) == 0 && len(pairs) == 0 {
		return true
	}
	if len(pairs) != len(want) {
		return false
	}
	for _, p := range pairs {
		if v, ok := want[p.GetName()]; !ok || v != p.GetValue() {
			return false
		}
	}
	return true
}

func TestCollector_LintAndLifecycle(t *testing.T) {
	fixture1 := `{
		"front": {
			"producers": [
				{
					"id": 100,
					"format_name": "rtsp",
					"bytes_recv": 1000,
					"bytes_send": 50,
					"receivers": [
						{"id": 101, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 900, "packets": 10},
						{"id": 102, "codec": {"codec_name": "aac", "codec_type": "audio"}, "bytes": 100, "packets": 5}
					],
					"senders": [
						{"id": 103, "codec": {"codec_name": "ANY", "codec_type": ""}, "bytes": 0, "packets": 0}
					]
				},
				{
					"id": 110,
					"format_name": "isapi",
					"bytes_recv": 200,
					"bytes_send": 120
				},
				{"url": "ffmpeg:front#audio=opus"}
			],
			"consumers": [
				{
					"id": 200,
					"format_name": "webrtc",
					"bytes_send": 800,
					"bytes_recv": 40,
					"senders": [
						{"id": 201, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 750, "packets": 9, "drops": 2}
					]
				}
			]
		},
		"idle_cam": {
			"producers": [
				{"url": "rtsp://10.0.0.5/stream1"}
			],
			"consumers": []
		}
	}`

	mock := &mockScraper{
		info:    go2rtc.Info{Version: "1.9.15", Revision: "abc123"},
		streams: mustParseStreams(t, fixture1),
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	col := New(mock, 2*time.Second, logger)
	reg := prometheus.NewRegistry()
	reg.MustRegister(col)

	// 1. Lint check on initial scrape.
	problems, err := testutil.CollectAndLint(col)
	if err != nil {
		t.Fatalf("CollectAndLint error: %v", err)
	}
	if len(problems) > 0 {
		t.Fatalf("CollectAndLint problems: %+v", problems)
	}

	// Verify gauges & initial counters.
	mfs := gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_up", nil); !ok || v != 1 {
		t.Fatalf("expected go2rtc_up=1, got %v (ok=%v)", v, ok)
	}
	if v, ok := metricValue(mfs, "go2rtc_stream_producers", map[string]string{"stream": "front", "state": "configured"}); !ok || v != 3 {
		t.Fatalf("expected front configured=3, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_stream_producers", map[string]string{"stream": "front", "state": "active"}); !ok || v != 2 {
		t.Fatalf("expected front active=2, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_stream_producers", map[string]string{"stream": "idle_cam", "state": "active"}); !ok || v != 0 {
		t.Fatalf("expected idle_cam active=0, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_stream_consumers", map[string]string{"stream": "front", "format": "webrtc"}); !ok || v != 1 {
		t.Fatalf("expected front webrtc consumers=1, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_producer_reconnects_total", map[string]string{"stream": "front", "format": "rtsp"}); ok && v != 0 {
		t.Fatalf("expected 0 reconnects initially, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "front", "format": "rtsp"}); !ok || v != 1000 {
		t.Fatalf("expected producer_received_bytes_total=1000, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_stream_track_dropped_packets_total", map[string]string{"stream": "front", "media_type": "video", "codec": "h264"}); !ok || v != 2 {
		t.Fatalf("expected dropped_packets_total=2, got %v", v)
	}

	// 2. Scrape 2: Producer reconnects (id 100 -> 300 with new bytes=300), consumer 200 disconnects, new rtsp consumer 400 connects.
	fixture2 := `{
		"front": {
			"producers": [
				{
					"id": 300,
					"format_name": "rtsp",
					"bytes_recv": 300,
					"bytes_send": 10,
					"receivers": [
						{"id": 301, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 250, "packets": 3}
					]
				},
				{"url": "ffmpeg:front#audio=opus"}
			],
			"consumers": [
				{
					"id": 400,
					"format_name": "rtsp",
					"bytes_send": 200,
					"senders": [
						{"id": 401, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 200, "packets": 2, "drops": 1}
					]
				}
			]
		}
	}`
	mock.streams = mustParseStreams(t, fixture2)
	mfs = gatherMetrics(t, reg)

	// Reconnect counter should increment by 1.
	if v, ok := metricValue(mfs, "go2rtc_producer_reconnects_total", map[string]string{"stream": "front", "format": "rtsp"}); !ok || v != 1 {
		t.Fatalf("expected producer_reconnects_total=1, got %v", v)
	}
	// Monotonic counter should be 1000 + 300 = 1300 (no decrease!).
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "front", "format": "rtsp"}); !ok || v != 1300 {
		t.Fatalf("expected producer_received_bytes_total=1300, got %v", v)
	}
	// Track dropped packets should be 2 + 1 = 3.
	if v, ok := metricValue(mfs, "go2rtc_stream_track_dropped_packets_total", map[string]string{"stream": "front", "media_type": "video", "codec": "h264"}); !ok || v != 3 {
		t.Fatalf("expected dropped_packets_total=3, got %v", v)
	}
	// Stale gauge labels (idle_cam, front webrtc consumer) must be gone.
	if _, ok := metricValue(mfs, "go2rtc_stream_consumers", map[string]string{"stream": "front", "format": "webrtc"}); ok {
		t.Fatalf("expected stale webrtc consumer gauge to be removed")
	}
	if _, ok := metricValue(mfs, "go2rtc_stream_producers", map[string]string{"stream": "idle_cam", "state": "active"}); ok {
		t.Fatalf("expected stale idle_cam gauge to be removed")
	}

	// 3. Scrape 3: go2rtc unreachable -> go2rtc_up=0, scrape_errors_total=1, counters preserved.
	mock.streamErr = errors.New("connection refused")
	mfs = gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_up", nil); !ok || v != 0 {
		t.Fatalf("expected go2rtc_up=0, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_exporter_scrape_errors_total", nil); !ok || v != 1 {
		t.Fatalf("expected scrape_errors_total=1, got %v", v)
	}
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "front", "format": "rtsp"}); !ok || v != 1300 {
		t.Fatalf("expected preserved producer_received_bytes_total=1300, got %v", v)
	}
}

func TestCollector_StreamTTLEviction(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := baseTime

	twoStreams := `{
		"front": {
			"producers": [
				{
					"id": 10,
					"format_name": "rtsp",
					"bytes_recv": 500,
					"receivers": [
						{"id": 11, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 400, "packets": 4}
					]
				}
			],
			"consumers": []
		},
		"ephemeral": {
			"producers": [
				{
					"id": 20,
					"format_name": "rtsp",
					"bytes_recv": 250,
					"receivers": [
						{"id": 21, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 200, "packets": 2}
					]
				}
			],
			"consumers": [
				{
					"id": 30,
					"format_name": "webrtc",
					"bytes_send": 150,
					"senders": [
						{"id": 31, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 150, "packets": 2, "drops": 1}
					]
				}
			]
		}
	}`
	onlyFront := `{
		"front": {
			"producers": [
				{
					"id": 10,
					"format_name": "rtsp",
					"bytes_recv": 700,
					"receivers": [
						{"id": 11, "codec": {"codec_name": "h264", "codec_type": "video"}, "bytes": 600, "packets": 6}
					]
				}
			],
			"consumers": []
		}
	}`

	mock := &mockScraper{streams: mustParseStreams(t, twoStreams)}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	col := New(mock, 2*time.Second, logger).WithStreamTTL(1 * time.Hour)
	col.now = func() time.Time { return now }

	reg := prometheus.NewRegistry()
	reg.MustRegister(col)

	// Scrape 1: both streams present.
	mfs := gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "ephemeral", "format": "rtsp"}); !ok || v != 250 {
		t.Fatalf("expected ephemeral producer_received_bytes_total=250, got %v (ok=%v)", v, ok)
	}

	// Scrape 2: ephemeral disappears, 30m elapsed (< 1h TTL) -> counters retained.
	now = baseTime.Add(30 * time.Minute)
	mock.streams = mustParseStreams(t, onlyFront)
	mfs = gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "ephemeral", "format": "rtsp"}); !ok || v != 250 {
		t.Fatalf("expected ephemeral counter retained before TTL, got %v (ok=%v)", v, ok)
	}

	// Scrape 3: failed scrape past TTL -> must not evict while go2rtc is unreachable.
	now = baseTime.Add(2 * time.Hour)
	mock.streamErr = errors.New("timeout")
	mfs = gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "ephemeral", "format": "rtsp"}); !ok || v != 250 {
		t.Fatalf("expected ephemeral counter retained on failed scrape, got %v (ok=%v)", v, ok)
	}

	// Scrape 4: successful scrape past TTL -> ephemeral counters & state evicted, front preserved.
	mock.streamErr = nil
	mfs = gatherMetrics(t, reg)
	if _, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "ephemeral", "format": "rtsp"}); ok {
		t.Fatalf("expected ephemeral producer_received_bytes_total to be evicted")
	}
	if _, ok := metricValue(mfs, "go2rtc_consumer_sent_bytes_total", map[string]string{"stream": "ephemeral", "format": "webrtc"}); ok {
		t.Fatalf("expected ephemeral consumer_sent_bytes_total to be evicted")
	}
	if _, ok := metricValue(mfs, "go2rtc_stream_track_dropped_packets_total", map[string]string{"stream": "ephemeral", "media_type": "video", "codec": "h264"}); ok {
		t.Fatalf("expected ephemeral track_dropped_packets_total to be evicted")
	}
	if _, exists := col.lastProducerIDs[streamFormatKey{stream: "ephemeral", format: "rtsp"}]; exists {
		t.Fatalf("expected ephemeral lastProducerIDs entry to be evicted")
	}
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "front", "format": "rtsp"}); !ok || v != 700 {
		t.Fatalf("expected front producer_received_bytes_total=700, got %v (ok=%v)", v, ok)
	}

	// Scrape 5: WithStreamTTL(0) disables eviction.
	col.WithStreamTTL(0)
	mock.streams = mustParseStreams(t, twoStreams)
	_ = gatherMetrics(t, reg)
	now = baseTime.Add(48 * time.Hour)
	mock.streams = mustParseStreams(t, onlyFront)
	mfs = gatherMetrics(t, reg)
	if v, ok := metricValue(mfs, "go2rtc_producer_received_bytes_total", map[string]string{"stream": "ephemeral", "format": "rtsp"}); !ok || v != 250 {
		t.Fatalf("expected ephemeral counter retained when TTL=0, got %v (ok=%v)", v, ok)
	}
}
