package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/LukeHandle/go2rtc-exporter/internal/collector"
	"github.com/LukeHandle/go2rtc-exporter/internal/go2rtc"
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func main() {
	go2rtcURL := flag.String("go2rtc.url", envOrDefault("GO2RTC_URL", "http://127.0.0.1:1984"), "Base URL of the go2rtc HTTP API (env: GO2RTC_URL)")
	listenAddr := flag.String("web.listen-address", envOrDefault("LISTEN_ADDRESS", ":9840"), "Address to listen on for HTTP requests (env: LISTEN_ADDRESS)")
	timeout := flag.Duration("go2rtc.timeout", envDurationOrDefault("GO2RTC_TIMEOUT", 5*time.Second), "HTTP request timeout for scraping go2rtc (env: GO2RTC_TIMEOUT)")
	streamTTL := flag.Duration("collector.stream-ttl", envDurationOrDefault("STREAM_TTL", collector.DefaultStreamTTL), "How long to retain counter series for disappeared streams; 0 disables eviction (env: STREAM_TTL)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	client := go2rtc.NewClient(*go2rtcURL, *timeout)
	col := collector.New(client, *timeout, logger).WithStreamTTL(*streamTTL)

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		col,
	)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html><html><head><title>go2rtc Exporter</title></head><body><h1>go2rtc Exporter</h1><p><a href="/metrics">Metrics</a> | <a href="/healthz">Health</a></p></body></html>`))
	})

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("starting go2rtc-exporter", "listen", *listenAddr, "go2rtc_url", *go2rtcURL, "timeout", timeout.String())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down go2rtc-exporter")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
}
