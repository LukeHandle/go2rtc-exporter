# go2rtc-exporter

Lightweight, scrape-on-demand Prometheus exporter for [go2rtc](https://github.com/AlexxIT/go2rtc), packaged with a Nix flake (`packages.default` and `nixosModules.default`) and a Grafana dashboard (`dashboards/go2rtc.json`).

## Features

- **Scrape-on-demand:** Queries `GET /api/streams` and `GET /api` only when Prometheus scrapes `/metrics` (no background polling loop, zero staleness, fast `go2rtc_up 0` failure detection).
- **Monotonic counters via ID-delta tracking:** Tracks `go2rtc` connection, receiver, and sender `id`s across scrapes to emit true monotonic `_total` counters for bytes, packets, and drops without high-cardinality labels (`remote_addr`, `user_agent`, `id` are excluded).
- **NixOS module:** Hardened systemd service (`DynamicUser = true`, `ProtectSystem = "strict"`, `ProtectHome = true`, `NoNewPrivileges = true`).

## Configuration

| Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--go2rtc.url` | `GO2RTC_URL` | `http://127.0.0.1:1984` | Base URL of the `go2rtc` HTTP API |
| `--web.listen-address` | `LISTEN_ADDRESS` | `:9840` | Address to listen on for `/metrics` and `/healthz` |
| `--go2rtc.timeout` | `GO2RTC_TIMEOUT` | `5s` | HTTP request timeout for scraping `go2rtc` |
| `--collector.stream-ttl` | `STREAM_TTL` | `24h` | How long to retain counter series for disappeared streams (`0` disables eviction) |

## Usage

### Run directly

```bash
go run ./cmd/go2rtc-exporter --go2rtc.url=http://127.0.0.1:1984
```

### Build with Nix

```bash
nix build
./result/bin/go2rtc-exporter --go2rtc.url=http://127.0.0.1:1984
```

### NixOS Module

```nix
{
  inputs.go2rtc-exporter.url = "github:LukeHandle/go2rtc-exporter";

  outputs = { nixpkgs, go2rtc-exporter, ... }: {
    nixosConfigurations.my-host = nixpkgs.lib.nixosSystem {
      modules = [
        go2rtc-exporter.nixosModules.default
        {
          services.go2rtc-exporter = {
            enable = true;
            go2rtcUrl = "http://127.0.0.1:1984";
            listenAddress = ":9840";
            openFirewall = false;
          };
        }
      ];
    };
  };
}
```

## Prometheus Configuration

Add a scrape job to your `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: go2rtc
    static_configs:
      - targets:
          - localhost:9840
```

## Grafana Dashboard

Import the dashboard from [Grafana.com (ID `26129`)](https://grafana.com/grafana/dashboards/26129-go2rtc/), import [`dashboards/go2rtc.json`](dashboards/go2rtc.json) directly, or provision it via `services.grafana.provision.dashboards`.
