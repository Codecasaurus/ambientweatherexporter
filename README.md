# ambientweatherexporter

Bridges HTTP weather reports from Ambient Weather stations (such as the WS-2000) directly into VictoriaMetrics via `/api/v1/import/prometheus`, backed by a bounded in-memory FIFO retry queue.

Supports outdoor array parameters, indoor console sensors, PM2.5 / AQI sensors, multi-channel addon temperature/humidity sensors (`temp1f`–`temp10f`, `humidity1`–`humidity10`), soil moisture sensors (`soilhum1`–`soilhum10`), and derived metrics (`feels_like` and `dewpoint`).

## How It Works

1. The weather station sends an observation request to `/data/report/...` (supports both path-embedded queries and standard `?` query strings).
2. The bridge parses the payload, computes derived metrics (`feels_like`, `dewpoint`), formats Prometheus text exposition lines with the station's exact `dateutc` millisecond timestamp (falling back to current UTC time if omitted), enqueues the payload, and immediately replies `204 No Content`.
3. A background worker batches queued reports (up to 50 per `POST`) and pushes them to `VM_URL`.
   - **Transient failures** (network errors, timeouts, HTTP `5xx`, `429`, `408`, `401`, `403`, `404`) retry with jittered exponential backoff (`1s` up to `30s`).
   - **Bounded queue:** Up to `QUEUE_SIZE` reports (default `1000`) are retained in memory; if full, the oldest queued report is evicted to make room for newer readings.
   - **Permanent client rejections** (`400` / `422`) drop the rejected batch and log an error so malformed payloads do not block newer data.
   - **Graceful shutdown:** On `SIGINT`/`SIGTERM`, the HTTP server stops accepting reports and flushes queued reports before exiting.

## Container Deployment

Pre-built multi-architecture images (`linux/amd64` and `linux/arm64`) based on `cgr.dev/chainguard/static:latest` (non-root UID `65532`, includes `/etc/ssl/certs/ca-certificates.crt` for HTTPS) are published to GHCR on pushes to `main` and version tags (`v*`):

```
ghcr.io/codecasaurus/ambientweatherexporter:main
```

### Podman (`podman run`)

```bash
podman run -d \
  --name ambientweatherexporter \
  --restart unless-stopped \
  --read-only \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  -p 8080:8080 \
  -e STATION_NAME="HomeWeather" \
  -e VM_URL="http://victoriametrics:8428" \
  -e QUEUE_SIZE="1000" \
  -e LOG_LEVEL="info" \
  ghcr.io/codecasaurus/ambientweatherexporter:main
```

### Podman Quadlet (systemd)

Copy [examples/ambientweatherexporter.container](examples/ambientweatherexporter.container) to `~/.config/containers/systemd/` (rootless) or `/etc/containers/systemd/` (rootful), customize `VM_URL`, `STATION_NAME`, and `PublishPort`, and start the service:

```bash
systemctl --user daemon-reload
systemctl --user enable --now ambientweatherexporter.service
```

### Compose (`podman compose` / `docker compose`)

Edit environment variables in [examples/compose.yaml](examples/compose.yaml) and start with:

```bash
podman compose -f examples/compose.yaml up -d
```

### Custom Internal CA Certificates (TLS)

The `cgr.dev/chainguard/static:latest` image sets `SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt`. If your VictoriaMetrics endpoint uses a private/internal CA over HTTPS, mount your CA bundle read-only and point `SSL_CERT_FILE` to it:

```bash
podman run -d \
  -v /path/to/ca-bundle.crt:/etc/ssl/certs/custom-ca.crt:ro \
  -e SSL_CERT_FILE=/etc/ssl/certs/custom-ca.crt \
  -e VM_URL="https://victoriametrics.internal:8428" \
  ghcr.io/codecasaurus/ambientweatherexporter:main
```

### Building the Image Locally

```bash
podman build --format docker -t ambientweatherexporter:local .
```

## Configuration

### Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `VM_URL` | Yes | — | Target VictoriaMetrics (or `vmagent`) URL. When no path or `/` is supplied (e.g. `http://victoriametrics:8428`), `/api/v1/import/prometheus` is appended automatically. Custom paths (such as VictoriaMetrics Cluster `/insert/<tenant>/prometheus/api/v1/import/prometheus`) are preserved. |
| `VM_AUTH_TOKEN` | No | — | Bearer token sent in `Authorization: Bearer ...` header (takes precedence over basic auth). |
| `VM_AUTH_TOKEN_FILE` | No | — | Path to a file containing the Bearer token (e.g. `/run/secrets/vm_auth_token`); takes precedence over `VM_AUTH_TOKEN`. |
| `VM_USERNAME` | No | — | HTTP Basic Auth username for VictoriaMetrics pushes. |
| `VM_PASSWORD` | No | — | HTTP Basic Auth password for VictoriaMetrics pushes. |
| `VM_PASSWORD_FILE` | No | — | Path to a file containing the Basic Auth password (e.g. `/run/secrets/vm_password`); takes precedence over `VM_PASSWORD`. |
| `VM_TIMEOUT` | No | `10s` | Per-request HTTP push timeout (Go duration string). |
| `QUEUE_SIZE` | No | `1000` | Maximum number of weather reports held in the in-memory FIFO retry queue (`>= 1`). |
| `PORT` | No | `8080` | TCP port to listen on (`1`–`65535`). |
| `STATION_NAME` | No | `AmbientWeather` | Value for the `station` label on all pushed metrics (`METRIC_NAME` is also accepted as a fallback). |
| `LOG_LEVEL` | No | `info` | Structured log verbosity (`debug`, `info`, `warn`, `error`). |

### CLI Flags

- `-healthcheck` — Queries `http://127.0.0.1:$PORT/healthz` and exits `0` on HTTP `200`, or `1` otherwise (used by container `HEALTHCHECK`).
- `-version` — Prints version, commit, and build date, then exits.

### HTTP Endpoints

- `GET /data/report/...` — Ingestion endpoint for Ambient Weather station reports (returns `204 No Content`).
- `GET /healthz` — Liveness probe endpoint (`200 OK`).

## Pushed Metrics

All metrics are pushed in Prometheus text exposition format with explicit `dateutc` millisecond timestamps and a `station` label set to `STATION_NAME` (omitted/disconnected sensors produce no samples):

- `ambientweather_temperature_fahrenheit{sensor, station}` (`outdoor`, `indoor`, `feels_like`, `dewpoint`, `1`–`10`)
- `ambientweather_humidity_percent{sensor, station}` (`outdoor`, `indoor`, `1`–`10`, `soil1`–`soil10`)
- `ambientweather_barometer_inhg{station, type}` (`relative`, `absolute`)
- `ambientweather_wind_direction_degrees{station, type}` (`instantaneous`, `avg_2m`, `avg_10m`, `gust`)
- `ambientweather_wind_speed_mph{station, type}` (`sustained`, `avg_2m`, `avg_10m`, `gust`, `max_daily_gust`)
- `ambientweather_rain_inches{period, station}` (`event`, `hourly`, `daily`, `weekly`, `monthly`, `yearly`)
- `ambientweather_solar_radiation_wm2{station}`
- `ambientweather_uv_index{station}`
- `ambientweather_pm25_ugm3{station, type}` (`instantaneous`, `avg_24h`)
- `ambientweather_aqi_pm25{station, type}` (`instantaneous`, `avg_24h`)
- `ambientweather_battery_ok{sensor, station}` (`1` = OK, `0` = low; `outdoor`, `indoor`, `pm25`, `1`–`10`, `soil1`–`soil10`)

## Building from Source

Requires Go 1.27+:

```bash
go build -o ambientweatherexporter ./cmd/ambientweatherexporter
PORT=8080 STATION_NAME="HomeWeather" VM_URL="http://localhost:8428" ./ambientweatherexporter
```

Run tests with the race detector:

```bash
go test -race ./...
```

## Releases & Versioning

Pull requests targeting `main` automatically request review from `@Codecasaurus` via [.github/CODEOWNERS](.github/CODEOWNERS).

When a pull request is merged into `main`, [release.yaml](.github/workflows/release.yaml) runs tests, computes the next semantic version tag using [`PaulHatch/semantic-version`](https://github.com/PaulHatch/semantic-version) from commit messages since the previous `v*.*.*` tag, cuts a GitHub Release, and publishes multi-arch (`linux/amd64`, `linux/arm64`) images to GHCR (`<version>`, `<major>.<minor>`, `<major>`, `latest`, `main`, and `sha-<commit>`):

- **Major (`vX.0.0`):** Any commit containing standalone uppercase `MAJOR` (e.g. `MAJOR:`, `[MAJOR]`), `BREAKING CHANGE:` / `BREAKING-CHANGE:`, or a Conventional Commit breaking prefix (`feat!:`, `fix(api)!:`).
- **Minor (`vX.Y.0`):** Any commit containing standalone uppercase `MINOR` (e.g. `MINOR:`, `[MINOR]`) or a Conventional Commit `feat:` / `feat(...):` prefix.
- **Patch (`vX.Y.Z`):** Default for all other changes (fixes, chores, Dependabot updates).

## How to configure a WS-2000 station to send HTTP requests

1. Check the version of firmware and wifi firmware by [following these instructions][check].
   Your firmware needs to be 1.6.9 or later, with wifi firmware 4.2.8 or later.
2. Upgrade firmware if necessary:
   1. [Update hardware firmware using a MicroSD card][upgrade-hw]
   2. [Update wifi firmware using the awnet mobile app][upgrade-wifi]
      1. The WS-2000 will automatically show up in the awnet app, you don't need to press
         any of the weather station types that show up.
      2. You must be connected to the same network and not be using something
         like UniFi's device isolation setting or it won't work.
3. Configure the WS-2000 to send data to your server:
   1. Go into Setup > Weather Server
   2. Select Customized > Setup and go into it
      1. Change State to Enable
      2. Protocol type should be `Same as AMBWeather`
      3. Put your container host's IP/hostname and port (e.g., `8080`)
      4. Choose whatever interval you want reports.
      5. Leave the path as `/data/report/`
      6. All done! Once a report arrives, query `ambientweather_temperature_fahrenheit` in VictoriaMetrics (VMUI or Grafana) to verify your data.

[check]: https://help.ambientweather.net/help/ambient-weather-ws-2000-firmware-download-center/
[upgrade-hw]: https://help.ambientweather.net/help/how-do-i-update-firmware-ws-2000/
[upgrade-wifi]: https://help.ambientweather.net/help/how-do-i-update-the-wifi-firmware/
