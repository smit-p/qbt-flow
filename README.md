# qbt-flow

Automatic upload bandwidth manager for qBittorrent that prevents media-server buffering without sacrificing download speed.

qbt-flow watches your Plex, Jellyfin, or Emby server for active streams and dynamically adjusts qBittorrent's upload speed limit based on real-time bandwidth usage. Media streams consume your server's upload bandwidth (server → remote viewer), so qbt-flow throttles upload to guarantee smooth playback. When playback stops, limits ramp back up gradually and qBittorrent returns to full speed — no manual intervention needed. Download throttling is available but disabled by default since it doesn't compete with outbound streams.

Works with **qBittorrent and Transmission** (mixed freely), and reads streams from **Plex, Jellyfin, Emby, or Tautulli**. Optionally supports multiple client instances, a racing window where one instance gets priority bandwidth during configurable hours, LAN-stream exclusion (don't throttle for local playback), instant webhook-driven reaction, Prometheus metrics + a Grafana dashboard, and a Docker image.

## How it works

1. Every N seconds (default: 15), the script polls your media server for active sessions.
2. It sums the actual stream bitrates (not just media bitrate — real transcoded/direct-play bandwidth).
3. It subtracts that usage (plus a headroom multiplier) from your total upload speed. Media streams consume upload bandwidth (server → viewer), so by default only upload is throttled. Download throttling is available but disabled by default.
4. The remaining bandwidth is allocated to qBittorrent. If multiple instances are configured, the limit is split evenly between them (configurable), then pushed to each instance via the Web API.
5. If no streams are active, limits are gradually ramped up (configurable steps) before going unlimited (or back to your `MAX_QBT_DL` / `MAX_QBT_UL` ceiling, if set).
6. **Racing window**: during configurable hours, the racing instance gets priority bandwidth while all other instances are hard-capped — regardless of stream activity.
7. **Exponential backoff**: when the media server is unreachable, retries back off exponentially (2s → 4s → 8s … up to a configurable max) to reduce log noise and unnecessary requests.
8. **Status endpoint**: optional HTTP server exposes a JSON snapshot at `/status` and Prometheus-compatible metrics at `/metrics`.
9. On shutdown (SIGTERM/SIGINT), limits are automatically removed (or returned to `MAX_QBT_DL` / `MAX_QBT_UL`) so qBittorrent isn't left throttled.

## Requirements

- Python 3.8+ (no third-party packages — stdlib only)
- qBittorrent 4.1+ with Web UI enabled (including 5.2+), and/or Transmission with RPC enabled
- Plex, Jellyfin (including 12), Emby, or Tautulli (accessible via HTTP)

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/smit-p/qbt-flow/main/setup.sh | bash
```

The interactive wizard walks you through:

1. **Media sources** — select Plex / Jellyfin / Emby / Tautulli and enter URLs + tokens
2. **Torrent clients** — add qBittorrent and/or Transmission instances (host, port, credentials)
3. **Bandwidth** — enter your download/upload speeds (e.g. `1Gbps`, `50Mbps`) and, optionally, always-on torrent speed limits
4. **Advanced options** — optionally configure the racing window

It writes `config.env`, then offers to install a systemd service so qbt-flow starts on boot.

To install to a custom directory:

```bash
QBT_FLOW_DIR=/opt/qbt-flow curl -fsSL https://raw.githubusercontent.com/smit-p/qbt-flow/main/setup.sh | bash
```

To set up manually without the wizard:

```bash
git clone https://github.com/smit-p/qbt-flow.git && cd qbt-flow
cp config.env.example config.env
$EDITOR config.env   # fill in your media server URLs/tokens, QBT_INSTANCES, etc.
./install.sh          # install systemd service (or run: python3 qbt_flow.py)
```

### Docker

A prebuilt image is published to GitHub Container Registry:

```bash
docker run -d --name qbt-flow --network host \
  -e QBT_INSTANCES="192.168.1.10:8080:admin:adminadmin" \
  -e PLEX_URL="http://192.168.1.10:32400" -e PLEX_TOKEN="your-token" \
  -e TOTAL_UPLOAD="50Mbps" -e STATUS_PORT="9101" \
  ghcr.io/smit-p/qbt-flow:latest
```

Or with Compose — copy [`docker-compose.example.yml`](docker-compose.example.yml) to `docker-compose.yml`, edit the values, and `docker compose up -d`.

Every `config.env` setting is passed as an `-e` environment variable. The image is stdlib-only (no dependencies), multi-arch (amd64/arm64), logs to stdout, and ships a healthcheck against `/status`.

## Configuration

Copy `config.env.example` to `config.env` and edit the values. All settings can also be passed as environment variables.

In `config.env`, a `#` with a space before it starts a comment. A `#` inside a value, such as a password, is kept.

Speed settings accept bits (`40Mbps`, `1Gbps`) or bytes (`5MB/s`, `500KB/s`). Plain numbers are bits/sec for `TOTAL_BANDWIDTH` and `TOTAL_UPLOAD`, and bytes/sec everywhere else. A value that can't be read is treated as `0` and logs a warning at startup.

| Variable | Default | Description |
|---|---|---|
| `PLEX_URL` | *(none)* | Plex server URL. Set with `PLEX_TOKEN` to enable Plex polling |
| `PLEX_TOKEN` | *(none)* | Plex authentication token ([how to find it](https://support.plex.tv/articles/204059436-finding-an-authentication-token-x-plex-token/)) |
| `JELLYFIN_URL` | *(none)* | Jellyfin URL. Set with `JELLYFIN_TOKEN` to enable Jellyfin polling |
| `JELLYFIN_TOKEN` | *(none)* | Jellyfin API key (Dashboard → API Keys → +) |
| `EMBY_URL` | *(none)* | Emby URL. Set with `EMBY_TOKEN` to enable Emby polling |
| `EMBY_TOKEN` | *(none)* | Emby API key (Dashboard → API Keys → +) |
| `TAUTULLI_URL` | *(none)* | Tautulli URL. Set with `TAUTULLI_TOKEN` to poll Tautulli (aggregates Plex; reports real per-session bandwidth and LAN/WAN) |
| `TAUTULLI_TOKEN` | *(none)* | Tautulli API key (Settings → Web Interface → API key) |
| `QBT_INSTANCES` | *(none)* | Comma-separated qBittorrent instances: `host:port:user:pass[:scheme]`. Required unless `TRANSMISSION_INSTANCES` is set |
| `TRANSMISSION_INSTANCES` | *(none)* | Comma-separated Transmission instances, same format. Can be mixed with qBittorrent |
| `TOTAL_BANDWIDTH` | `1Gbps` | Your download line speed. Accepts suffixes: `Mbps`, `Gbps` (bits/sec) or `MB/s`, `GB/s` (bytes/sec). Plain numbers = bits/sec |
| `TOTAL_UPLOAD` | *(same as download)* | Your upload line speed — set for asymmetric connections |
| `QBT_HEADROOM_FRACTION` | `1.0` | Fraction of remaining bandwidth to give qbt (download). Defaults to 1.0 (no throttling) since media streams use upload, not download |
| `QBT_UPLOAD_FRACTION` | `0.9` | Fraction of remaining upload bandwidth to give qbt — this is the key setting for protecting streams |
| `QBT_SPLIT_BETWEEN_INSTANCES` | `true` | Split bandwidth evenly across instances (set `false` to give each the full amount) |
| `QBT_DYNAMIC_SPLIT` | `false` | Weight the split by each instance's active-torrent count; idle instances get only the floor. Requires split enabled and >1 instance |
| `QBT_ACTIVE_DL_THRESHOLD` | `0` | Min download speed a torrent must exceed to count as "active" for the dynamic split (accepts `500KB`, `1MB/s`, …). `0` = only exclude stalled torrents |
| `QBT_ACTIVE_UL_THRESHOLD` | `0` | Same as above for upload |
| `QBT_RESPECT_ALT_LIMITS` | `false` | When `true`, skip any instance that has qBittorrent's *alternative* speed limits toggled on (Transmission turtle mode too), leaving the limits you set manually untouched |
| `MIN_QBT_DL` | `10MB/s` | Minimum download limit — qbt is never throttled below this |
| `MIN_QBT_UL` | `5MB/s` | Minimum upload limit |
| `MAX_QBT_DL` | `0` (unlimited) | Maximum download limit, applied even when nothing is streaming. Accepts `5MB/s`, `40Mbps`, or plain bytes/sec |
| `MAX_QBT_UL` | `0` (unlimited) | Same as above for upload |
| `STREAM_OVERHEAD_FACTOR` | `1.25` | Multiplier on stream bitrates to account for buffering |
| `POLL_INTERVAL` | `15` | Seconds between media server session polls |
| `POLL_INTERVAL_ACTIVE` | (= `POLL_INTERVAL`) | Poll interval while streaming/ramping. Set lower (e.g. `5`) to react faster when active without polling hard while idle |
| `IGNORE_LAN_STREAMS` | `false` | Skip streams playing to a LAN client (private/loopback/link-local IP; also Plex's `local` flag) — they use no WAN upload, so no throttling needed |
| `REQUEST_TIMEOUT` | `10` | HTTP request timeout in seconds |
| `UNREACHABLE_ACTION` | `keep` | What to do when all media servers are down: `keep` (retain last limits) or `unlimited` (up to `MAX_QBT_DL` / `MAX_QBT_UL`) |
| `RAMP_UP_STEPS` | `3` | Cycles to ramp from throttled → unlimited when streams stop (0 = instant). Each step doubles the limit |
| `BACKOFF_MAX_INTERVAL` | `300` | Max per-server exponential backoff (seconds) when a media server is unreachable |
| `STATUS_PORT` | `0` (disabled) | Port for the status / metrics / webhook HTTP endpoint. Set to e.g. `9101` to enable |
| `WEBHOOK_TOKEN` | *(none)* | Optional shared secret required on `POST /webhook` (via `?token=` or `X-Webhook-Token` header) |
| `LOG_FILE` | `throttle.log` (in script dir) | Log file path. Set empty to log to stdout only (Docker) |
| `LOG_LEVEL` | `INFO` | Log verbosity: `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `LOG_MAX_SIZE` | `5MB` | Max size per log file before rotation |
| `LOG_BACKUP_COUNT` | `3` | Number of rotated log files to keep |
| `RACING_WINDOW_ENABLED` | `false` | Enable the racing window feature |
| `RACING_WINDOW_START` | `0` | Racing window start hour (24h, inclusive) |
| `RACING_WINDOW_END` | `7` | Racing window end hour (24h, exclusive) |
| `RACING_INSTANCE_PORT` | `39001` | Port of the racing qBittorrent instance |
| `RACING_NON_RACING_DL_LIMIT` | `1MB/s` | Download cap for non-racing instances during the window |
| `RACING_NON_RACING_UL_LIMIT` | `1MB/s` | Upload cap for non-racing instances during the window |

### Multiple qBittorrent instances

```env
QBT_INSTANCES=localhost:8080:admin:pass1,localhost:8081:admin:pass2
```

By default, calculated bandwidth is split evenly across instances. Set `QBT_SPLIT_BETWEEN_INSTANCES=false` to give each instance the full calculated limit.

Append `:https` to use TLS:

```env
QBT_INSTANCES=myserver:8443:admin:pass1:https
```

### Asymmetric connections

If your upload speed differs from download (common on cable/fibre), set both:

```env
TOTAL_BANDWIDTH=1Gbps     # 1 Gbps down
TOTAL_UPLOAD=50Mbps       # 50 Mbps up
```

Upload limits will then be calculated against the upload total separately.

### Bandwidth example

If `TOTAL_UPLOAD=50Mbps` and your media server is streaming a 20 Mbps 4K file:
- Stream usage = 20 Mbps × 1.25 overhead = 25 Mbps
- Remaining upload = 25 Mbps
- qbt upload limit = 25 × 0.9 = 22.5 Mbps = ~2.8 MB/s
- qbt download is left unlimited (streams don't use download bandwidth)

### Always-on speed limit

By default qbt-flow removes qBittorrent's speed limits when nothing is streaming, which replaces any global limit you set in qBittorrent itself. If you want a permanent cap (for example, to keep latency down on a connection without router QoS), set it in qbt-flow instead:

```env
MAX_QBT_DL=40MB/s
MAX_QBT_UL=2MB/s
```

qbt-flow uses these limits when idle and still throttles below them while something is streaming. They also stay in place when qbt-flow exits, and they win over `MIN_QBT_DL` / `MIN_QBT_UL` if the two conflict.

With multiple instances the ceiling is shared between them, unless `QBT_SPLIT_BETWEEN_INSTANCES=false`, in which case each instance gets the full amount (except during the racing window). With `QBT_DYNAMIC_SPLIT=true`, an idle instance that starts transferring can briefly push the total over the ceiling until the next poll.

### Racing window

When `RACING_WINDOW_ENABLED=true`, during the configured hours (default: midnight to 7 AM), the racing instance gets all available bandwidth while other instances are hard-capped at `RACING_NON_RACING_DL_LIMIT` / `RACING_NON_RACING_UL_LIMIT` (default: 1 MB/s each). This prevents long-term media downloads from competing with time-sensitive racing torrents.

The window supports midnight wrapping — e.g. `RACING_WINDOW_START=22` and `RACING_WINDOW_END=6` covers 10 PM to 6 AM.

During the racing window, stream-aware throttling still applies to the racing instance: if the media server is streaming, the racing instance's bandwidth is reduced accordingly. Non-racing instances always stay at the hard cap regardless of stream activity.

```env
RACING_WINDOW_ENABLED=true
RACING_WINDOW_START=0
RACING_WINDOW_END=7
RACING_INSTANCE_PORT=39001
RACING_NON_RACING_DL_LIMIT=1048576   # 1 MB/s
RACING_NON_RACING_UL_LIMIT=1048576   # 1 MB/s
```

### Multi-server support

qbt-flow can poll **multiple media servers simultaneously**. Set URL + token for each server you want to monitor — streams from all configured servers are aggregated into a single bandwidth calculation.

```env
# Both Plex and Jellyfin active — streams are summed
PLEX_URL=http://localhost:32400
PLEX_TOKEN=your-plex-token

JELLYFIN_URL=http://localhost:8096
JELLYFIN_TOKEN=your-jellyfin-api-key
```

Each server has its own exponential backoff tracker — if one goes down, the others continue working. For Emby, the URL is typically `http://host:8920`; qbt-flow adds the `/emby/` prefix automatically. **Tautulli** is also supported as a source (`TAUTULLI_URL` + `TAUTULLI_TOKEN`) — it aggregates Plex activity and reports real per-session bandwidth plus LAN/WAN location.

### Torrent clients: qBittorrent + Transmission

Set `QBT_INSTANCES`, `TRANSMISSION_INSTANCES`, or both — every configured client is throttled together, and multi-instance bandwidth splitting, dynamic split, and the racing window all work across a mixed fleet.

```env
QBT_INSTANCES=localhost:8080:admin:pass
TRANSMISSION_INSTANCES=localhost:9091:user:pass   # host:9091:: if RPC auth is off
```

Transmission uses its RPC API (turtle mode maps to `QBT_RESPECT_ALT_LIMITS`); limits are converted to Transmission's KB/s automatically.

### Gradual ramp-up

When streams stop, bandwidth limits ramp up gradually instead of jumping straight to unlimited (or your `MAX_QBT_*` ceiling). This avoids a sudden spike that could saturate your connection before qBittorrent's rate limiter adapts.

`RAMP_UP_STEPS` controls how many cycles the ramp takes (default: 3). Each step doubles the limit. Set to `0` for the old instant-unlimited behaviour.

### Exponential backoff

If the media server is unreachable, qbt-flow backs off exponentially (2, 4, 8 … seconds) up to `BACKOFF_MAX_INTERVAL` (default: 300 s). Each configured server has its own backoff tracker, so one server going down doesn’t affect polling of the others. Once a server responds again, its polling resumes at normal speed.

### Status / metrics endpoint

Set `STATUS_PORT` to expose a lightweight HTTP status page:

```env
STATUS_PORT=9101
```

- `GET /` or `GET /status` — JSON snapshot (version, streams, limits, uptime, configured servers).
- `GET /metrics` — Prometheus-compatible text format.

```bash
curl -s http://localhost:9101/status | python3 -m json.tool
curl -s http://localhost:9101/metrics
```

Exposed metrics include `qbt_flow_up`, `qbt_flow_build_info{version}`, `qbt_flow_streams`, `qbt_flow_stream_bandwidth_bps`, `qbt_flow_dl_limit_bytes`, `qbt_flow_ul_limit_bytes`, `qbt_flow_racing_active`, `qbt_flow_torrent_clients`, `qbt_flow_state_info{label}`, `qbt_flow_last_webhook_timestamp_seconds`, and `qbt_flow_uptime_seconds`.

A ready-made **Grafana dashboard** lives at [`dashboards/grafana-qbt-flow.json`](dashboards/grafana-qbt-flow.json) — import it and pick your Prometheus datasource.

### Webhooks (instant reaction)

By default qbt-flow reacts within one poll interval. For **instant** throttling the moment playback starts, point your media server's webhook at the same port:

```
POST http://<host>:9101/webhook
```

Any POST triggers an immediate re-poll (the body is ignored, so Plex/Tautulli/Jellyfin/Emby webhook formats all work as-is). Set `WEBHOOK_TOKEN` to require a secret via `?token=…` or an `X-Webhook-Token` header:

```bash
curl -X POST "http://localhost:9101/webhook?token=your-secret"
```

- **Plex**: Settings → Webhooks → add `http://<host>:9101/webhook` (Plex Pass required).
- **Tautulli**: add a Webhook notification agent on *Playback Start* / *Stop* pointing at the same URL.
- **Jellyfin/Emby**: use the Webhook plugin.

Complementary to webhooks, `POLL_INTERVAL_ACTIVE` polls faster while a stream is active so mid-stream changes (a second stream starting, playback stopping) are also caught quickly.

## Run as a systemd service

The `install.sh` script handles this automatically. To set it up manually instead, create `/etc/systemd/system/qbt-flow.service`:

```ini
[Unit]
Description=qbt-flow — dynamic qBittorrent bandwidth manager
After=network.target

[Service]
Type=simple
User=YOUR_USER
WorkingDirectory=/path/to/qbt-flow
ExecStart=/usr/bin/python3 /path/to/qbt-flow/qbt_flow.py
Restart=on-failure
RestartSec=30
StandardOutput=null
StandardError=null

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now qbt-flow
sudo systemctl status qbt-flow
journalctl -u qbt-flow -f
```

## Logging

Logs are written to `throttle.log` in the script directory (configurable via `LOG_FILE`). Logs are automatically rotated — configure size and count with `LOG_MAX_SIZE` (default 5 MB) and `LOG_BACKUP_COUNT` (default 3). Set `LOG_LEVEL=DEBUG` for verbose output. Sample output:

```
2026-01-15 14:23:01 INFO qbt_flow starting (poll=5s, DL=1000 Mbps, UL=1000 Mbps, servers=plex+jellyfin)
2026-01-15 14:23:01 INFO [THROTTLE] http://localhost:39000: dl=47.4 MB/s ul=53.3 MB/s (2 stream(s), using ~43 Mbps, remaining DL 946 Mbps / UL 946 Mbps)
2026-01-15 14:23:01 INFO [THROTTLE] http://localhost:39001: dl=47.4 MB/s ul=53.3 MB/s (2 stream(s), using ~43 Mbps, remaining DL 946 Mbps / UL 946 Mbps)
2026-01-15 14:23:06 INFO [RAMP-UP] http://localhost:39000: dl=95.0 MB/s ul=106.6 MB/s (step 3/3)
2026-01-15 14:23:11 INFO [RAMP-UP] http://localhost:39000: dl=190.0 MB/s ul=213.3 MB/s (step 2/3)
2026-01-15 14:23:16 INFO [NORMAL] http://localhost:39000: dl=unlimited ul=unlimited
2026-01-15 14:23:16 INFO [NORMAL] http://localhost:39001: dl=unlimited ul=unlimited
2026-01-15 02:00:01 INFO [RACING] Racing window active (00:00–07:00) — media instance capped
```

## Update

One-liner (works from anywhere):

```bash
curl -fsSL https://raw.githubusercontent.com/smit-p/qbt-flow/main/update.sh | bash
```

Or from the install directory:

```bash
./update.sh
```

This pulls the latest code and restarts the systemd service automatically. Your `config.env` is never touched.

## Dry-run mode

Test your configuration without touching qBittorrent:

```bash
python3 qbt_flow.py --dry-run
```

The script will poll your media server and log what limits *would* be applied, prefixed with `[DRY-RUN]`.

## License

MIT
