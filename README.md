# demarc

> Disclaimer: This is still in active development and not yet tested in production.

**Out-of-process audio receiver and protocol-adapter layer for FreeSWITCH.**

FreeSWITCH media-bug modules (`mod_audio_stream` and `mod_audio_fork`) are the **sender**: they tap a call and stream raw L16 PCM over one WebSocket URL. That is where their job ends.

`demarc` is the **demarcation point** on the other side. It accepts the local stream without blocking, buffers each call independently under hard memory bounds, translates L16 into what your real downstreams speak, fans out to multiple destinations, delivers normalized transcripts, and absorbs downstream outages — all in its own process, so a slow or broken vendor can never stall the switch.

```text
FreeSWITCH host                         demarc process
┌─────────────────────────┐             ┌──────────────────────────────────────────────┐
│ mod_audio_stream /      │  local WS   │  Per-call session (isolated buffers & tasks) │
│ mod_audio_fork          ├──raw L16───►│                                              │
│ (media bug per call)    │             │  WS reader ──► bounded queue ──► adapter ────┼──► Deepgram / OpenAI Realtime
└─────────────────────────┘             │            │                         │       │       └──► results sinks (WS / NDJSON / HTTP)
                                        │            └── bounded queue ──► adapter ────┼──► WAV/PCM file / WS passthrough / HTTP segments
                                        └──────────────────────────────────────────────┘
```

## When you need it

If you have a single reliable downstream that already speaks FreeSWITCH's raw L16-over-WebSocket framing, point FreeSWITCH straight at it and skip `demarc`.

- **Protocol translation** for real STT vendors without putting vendor logic inside a FreeSWITCH C module.
- **Switch isolation**
- **Fan-out** from one media bug to multiple destinations (for example, live transcription *and* crash-safe call recording).
- **Vendor-agnostic transcript delivery** to live WebSocket consumers, archives, and webhooks from one STT connection.

## Adapters

Repeat `[[adapter]]` to fan out one inbound call stream to multiple downstreams.

| Adapter | Purpose | Wire / delivery details |
| :--- | :--- | :--- |
| `file` | Call recording | Writes WAV or raw PCM to `<name>.part`, periodically refreshes the WAV header, and atomically renames to `<name>` on close (optional `fsync`). |
| `websocket` | L16 passthrough to your own backend | Replays the opening metadata text frame then streams binary L16. Injects `seq`, `offset_ms`, and `resumed: true` on reconnect so downstreams can stitch gaps. |
| `deepgram` | Live streaming STT | Speaks Deepgram's streaming WebSocket protocol (`encoding=linear16`, `multichannel=true` for stereo, `KeepAlive`, `CloseStream`). Auto-enables `interim_results=true` when a normalized sink wants partials. |
| `openai-realtime` | Live streaming STT | Opens a transcription-only session (`?intent=transcription`, `gpt-transcribe` default with `server_vad`), downmixing and resampling inbound audio to 24 kHz mono base64 JSON events. |
| `segment` | Batch / post-call HTTP uploads | Cuts each call into fixed-length windows (`30s` default) and POSTs them in order as `pcm_base64` JSON (default), raw `pcm` (`pcm_s16le`), `flac`, or `wav`. Sends `X-Demarc-*` shape and boundary headers (`X-Demarc-Last: true` on the final piece). At-least-once delivery; dedupe on `(call_id, segment)`. |

## Transcription results delivery

For `deepgram` and `openai-realtime`, attach `[adapter.results]` or multiple `[[adapter.results]]` blocks to deliver transcripts without paying the STT vendor twice. Without a results sink configured, vendor responses are logged at `debug` (OpenAI errors and failed transcriptions are always logged at `warn` and counted).

By default (`format = "normalized"`), `demarc` emits a vendor-agnostic JSON event stream mapped onto the call's timeline across reconnects (`offset_ms`):

- `session.start`
- `transcript.delta` (when `include_partials = true`)
- `transcript.final`
- `vendor.error`
- `session.end`

Set `format = "raw"` on a sink to emit one JSON envelope per raw vendor message without lifecycle events.

Each sink targets one of three transports:

- **Live WebSocket (`ws://` / `wss://`)** — opens one outbound connection per call with `X-Demarc-Call-Id` and `X-Demarc-Adapter` upgrade headers, streams JSON text frames (`include_partials` defaults to `true`), and sends RFC 6455 Close `1000` on call end.
- **Per-call NDJSON archive (`dir`)** — streams line-by-line in O(1) memory to `<name>.part`, enforces a per-call `max_file_bytes` disk cap (`16MiB` default), and atomically publishes `<name>` on close (optional `fsync`; `include_partials` defaults to `false`).
- **HTTP webhook (`http://` / `https://`)** — POSTs `application/json` with `X-Demarc-Call-Id`, `X-Demarc-Adapter`, and `X-Demarc-Event` headers, retrying transient failures (`5xx`, `408`, `429`, timeouts, network errors) up to 3 attempts (`include_partials` defaults to `false`).


## Quickstart

### From source

```bash
git clone https://github.com/tonyuki/demarc.git
cd demarc
cargo build --release
./target/release/demarc --config config.example.toml   # point [adapter].dir somewhere writable
```

### Example: live STT + recording + transcript fan-out

```toml
[server]
listen = "127.0.0.1:8080"
path = "/audio"

[buffer]
overflow = "drop_oldest"

[[adapter]]
name = "deepgram"
type = "deepgram"
api_key = "${DEEPGRAM_API_KEY}"
model = "nova-2-phonecall"
language = "en"

[[adapter.results]]
name = "live-ws"
url = "wss://app.example.com/transcripts/stream"
auth_header = "Authorization: Bearer ${DEMARC_RESULTS_TOKEN}"

[[adapter.results]]
name = "archive"
dir = "/data/transcripts"
filename_template = "{call_id}.ndjson"

[[adapter]]
name = "recorder"
type = "file"
dir = "/data/recordings"
format = "wav"
filename_template = "{call_id}.wav"
overflow = "buffer"
```

## FreeSWITCH integration

Both `mod_audio_stream` (`uuid_audio_stream`) and `mod_audio_fork` (`uuid_audio_fork`) use the same command shape (from ESL, `fs_cli`, or the dialplan via `api_on_answer`):

- `call_id` tags recordings, headers, uploads, and log lines (generated if omitted).
- `sample_rate` and `channels` **must match the FreeSWITCH command's rate and mix** (`mono`/`mixed` = `1`, `stereo` = `2`). Because raw L16 carries no header, missing or invalid fields default to `8000` Hz mono (counted in `demarc_sessions_metadata_defaulted_total`) unless `[server].strict_metadata = true`, which closes the session with WebSocket code `1008`.
- **Using `mod_audio_fork`:** after a stall, `mod_audio_fork` flushes its entire buffer as a single WebSocket message (`rate × channels × 2 × MOD_AUDIO_FORK_BUFFER_SECS`). For stereo, `>= 24 kHz`, or buffers of `>= 3 s`, raise `[server].max_message_bytes` from `"64KiB"` to `"2MiB"`.

## Configuration

See [`config.example.toml`](config.example.toml) for every option and default.

String values expand `${ENV_VAR}` at startup, and any key can be overridden with environment variables:

- Top-level sections: `DEMARC__<SECTION>__<KEY>` (e.g. `DEMARC__SERVER__LISTEN=0.0.0.0:8080`, `DEMARC__RESULTS__MAX_FILE_BYTES=32MiB`)
- Adapters: `DEMARC__ADAPTER__<NAME_OR_TYPE>__<KEY>`
- Results sinks: `DEMARC__ADAPTER__<NAME_OR_TYPE>__RESULTS__<KEY>` (single sink) or `DEMARC__ADAPTER__<NAME_OR_TYPE>__RESULTS__<SINK_NAME_OR_KIND>__<KEY>` (multi-sink, matching `name` or `dir` / `http` / `ws`)

## Security and network boundary

All three listeners bind to `127.0.0.1` by default (`:8080` ingest, `:9090` metrics, `:9091` health). Before binding ingest to a routable address, configure `auth_token` and/or `allow_cidrs`:

```toml
[server]
listen = "0.0.0.0:8080"
auth_token = "${DEMARC_INGEST_TOKEN}"   # ?token=..., Authorization: Bearer ..., or X-Demarc-Token: ...
allow_cidrs = ["10.0.0.0/8"]
```

- `auth_token` is checked in constant time and rejected with HTTP `401`.
- `allow_cidrs` drops non-matching peers right after `accept()`, before any WebSocket handshake.
- The ingest port is cleartext `ws://` (`demarc` has no TLS listener). Terminate TLS in a reverse proxy or service mesh if traffic crosses untrusted networks.
- Metrics (`:9090`) and health (`:9091`) have no authentication yet.

## Observability and health

- **Metrics (`GET /metrics` on `[metrics].listen`, default `127.0.0.1:9090`):** low-cardinality Prometheus metrics (`demarc_*` — never labeled by `call_id` — plus `process_*` metrics), covering active sessions, frame latency, downstream write and outage durations, drops by reason and adapter, buffer occupancy, circuit-breaker transitions, and `demarc_build_info`.
- **Logs:** structured JSON (`format = "json"`, default) or `pretty`, with `call_id` on every per-call log line.
- **Health (`[health].listen`, default `127.0.0.1:9091`):**
  - `GET /healthz` — liveness (`200 OK` whenever the process can respond; downstream outages never fail liveness). The Docker `HEALTHCHECK` runs `demarc --config /etc/demarc/config.toml --healthcheck` against this endpoint.
  - `GET /readyz` — readiness (`200 OK` while accepting and below `max_sessions`; `503 Service Unavailable` while shutting down or at capacity).

## License

Apache-2.0