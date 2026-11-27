//! Configuration: one TOML file, `${ENV_VAR}` interpolation inside string values, and
//! `DEMARC__<SECTION>__<KEY>` / `DEMARC__ADAPTER__<NAME_OR_TYPE>__...` environment
//! overrides on top (see config.example.toml).

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: ServerCfg,
    #[serde(default)]
    pub buffer: BufferCfg,
    #[serde(default)]
    pub results: ResultsDefaultsCfg,
    #[serde(default, rename = "adapter")]
    pub adapters: Vec<AdapterCfg>,
    #[serde(default)]
    pub metrics: MetricsCfg,
    #[serde(default)]
    pub health: HealthCfg,
    #[serde(default)]
    pub log: LogCfg,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerCfg {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default = "default_path")]
    pub path: String,
    /// Optional shared secret. When set, a handshake must present it as `?token=...` on
    /// the URL, `Authorization: Bearer ...` or `X-Demarc-Token: ...`, or it gets a 401.
    /// Unset means no check. Compared in constant time; never logged.
    #[serde(default)]
    pub auth_token: Option<String>,
    /// Optional source allowlist (`10.0.0.0/8`, `fd00::/8`, or a bare address). A peer
    /// outside every entry is dropped before the WebSocket handshake. Empty = allow all.
    #[serde(default)]
    pub allow_cidrs: Vec<String>,
    /// Reject new sessions past this many concurrent calls. 0 = unlimited.
    #[serde(default = "default_max_sessions")]
    pub max_sessions: usize,
    #[serde(default = "default_ping_interval", with = "serde_duration")]
    pub ping_interval: Duration,
    #[serde(default = "default_idle_timeout", with = "serde_duration")]
    pub session_idle_timeout: Duration,
    /// Close a session that has sent no non-empty binary frame for this long while its
    /// socket stays alive (pings answered). Unset = never. Checked every `ping_interval`.
    #[serde(default, with = "serde_opt_duration")]
    pub no_audio_timeout: Option<Duration>,
    /// Close any session older than this, whatever it is doing. Unset = never.
    /// Checked every `ping_interval`.
    #[serde(default, with = "serde_opt_duration")]
    pub max_session_duration: Option<Duration>,
    /// On SIGTERM/SIGINT: how long in-flight sessions get to drain their buffers.
    #[serde(default = "default_drain_deadline", with = "serde_duration")]
    pub drain_deadline: Duration,
    /// Largest inbound WS message (and frame) accepted; a sender that exceeds it is
    /// disconnected.
    #[serde(default = "default_max_message_bytes", with = "serde_bytes")]
    pub max_message_bytes: usize,
    /// Reject (close 1008) a session whose metadata lacks a valid `sample_rate` or
    /// `channels`, instead of defaulting to 8 kHz mono and risking mislabelled audio.
    #[serde(default)]
    pub strict_metadata: bool,
}

impl Default for ServerCfg {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            path: default_path(),
            auth_token: None,
            allow_cidrs: Vec::new(),
            max_sessions: default_max_sessions(),
            ping_interval: default_ping_interval(),
            session_idle_timeout: default_idle_timeout(),
            no_audio_timeout: None,
            max_session_duration: None,
            drain_deadline: default_drain_deadline(),
            max_message_bytes: default_max_message_bytes(),
            strict_metadata: false,
        }
    }
}

fn default_listen() -> String {
    "127.0.0.1:8080".into()
}
fn default_path() -> String {
    "/audio".into()
}
fn default_max_sessions() -> usize {
    2000
}
fn default_ping_interval() -> Duration {
    Duration::from_secs(10)
}
fn default_idle_timeout() -> Duration {
    Duration::from_secs(30)
}
fn default_drain_deadline() -> Duration {
    Duration::from_secs(10)
}
fn default_max_message_bytes() -> usize {
    64 * KIB
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BufferCfg {
    #[serde(default = "default_capacity_frames")]
    pub capacity_frames: usize,
    #[serde(default)]
    pub overflow: OverflowPolicy,
    /// `overflow = buffer`: bytes one adapter's queue may hold for one session.
    #[serde(default = "default_max_queue_bytes", with = "serde_bytes")]
    pub max_queue_bytes: usize,
    /// `overflow = buffer`: bytes all `buffer` queues in the process may hold together.
    #[serde(default = "default_max_total_bytes", with = "serde_bytes")]
    pub max_total_bytes: usize,
    /// Bytes of vendor results (`[adapter.results]`) all calls in the process may have
    /// queued together. Separate from `max_total_bytes`: results never take audio's room.
    #[serde(default = "default_max_results_bytes", with = "serde_bytes")]
    pub max_results_bytes: usize,
}

impl Default for BufferCfg {
    fn default() -> Self {
        Self {
            capacity_frames: default_capacity_frames(),
            overflow: OverflowPolicy::default(),
            max_queue_bytes: default_max_queue_bytes(),
            max_total_bytes: default_max_total_bytes(),
            max_results_bytes: default_max_results_bytes(),
        }
    }
}

fn default_max_results_bytes() -> usize {
    32 * MIB
}

fn default_capacity_frames() -> usize {
    250
}
fn default_max_queue_bytes() -> usize {
    4 * MIB // ~2 min of 16 kHz mono
}
fn default_max_total_bytes() -> usize {
    512 * MIB
}

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const GIB: usize = 1024 * MIB;

/// Upper bound for `[server].max_message_bytes`, tungstenite's own default. One 20 ms
/// frame is a few KiB at most; mod_audio_fork's batches after a stall can reach ~1.3 MB.
const MAX_MESSAGE_BYTES: usize = 64 * MIB;

/// Upper bound for `[buffer].capacity_frames`: a typo like an extra zero shouldn't let
/// one session queue unbounded memory (250 frames is ~5 s of audio; this is ~33 min).
const MAX_CAPACITY_FRAMES: usize = 100_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverflowPolicy {
    /// Evict the oldest buffered frame; freshness over completeness (real-time STT).
    #[default]
    DropOldest,
    /// Hold frames in a large byte-bounded queue and drop new ones only once it is full;
    /// completeness over freshness (recording). The reader never pauses, so nothing piles
    /// up inside FreeSWITCH.
    Buffer,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum AdapterCfg {
    File {
        #[serde(default)]
        name: Option<String>,
        dir: String,
        #[serde(default)]
        format: FileFormat,
        #[serde(default = "default_filename_template")]
        filename_template: String,
        /// `fsync` the finished recording and its directory before the `.part` is
        /// renamed into place. Off by default: it costs a disk flush per call.
        #[serde(default)]
        fsync: bool,
        #[serde(default)]
        overflow: Option<OverflowPolicy>,
    },
    Websocket {
        #[serde(default)]
        name: Option<String>,
        url: String,
        auth_header: Option<String>,
        #[serde(default)]
        reconnect: ReconnectCfg,
        #[serde(default)]
        overflow: Option<OverflowPolicy>,
    },
    Deepgram {
        #[serde(default)]
        name: Option<String>,
        api_key: String,
        #[serde(default = "default_deepgram_url")]
        url: String,
        model: Option<String>,
        language: Option<String>,
        #[serde(default)]
        reconnect: ReconnectCfg,
        #[serde(default)]
        overflow: Option<OverflowPolicy>,
        /// Where the vendor's text messages (transcripts, events) go. Accepts either a
        /// single `[adapter.results]` table or `[[adapter.results]]` array. Empty: not kept.
        #[serde(default, deserialize_with = "deserialize_one_or_many")]
        results: Vec<ResultsCfg>,
    },
    OpenaiRealtime {
        #[serde(default)]
        name: Option<String>,
        api_key: String,
        #[serde(default = "default_openai_url")]
        url: String,
        /// Transcription model for the session (default `gpt-transcribe`).
        transcription_model: Option<String>,
        #[serde(default)]
        reconnect: ReconnectCfg,
        #[serde(default)]
        overflow: Option<OverflowPolicy>,
        /// Where the vendor's text messages (transcripts, events) go. Accepts either a
        /// single `[adapter.results]` table or `[[adapter.results]]` array. Empty: not kept.
        #[serde(default, deserialize_with = "deserialize_one_or_many")]
        results: Vec<ResultsCfg>,
    },
    Segment {
        #[serde(default)]
        name: Option<String>,
        url: String,
        auth_header: Option<String>,
        #[serde(default = "default_segment_length", with = "serde_duration")]
        length: Duration,
        #[serde(default)]
        format: SegmentFormat,
        #[serde(default = "default_segment_timeout", with = "serde_duration")]
        timeout: Duration,
        #[serde(default)]
        reconnect: ReconnectCfg,
        #[serde(default)]
        overflow: Option<OverflowPolicy>,
    },
    /// Declared so the config vocabulary matches the roadmap; not implemented yet.
    GoogleGrpc {
        #[serde(default)]
        name: Option<String>,
        credentials_file: Option<String>,
        language: Option<String>,
    },
}

/// Output shape for a results sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultsFormat {
    /// Vendor-agnostic normalized transcript schema.
    #[default]
    Normalized,
    /// Original vendor text message wrapped in the demarc envelope.
    Raw,
}

/// Optional top-level `[results]` defaults inherited by every `[adapter.results]` /
/// `[[adapter.results]]` sink that leaves the corresponding field unset.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultsDefaultsCfg {
    #[serde(default)]
    pub format: ResultsFormat,
    /// `None` (default) is transport-aware: `true` for `ws://`/`wss://`, `false` for
    /// `http(s)://` and `dir`.
    #[serde(default)]
    pub include_partials: Option<bool>,
    /// Per-call byte cap for `dir` sinks (`0` = unlimited). Default `16MiB`.
    #[serde(default = "default_results_max_file_bytes", with = "serde_bytes")]
    pub max_file_bytes: usize,
    /// Records one call may have waiting for the sink (`1..=MAX_RESULTS_QUEUE`).
    #[serde(default = "default_results_queue")]
    pub queue_records: usize,
    /// Per-request / WS timeout (`> 0`).
    #[serde(default = "default_results_timeout", with = "serde_duration")]
    pub timeout: Duration,
}

impl Default for ResultsDefaultsCfg {
    fn default() -> Self {
        Self {
            format: ResultsFormat::default(),
            include_partials: None,
            max_file_bytes: default_results_max_file_bytes(),
            queue_records: default_results_queue(),
            timeout: default_results_timeout(),
        }
    }
}

/// `[adapter.results]` / `[[adapter.results]]`: one sink for a vendor adapter's text
/// messages. Exactly one of `dir` and `url`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultsCfg {
    /// Optional name for targeting env overrides when an adapter has multiple sinks.
    #[serde(default)]
    pub name: Option<String>,
    /// Directory for per-call NDJSON files (one file per call).
    #[serde(default)]
    pub dir: Option<String>,
    /// Destination URL: `http(s)://` (POST each record) or `ws(s)://` (stream records).
    #[serde(default)]
    pub url: Option<String>,
    /// `Name: value`, sent with every request/handshake (only with `url`).
    #[serde(default)]
    pub auth_header: Option<String>,
    /// Filename template within `dir` (default `"{call_id}.ndjson"`; only with `dir`).
    #[serde(default)]
    pub filename_template: Option<String>,
    /// `fsync` the finished NDJSON file and its directory (default `false`; only with `dir`).
    #[serde(default)]
    pub fsync: Option<bool>,
    /// Per-call byte cap for `dir` sinks (`0` = unlimited; only with `dir`).
    #[serde(default, with = "serde_opt_bytes")]
    pub max_file_bytes: Option<usize>,
    /// Output format (inherits `[results].format`).
    #[serde(default)]
    pub format: Option<ResultsFormat>,
    /// Emit partial/interim transcripts (per-sink > `[results].include_partials` > `is_ws`).
    #[serde(default)]
    pub include_partials: Option<bool>,
    /// Records one call may have waiting for the sink (inherits `[results].queue_records`).
    #[serde(default)]
    pub queue_records: Option<usize>,
    /// Per-request / WS timeout (inherits `[results].timeout`).
    #[serde(default, with = "serde_opt_duration")]
    pub timeout: Option<Duration>,
}

/// Resolved destination for a validated `ResultsCfg`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultsDest {
    Dir {
        dir: String,
        filename_template: String,
        fsync: bool,
        max_file_bytes: usize,
    },
    Http {
        url: String,
        auth_header: Option<String>,
        timeout: Duration,
    },
    Ws {
        url: String,
        auth_header: Option<String>,
        timeout: Duration,
    },
}

/// Concrete settings for one results sink after inheriting from `[results]` and built-in
/// defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedResultsCfg {
    pub name: Option<String>,
    pub dest: ResultsDest,
    pub format: ResultsFormat,
    pub include_partials: bool,
    pub queue_records: usize,
    pub timeout: Duration,
    pub max_file_bytes: usize,
    pub filename_template: String,
    pub fsync: bool,
}

/// Upper bound for `queue_records`. A call holds at most `queue_records + 1` records of
/// at most `crate::adapter::results::MAX_RECORD_BYTES`, all within
/// `[buffer].max_results_bytes`.
pub const MAX_RESULTS_QUEUE: usize = 4096;

const DEFAULT_RESULTS_FILENAME_TEMPLATE: &str = "{call_id}.ndjson";

fn default_results_max_file_bytes() -> usize {
    16 * MIB
}
fn default_results_queue() -> usize {
    64
}
fn default_results_timeout() -> Duration {
    Duration::from_secs(5)
}

fn url_scheme_is_ws(url: &str) -> bool {
    reqwest::Url::parse(url)
        .ok()
        .is_some_and(|u| matches!(u.scheme(), "ws" | "wss"))
}

impl ResultsCfg {
    /// Resolve all optional fields against `[results]` defaults and built-in fallbacks.
    /// `include_partials` follows: per-sink > `[results].include_partials` > `is_ws`.
    pub fn resolve(&self, defaults: &ResultsDefaultsCfg) -> ResolvedResultsCfg {
        let format = self.format.unwrap_or(defaults.format);
        let queue_records = self.queue_records.unwrap_or(defaults.queue_records);
        let timeout = self.timeout.unwrap_or(defaults.timeout);
        let max_file_bytes = self.max_file_bytes.unwrap_or(defaults.max_file_bytes);
        let filename_template = self
            .filename_template
            .clone()
            .unwrap_or_else(|| DEFAULT_RESULTS_FILENAME_TEMPLATE.to_string());
        let fsync = self.fsync.unwrap_or(false);
        let is_ws = self.url.as_deref().is_some_and(url_scheme_is_ws);
        let include_partials = self
            .include_partials
            .or(defaults.include_partials)
            .unwrap_or(is_ws);

        let dest = if let Some(dir) = &self.dir {
            ResultsDest::Dir {
                dir: dir.clone(),
                filename_template: filename_template.clone(),
                fsync,
                max_file_bytes,
            }
        } else {
            let url = self.url.clone().unwrap_or_default();
            if is_ws {
                ResultsDest::Ws {
                    url,
                    auth_header: self.auth_header.clone(),
                    timeout,
                }
            } else {
                ResultsDest::Http {
                    url,
                    auth_header: self.auth_header.clone(),
                    timeout,
                }
            }
        };

        ResolvedResultsCfg {
            name: self.name.clone(),
            dest,
            format,
            include_partials,
            queue_records,
            timeout,
            max_file_bytes,
            filename_template,
            fsync,
        }
    }

    fn validate(&self, kind: &str, defaults: &ResultsDefaultsCfg) -> Result<()> {
        if self.name.as_deref().is_some_and(|n| n.trim().is_empty()) {
            bail!("[adapter:{kind}.results].name is set but empty; remove it or give it a value");
        }
        match (&self.dir, &self.url) {
            (Some(dir), None) => {
                if dir.trim().is_empty() {
                    bail!("[adapter:{kind}.results].dir must not be empty");
                }
                if self.auth_header.is_some() {
                    bail!("[adapter:{kind}.results].auth_header only applies with `url`");
                }
                if self
                    .filename_template
                    .as_deref()
                    .is_some_and(|t| t.trim().is_empty())
                {
                    bail!("[adapter:{kind}.results].filename_template must not be empty");
                }
            }
            (None, Some(url)) => {
                let u = reqwest::Url::parse(url)
                    .with_context(|| format!("[adapter:{kind}.results].url {url:?}"))?;
                if !matches!(u.scheme(), "http" | "https" | "ws" | "wss") {
                    bail!(
                        "[adapter:{kind}.results].url must use http, https, ws, or wss, got {url:?}"
                    );
                }
                if self.filename_template.is_some() {
                    bail!("[adapter:{kind}.results].filename_template only applies with `dir`");
                }
                if self.fsync.is_some() {
                    bail!("[adapter:{kind}.results].fsync only applies with `dir`");
                }
                if self.max_file_bytes.is_some() {
                    bail!("[adapter:{kind}.results].max_file_bytes only applies with `dir`");
                }
            }
            _ => bail!("[adapter:{kind}.results] needs exactly one of `dir` and `url`"),
        }
        let queue_records = self.queue_records.unwrap_or(defaults.queue_records);
        if !(1..=MAX_RESULTS_QUEUE).contains(&queue_records) {
            bail!(
                "[adapter:{kind}.results].queue_records must be between 1 and {MAX_RESULTS_QUEUE}, got {queue_records}"
            );
        }
        if self.timeout == Some(Duration::ZERO) {
            bail!("[adapter:{kind}.results].timeout must be greater than zero");
        }
        Ok(())
    }
}

impl AdapterCfg {
    pub fn kind(&self) -> &'static str {
        match self {
            AdapterCfg::File { .. } => "file",
            AdapterCfg::Websocket { .. } => "websocket",
            AdapterCfg::Deepgram { .. } => "deepgram",
            AdapterCfg::OpenaiRealtime { .. } => "openai-realtime",
            AdapterCfg::Segment { .. } => "segment",
            AdapterCfg::GoogleGrpc { .. } => "google-grpc",
        }
    }

    pub fn name(&self) -> Option<&str> {
        match self {
            AdapterCfg::File { name, .. }
            | AdapterCfg::Websocket { name, .. }
            | AdapterCfg::Deepgram { name, .. }
            | AdapterCfg::OpenaiRealtime { name, .. }
            | AdapterCfg::Segment { name, .. }
            | AdapterCfg::GoogleGrpc { name, .. } => name.as_deref(),
        }
    }

    /// This adapter's own overflow policy; overrides `[buffer].overflow` when set.
    pub fn overflow(&self) -> Option<OverflowPolicy> {
        match self {
            AdapterCfg::File { overflow, .. }
            | AdapterCfg::Websocket { overflow, .. }
            | AdapterCfg::Deepgram { overflow, .. }
            | AdapterCfg::OpenaiRealtime { overflow, .. }
            | AdapterCfg::Segment { overflow, .. } => *overflow,
            AdapterCfg::GoogleGrpc { .. } => None,
        }
    }

    pub fn reconnect_cfg(&self) -> Option<&ReconnectCfg> {
        match self {
            AdapterCfg::Websocket { reconnect, .. }
            | AdapterCfg::Deepgram { reconnect, .. }
            | AdapterCfg::OpenaiRealtime { reconnect, .. }
            | AdapterCfg::Segment { reconnect, .. } => Some(reconnect),
            AdapterCfg::File { .. } | AdapterCfg::GoogleGrpc { .. } => None,
        }
    }
}

fn default_filename_template() -> String {
    "{call_id}.wav".into()
}
fn default_deepgram_url() -> String {
    "wss://api.deepgram.com/v1/listen".into()
}
fn default_openai_url() -> String {
    "wss://api.openai.com/v1/realtime".into()
}
/// Whisper transcribes in 30 s windows and does best when it gets a full one; shorter
/// segments cost accuracy at the cuts.
fn default_segment_length() -> Duration {
    Duration::from_secs(30)
}
fn default_segment_timeout() -> Duration {
    Duration::from_secs(30)
}

/// A segment adapter's `length` must lie in this range: at least a second so the
/// downstream isn't flooded with slivers, at most ten minutes because each call holds a
/// whole segment in memory. 10 min of 16 kHz stereo is ~38 MB of PCM; the default
/// `pcm_base64` holds it in `pending` as base64, 4/3 of that (~51 MB). The peak is
/// while a segment is encoded: its PCM and the full base64 body, reserved up front,
/// exist side by side, 7/3 of the PCM (~89 MB per call). A full `current` and an
/// undelivered `pending` never coexist: `write` fails before taking a frame while a
/// segment is still pending.
const SEGMENT_LENGTH_RANGE: std::ops::RangeInclusive<Duration> =
    Duration::from_secs(1)..=Duration::from_secs(600);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentFormat {
    /// The default: a JSON body carrying the segment's metadata and its PCM (signed
    /// 16-bit little-endian) as base64, so that HTTP libraries and packages can decode
    /// the body out of the box. Base64 makes the audio 4/3 the size of the PCM.
    #[default]
    PcmBase64,
    /// The PCM as it arrived, signed 16-bit little-endian, as an
    /// `application/octet-stream` body. The body carries no rate or channel count; the
    /// headers do.
    Pcm,
    /// Lossless, and smaller than WAV, which matters once segments sit in a queue or a
    /// bucket for days. How much smaller depends on the line: digital silence nearly
    /// vanishes, a noisy line compresses far less. Costs some CPU per segment.
    Flac,
    /// The PCM behind a standard WAV header, for downstreams that want a file any
    /// audio tool can open.
    Wav,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileFormat {
    #[default]
    Wav,
    Raw,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconnectCfg {
    #[serde(default = "default_reconnect_initial", with = "serde_duration")]
    pub initial: Duration,
    #[serde(default = "default_reconnect_max", with = "serde_duration")]
    pub max: Duration,
    #[serde(default = "default_reconnect_multiplier")]
    pub multiplier: f64,
    /// Fractional jitter, e.g. 0.2 = ±20%. Mandatory in spirit: prevents thundering herds.
    #[serde(default = "default_reconnect_jitter")]
    pub jitter: f64,
}

impl Default for ReconnectCfg {
    fn default() -> Self {
        Self {
            initial: default_reconnect_initial(),
            max: default_reconnect_max(),
            multiplier: default_reconnect_multiplier(),
            jitter: default_reconnect_jitter(),
        }
    }
}

fn default_reconnect_initial() -> Duration {
    Duration::from_millis(250)
}
fn default_reconnect_max() -> Duration {
    Duration::from_secs(10)
}
fn default_reconnect_multiplier() -> f64 {
    2.0
}
fn default_reconnect_jitter() -> f64 {
    0.2
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsCfg {
    /// Empty string disables the exporter (useful in tests).
    #[serde(default = "default_metrics_listen")]
    pub listen: String,
}

impl Default for MetricsCfg {
    fn default() -> Self {
        Self {
            listen: default_metrics_listen(),
        }
    }
}

fn default_metrics_listen() -> String {
    "127.0.0.1:9090".into()
}

/// Liveness/readiness endpoints (`/healthz`, `/readyz`); see `health.rs`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthCfg {
    /// Empty string disables the endpoints. Loopback by default: that is enough for the
    /// Docker `HEALTHCHECK`, which runs inside the container. Kubernetes probes come from
    /// the node, so a pod needs `0.0.0.0:9091`.
    #[serde(default = "default_health_listen")]
    pub listen: String,
}

impl Default for HealthCfg {
    fn default() -> Self {
        Self {
            listen: default_health_listen(),
        }
    }
}

fn default_health_listen() -> String {
    "127.0.0.1:9091".into()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogCfg {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default)]
    pub format: LogFormat,
}

impl Default for LogCfg {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            format: LogFormat::default(),
        }
    }
}

fn default_log_level() -> String {
    "info".into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// One JSON object per line (production).
    #[default]
    Json,
    /// Human-readable (local dev).
    Pretty,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        let env: HashMap<String, String> = std::env::vars().collect();
        Self::from_toml(&text, &env)
    }

    /// Parse TOML, expand `${VAR}` in string values, apply `DEMARC__SECTION__KEY` overrides.
    pub fn from_toml(text: &str, env: &HashMap<String, String>) -> Result<Self> {
        let mut value: toml::Value = text.parse().context("parsing config TOML")?;
        expand_env_in_value(&mut value, env)?;
        apply_env_overrides(&mut value, env)?;
        let cfg: Config = value.try_into().context("interpreting config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        if self
            .server
            .auth_token
            .as_deref()
            .is_some_and(|t| t.trim().is_empty())
        {
            bail!("[server].auth_token is set but empty; remove it or give it a value");
        }
        crate::access::parse_cidrs(&self.server.allow_cidrs).context("[server].allow_cidrs")?;
        if self.buffer.capacity_frames == 0 {
            bail!("[buffer].capacity_frames must be at least 1");
        }
        if self.buffer.capacity_frames > MAX_CAPACITY_FRAMES {
            bail!(
                "[buffer].capacity_frames must be at most {MAX_CAPACITY_FRAMES}, got {}",
                self.buffer.capacity_frames
            );
        }
        if !(1..=MAX_MESSAGE_BYTES).contains(&self.server.max_message_bytes) {
            bail!(
                "[server].max_message_bytes must be between 1 and {MAX_MESSAGE_BYTES}, got {}",
                self.server.max_message_bytes
            );
        }
        let buffers = self
            .adapters
            .iter()
            .any(|a| a.overflow().unwrap_or(self.buffer.overflow) == OverflowPolicy::Buffer);
        if buffers {
            // Otherwise a message the server accepts could never fit in a `buffer` queue.
            if self.buffer.max_queue_bytes < self.server.max_message_bytes {
                bail!(
                    "[buffer].max_queue_bytes ({}) must be at least [server].max_message_bytes ({})",
                    self.buffer.max_queue_bytes,
                    self.server.max_message_bytes
                );
            }
            if self.buffer.max_total_bytes < self.buffer.max_queue_bytes {
                bail!(
                    "[buffer].max_total_bytes ({}) must be at least [buffer].max_queue_bytes ({})",
                    self.buffer.max_total_bytes,
                    self.buffer.max_queue_bytes
                );
            }
        }
        if self.buffer.max_results_bytes < crate::adapter::results::MAX_RECORD_BYTES {
            bail!(
                "[buffer].max_results_bytes ({}) must be at least {} (one results record)",
                self.buffer.max_results_bytes,
                crate::adapter::results::MAX_RECORD_BYTES
            );
        }
        if !(1..=MAX_RESULTS_QUEUE).contains(&self.results.queue_records) {
            bail!(
                "[results].queue_records must be between 1 and {MAX_RESULTS_QUEUE}, got {}",
                self.results.queue_records
            );
        }
        if self.results.timeout.is_zero() {
            bail!("[results].timeout must be greater than zero");
        }
        // A zero ping interval panics `tokio::time::interval`; zero idle/drain timeouts
        // would end every session immediately.
        for (name, value) in [
            ("ping_interval", self.server.ping_interval),
            ("session_idle_timeout", self.server.session_idle_timeout),
            ("drain_deadline", self.server.drain_deadline),
        ] {
            if value.is_zero() {
                bail!("[server].{name} must be greater than zero");
            }
        }
        // Optional: unset means off, but an explicit zero would end every session at once.
        for (name, value) in [
            ("no_audio_timeout", self.server.no_audio_timeout),
            ("max_session_duration", self.server.max_session_duration),
        ] {
            if value == Some(Duration::ZERO) {
                bail!("[server].{name} must be greater than zero (omit it to disable)");
            }
        }
        if self.adapters.is_empty() {
            bail!(
                "no [[adapter]] configured — demarc with nowhere to deliver audio is pure overhead"
            );
        }
        let mut seen_adapter_names: HashSet<String> = HashSet::new();
        for a in &self.adapters {
            if let Some(name) = a.name() {
                if name.trim().is_empty() {
                    bail!(
                        "[adapter:{}].name is set but empty; remove it or give it a value",
                        a.kind()
                    );
                }
                let norm = normalize_ident(name);
                if !seen_adapter_names.insert(norm) {
                    bail!("duplicate [[adapter]] name {name:?}");
                }
            }
            if let AdapterCfg::GoogleGrpc { .. } = a {
                bail!("the google-grpc adapter is not implemented yet — use file/websocket/deepgram/openai-realtime");
            }
            if let Some(reconnect) = a.reconnect_cfg() {
                validate_reconnect(a.kind(), reconnect)?;
            }
            if let AdapterCfg::Deepgram { results, .. }
            | AdapterCfg::OpenaiRealtime { results, .. } = a
            {
                let mut seen_sink_names: HashSet<String> = HashSet::new();
                for r in results {
                    r.validate(a.kind(), &self.results)?;
                    if let Some(name) = &r.name {
                        let norm = normalize_ident(name);
                        if !seen_sink_names.insert(norm) {
                            bail!("duplicate [adapter:{}.results] name {name:?}", a.kind());
                        }
                    }
                }
            }
            if let AdapterCfg::Segment {
                length, timeout, ..
            } = a
            {
                if !SEGMENT_LENGTH_RANGE.contains(length) {
                    bail!("[adapter:segment].length must be between 1s and 10m, got {length:?}");
                }
                if timeout.is_zero() {
                    bail!("[adapter:segment].timeout must be greater than zero");
                }
            }
        }
        Ok(())
    }
}

/// A malformed `[adapter.reconnect]` (e.g. a negative multiplier) would otherwise only
/// surface as a panic in `Backoff::next_delay` on the first reconnect of a live call.
fn validate_reconnect(kind: &str, r: &ReconnectCfg) -> Result<()> {
    if !r.multiplier.is_finite() || r.multiplier < 1.0 {
        bail!(
            "[adapter:{kind}].reconnect.multiplier must be >= 1.0, got {}",
            r.multiplier
        );
    }
    if !r.jitter.is_finite() || !(0.0..=1.0).contains(&r.jitter) {
        bail!(
            "[adapter:{kind}].reconnect.jitter must be between 0.0 and 1.0, got {}",
            r.jitter
        );
    }
    if r.initial.is_zero() {
        bail!("[adapter:{kind}].reconnect.initial must be greater than zero");
    }
    if r.max < r.initial {
        bail!("[adapter:{kind}].reconnect.max must be >= reconnect.initial");
    }
    Ok(())
}

/// Recursively expand `${VAR}` inside every string value. Missing variables are an error —
/// a half-configured secret should fail at boot, not at the first vendor handshake.
fn expand_env_in_value(value: &mut toml::Value, env: &HashMap<String, String>) -> Result<()> {
    match value {
        toml::Value::String(s) => *s = expand_env(s, env)?,
        toml::Value::Array(items) => {
            for item in items {
                expand_env_in_value(item, env)?;
            }
        }
        toml::Value::Table(table) => {
            for (_, v) in table.iter_mut() {
                expand_env_in_value(v, env)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn expand_env(input: &str, env: &HashMap<String, String>) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            bail!("unterminated ${{...}} in config value: {input:?}");
        };
        let name = &after[..end];
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            bail!("invalid environment variable name in ${{{name}}}");
        }
        match env.get(name) {
            Some(v) => out.push_str(v),
            None => bail!("config references ${{{name}}} but {name} is not set"),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Normalize an adapter or sink identifier for case-insensitive env-var matching
/// (`openai-realtime` ↔ `OPENAI_REALTIME`).
fn normalize_ident(s: &str) -> String {
    s.to_ascii_lowercase().replace('-', "_")
}

/// Bare TOML scalars (ints, finite floats, bools) parse as themselves; anything else
/// (including `"16MiB"` and `"10s"`) stays a string for custom serde deserializers.
fn parse_env_scalar(raw: &str) -> toml::Value {
    if let Ok(n) = raw.parse::<i64>() {
        return toml::Value::Integer(n);
    }
    if let Ok(f) = raw.parse::<f64>() {
        if f.is_finite() {
            return toml::Value::Float(f);
        }
    }
    if let Ok(b) = raw.parse::<bool>() {
        return toml::Value::Boolean(b);
    }
    toml::Value::String(raw.to_string())
}

fn adapter_matches(table: &toml::map::Map<String, toml::Value>, target: &str) -> bool {
    let by_name = table
        .get("name")
        .and_then(toml::Value::as_str)
        .is_some_and(|n| normalize_ident(n) == target);
    let by_type = table
        .get("type")
        .and_then(toml::Value::as_str)
        .is_some_and(|t| normalize_ident(t) == target);
    by_name || by_type
}

fn find_adapter_mut<'a>(
    root: &'a mut toml::map::Map<String, toml::Value>,
    env_key: &str,
    selector: &str,
) -> Result<&'a mut toml::map::Map<String, toml::Value>> {
    let target = normalize_ident(selector);
    let Some(adapters) = root.get_mut("adapter").and_then(toml::Value::as_array_mut) else {
        bail!("override {env_key}: no [[adapter]] matched {selector:?} (no adapters configured)");
    };
    let matches: Vec<usize> = adapters
        .iter()
        .enumerate()
        .filter_map(|(i, v)| {
            v.as_table()
                .filter(|t| adapter_matches(t, &target))
                .map(|_| i)
        })
        .collect();
    match matches.as_slice() {
        [idx] => Ok(adapters[*idx]
            .as_table_mut()
            .expect("matched adapter is a table")),
        [] => bail!(
            "override {env_key}: no [[adapter]] matched {selector:?} (match by adapter `name` or `type`)"
        ),
        many => bail!(
            "override {env_key}: {} [[adapter]] entries matched {selector:?}; set distinct `name = \"...\"` on each adapter and target it by name",
            many.len()
        ),
    }
}

fn results_sink_kind(table: &toml::map::Map<String, toml::Value>) -> Option<&'static str> {
    match (
        table.contains_key("dir"),
        table.get("url").and_then(toml::Value::as_str),
    ) {
        (true, None) => Some("dir"),
        (false, Some(url)) => {
            let lower = url.to_ascii_lowercase();
            if lower.starts_with("ws://") || lower.starts_with("wss://") {
                Some("ws")
            } else if lower.starts_with("http://") || lower.starts_with("https://") {
                Some("http")
            } else {
                None
            }
        }
        _ => None,
    }
}

fn results_sink_matches(table: &toml::map::Map<String, toml::Value>, target: &str) -> bool {
    let by_name = table
        .get("name")
        .and_then(toml::Value::as_str)
        .is_some_and(|n| normalize_ident(n) == target);
    let by_kind = results_sink_kind(table).is_some_and(|k| k == target);
    by_name || by_kind
}

fn find_single_results_sink_mut<'a>(
    adapter: &'a mut toml::map::Map<String, toml::Value>,
    env_key: &str,
    adapter_sel: &str,
) -> Result<&'a mut toml::map::Map<String, toml::Value>> {
    match adapter.get_mut("results") {
        Some(toml::Value::Table(t)) => Ok(t),
        Some(toml::Value::Array(arr)) => match arr.len() {
            0 => bail!(
                "override {env_key}: adapter {adapter_sel:?} has no results sink configured"
            ),
            1 => arr[0].as_table_mut().with_context(|| {
                format!("override {env_key}: adapter {adapter_sel:?} results entry is not a table")
            }),
            n => bail!(
                "override {env_key}: adapter {adapter_sel:?} has {n} results sinks; disambiguate with DEMARC__ADAPTER__<ADAPTER>__RESULTS__<SINK_NAME_OR_KIND>__<KEY> (or set `name = \"...\"` on each sink)"
            ),
        },
        None => bail!(
            "override {env_key}: adapter {adapter_sel:?} has no results sink configured"
        ),
        Some(_) => bail!(
            "override {env_key}: adapter {adapter_sel:?}.results is not a table or array of tables"
        ),
    }
}

fn find_named_results_sink_mut<'a>(
    adapter: &'a mut toml::map::Map<String, toml::Value>,
    env_key: &str,
    adapter_sel: &str,
    sink_sel: &str,
) -> Result<&'a mut toml::map::Map<String, toml::Value>> {
    let target = normalize_ident(sink_sel);
    match adapter.get_mut("results") {
        Some(toml::Value::Table(t)) => {
            if results_sink_matches(t, &target) {
                Ok(t)
            } else {
                bail!(
                    "override {env_key}: no results sink on adapter {adapter_sel:?} matched {sink_sel:?} (match by sink `name` or kind `dir`/`http`/`ws`)"
                );
            }
        }
        Some(toml::Value::Array(arr)) => {
            let matches: Vec<usize> = arr
                .iter()
                .enumerate()
                .filter_map(|(i, v)| {
                    v.as_table()
                        .filter(|t| results_sink_matches(t, &target))
                        .map(|_| i)
                })
                .collect();
            match matches.as_slice() {
                [idx] => Ok(arr[*idx]
                    .as_table_mut()
                    .expect("matched results sink is a table")),
                [] => bail!(
                    "override {env_key}: no results sink on adapter {adapter_sel:?} matched {sink_sel:?} (match by sink `name` or kind `dir`/`http`/`ws`)"
                ),
                many => bail!(
                    "override {env_key}: {} results sinks on adapter {adapter_sel:?} matched {sink_sel:?}; set distinct `name = \"...\"` on each sink and target it by name",
                    many.len()
                ),
            }
        }
        None => bail!("override {env_key}: adapter {adapter_sel:?} has no results sink configured"),
        Some(_) => bail!(
            "override {env_key}: adapter {adapter_sel:?}.results is not a table or array of tables"
        ),
    }
}

/// Apply `DEMARC__...` environment overrides:
/// - `DEMARC__<SECTION>__<KEY>` for top-level tables (`server`, `buffer`, `results`,
///   `metrics`, `health`, `log`)
/// - `DEMARC__ADAPTER__<ADAPTER_NAME_OR_TYPE>__<KEY>`
/// - `DEMARC__ADAPTER__<ADAPTER_NAME_OR_TYPE>__RESULTS__<KEY>` (when the adapter has 1 sink)
/// - `DEMARC__ADAPTER__<ADAPTER_NAME_OR_TYPE>__RESULTS__<SINK_NAME_OR_KIND>__<KEY>`
fn apply_env_overrides(value: &mut toml::Value, env: &HashMap<String, String>) -> Result<()> {
    let Some(root) = value.as_table_mut() else {
        return Ok(());
    };
    let mut keys: Vec<&String> = env.keys().filter(|k| k.starts_with("DEMARC__")).collect();
    keys.sort();
    for key in keys {
        let raw = &env[key];
        let rest = key.strip_prefix("DEMARC__").expect("filtered above");
        let parts: Vec<&str> = rest.split("__").collect();
        if parts.iter().any(|p| p.is_empty()) {
            bail!("bad override {key}: empty segment in override key");
        }
        match parts.as_slice() {
            [section, field] => {
                let (section, field) = (section.to_lowercase(), field.to_lowercase());
                let table = root
                    .entry(section.clone())
                    .or_insert_with(|| toml::Value::Table(Default::default()));
                let Some(table) = table.as_table_mut() else {
                    bail!("override {key} targets [{section}], which is not a table");
                };
                table.insert(field, parse_env_scalar(raw));
            }
            [first, adapter_sel, field] if first.eq_ignore_ascii_case("adapter") => {
                let adapter = find_adapter_mut(root, key, adapter_sel)?;
                adapter.insert(field.to_lowercase(), parse_env_scalar(raw));
            }
            [first, adapter_sel, sub, field]
                if first.eq_ignore_ascii_case("adapter") && sub.eq_ignore_ascii_case("results") =>
            {
                let adapter = find_adapter_mut(root, key, adapter_sel)?;
                let sink = find_single_results_sink_mut(adapter, key, adapter_sel)?;
                sink.insert(field.to_lowercase(), parse_env_scalar(raw));
            }
            [first, adapter_sel, sub, sink_sel, field]
                if first.eq_ignore_ascii_case("adapter") && sub.eq_ignore_ascii_case("results") =>
            {
                let adapter = find_adapter_mut(root, key, adapter_sel)?;
                let sink = find_named_results_sink_mut(adapter, key, adapter_sel, sink_sel)?;
                sink.insert(field.to_lowercase(), parse_env_scalar(raw));
            }
            _ => bail!(
                "bad override {key}: expected DEMARC__SECTION__KEY, DEMARC__ADAPTER__<NAME_OR_TYPE>__<KEY>, DEMARC__ADAPTER__<NAME_OR_TYPE>__RESULTS__<KEY>, or DEMARC__ADAPTER__<NAME_OR_TYPE>__RESULTS__<SINK>__<KEY>"
            ),
        }
    }
    Ok(())
}

pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(|| format!("duration {s:?} is missing a unit (ms/s/m/h)"))?;
    let (num, unit) = s.split_at(split);
    let num: f64 = num
        .parse()
        .map_err(|_| format!("bad duration number in {s:?}"))?;
    let secs = match unit {
        "ms" => num / 1000.0,
        "s" => num,
        "m" => num * 60.0,
        "h" => num * 3600.0,
        other => return Err(format!("unknown duration unit {other:?} in {s:?}")),
    };
    // Duration::from_secs_f64 panics on a value that doesn't fit; reject anything
    // absurd (a fat-fingered or hostile config value) as a clean parse error instead.
    // 10 years is comfortably past any real use here and comfortably below the panic
    // boundary, so this check doesn't depend on float-precision edge cases near it.
    const MAX_DURATION_SECS: f64 = 315_360_000.0; // 10 years
    if !secs.is_finite() || !(0.0..=MAX_DURATION_SECS).contains(&secs) {
        return Err(format!("duration {s:?} out of range (max ~10 years)"));
    }
    Ok(Duration::from_secs_f64(secs))
}

/// A byte count: a bare integer, or a string with a unit (`B`, `KiB`, `MiB`, `GiB`, or the
/// decimal `KB`, `MB`, `GB`), e.g. `"64KiB"`.
pub fn parse_bytes(s: &str) -> Result<usize, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let num: usize = num
        .parse()
        .map_err(|_| format!("bad byte count in {s:?}"))?;
    let scale = match unit.trim() {
        "" | "B" => 1,
        "KiB" => KIB,
        "MiB" => MIB,
        "GiB" => GIB,
        "KB" => 1_000,
        "MB" => 1_000_000,
        "GB" => 1_000_000_000,
        other => {
            return Err(format!(
                "unknown byte unit {other:?} in {s:?} (B/KiB/MiB/GiB/KB/MB/GB)"
            ))
        }
    };
    num.checked_mul(scale)
        .ok_or_else(|| format!("byte count {s:?} out of range"))
}

mod serde_bytes {
    use super::parse_bytes;
    use serde::{Deserialize, Deserializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Int(u64),
        Str(String),
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
        match Raw::deserialize(d)? {
            Raw::Int(n) => usize::try_from(n).map_err(serde::de::Error::custom),
            Raw::Str(s) => parse_bytes(&s).map_err(serde::de::Error::custom),
        }
    }
}

mod serde_opt_bytes {
    use super::parse_bytes;
    use serde::{Deserialize, Deserializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Int(u64),
        Str(String),
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<usize>, D::Error> {
        match Option::<Raw>::deserialize(d)? {
            Some(Raw::Int(n)) => usize::try_from(n)
                .map(Some)
                .map_err(serde::de::Error::custom),
            Some(Raw::Str(s)) => parse_bytes(&s).map(Some).map_err(serde::de::Error::custom),
            None => Ok(None),
        }
    }
}

/// Accept either a single TOML table (`[adapter.results]`) or an array of tables
/// (`[[adapter.results]]`) while preserving exact serde field errors.
fn deserialize_one_or_many<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct OneOrManyVisitor<T>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for OneOrManyVisitor<T> {
        type Value = Vec<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a table or array of tables")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            let mut items = Vec::new();
            while let Some(item) = seq.next_element()? {
                items.push(item);
            }
            Ok(items)
        }

        fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            let item = T::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
            Ok(vec![item])
        }
    }

    deserializer.deserialize_any(OneOrManyVisitor(std::marker::PhantomData))
}

mod serde_duration {
    use super::parse_duration;
    use serde::{Deserialize, Deserializer};
    use std::time::Duration;

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(d)?;
        parse_duration(&s).map_err(serde::de::Error::custom)
    }
}

mod serde_opt_duration {
    use super::parse_duration;
    use serde::{Deserialize, Deserializer};
    use std::time::Duration;

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
        match Option::<String>::deserialize(d)? {
            Some(s) => parse_duration(&s)
                .map(Some)
                .map_err(serde::de::Error::custom),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn parses_the_example_config() {
        let text =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/config.example.toml"))
                .unwrap();
        let cfg = Config::from_toml(&text, &env(&[])).unwrap();
        assert_eq!(cfg.server.listen, "127.0.0.1:8080");
        assert_eq!(cfg.server.path, "/audio");
        assert_eq!(cfg.server.max_sessions, 2000);
        assert_eq!(cfg.server.ping_interval, Duration::from_secs(10));
        assert_eq!(cfg.buffer.capacity_frames, 250);
        assert_eq!(cfg.buffer.overflow, OverflowPolicy::DropOldest);
        assert_eq!(cfg.server.max_message_bytes, 64 * 1024);
        assert_eq!(cfg.buffer.max_queue_bytes, 4 * 1024 * 1024);
        assert_eq!(cfg.buffer.max_total_bytes, 512 * 1024 * 1024);
        assert_eq!(cfg.adapters.len(), 1);
        assert_eq!(cfg.adapters[0].overflow(), None);
        assert_eq!(cfg.adapters[0].kind(), "file");
    }

    #[test]
    fn expands_env_vars_in_strings() {
        let text = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "${DG_KEY}"
        "#;
        let cfg = Config::from_toml(text, &env(&[("DG_KEY", "sekrit")])).unwrap();
        let AdapterCfg::Deepgram { api_key, url, .. } = &cfg.adapters[0] else {
            panic!("wrong adapter");
        };
        assert_eq!(api_key, "sekrit");
        assert_eq!(url, "wss://api.deepgram.com/v1/listen");
    }

    #[test]
    fn missing_env_var_fails_at_load() {
        let text = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "${DEMARC_TEST_NO_SUCH_VAR}"
        "#;
        let err = Config::from_toml(text, &env(&[])).unwrap_err().to_string();
        assert!(err.contains("DEMARC_TEST_NO_SUCH_VAR"), "{err}");
    }

    #[test]
    fn env_overrides_take_precedence() {
        let text = r#"
            [server]
            listen = "0.0.0.0:8080"
            [buffer]
            overflow = "drop_oldest"
            [[adapter]]
            type = "file"
            dir = "/tmp/x"
        "#;
        let vars = env(&[
            ("DEMARC__SERVER__LISTEN", "127.0.0.1:9999"),
            ("DEMARC__BUFFER__OVERFLOW", "buffer"),
            ("DEMARC__SERVER__MAX_MESSAGE_BYTES", "2MiB"),
            ("DEMARC__BUFFER__MAX_QUEUE_BYTES", "4194304"),
            ("DEMARC__SERVER__MAX_SESSIONS", "5"),
        ]);
        let cfg = Config::from_toml(text, &vars).unwrap();
        assert_eq!(cfg.server.listen, "127.0.0.1:9999");
        assert_eq!(cfg.buffer.overflow, OverflowPolicy::Buffer);
        assert_eq!(cfg.server.max_sessions, 5);
        assert_eq!(cfg.server.max_message_bytes, 2 * 1024 * 1024);
        assert_eq!(cfg.buffer.max_queue_bytes, 4 * 1024 * 1024);
    }

    #[test]
    fn the_renamed_openai_model_key_is_a_boot_error() {
        let old = "[[adapter]]\ntype = \"openai-realtime\"\napi_key = \"k\"\nmodel = \"gpt-4o-realtime-preview\"\n";
        let err = format!("{:#}", Config::from_toml(old, &env(&[])).unwrap_err());
        assert!(err.contains("model"), "{err}");
        let new = "[[adapter]]\ntype = \"openai-realtime\"\napi_key = \"k\"\ntranscription_model = \"gpt-transcribe\"\n";
        Config::from_toml(new, &env(&[])).unwrap();
    }

    #[test]
    fn no_adapters_is_a_boot_error() {
        let err = Config::from_toml("[server]", &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("adapter"), "{err}");
    }

    #[test]
    fn google_grpc_is_an_explicit_not_yet() {
        let text = r#"
            [[adapter]]
            type = "google-grpc"
            language = "en-US"
        "#;
        let err = Config::from_toml(text, &env(&[])).unwrap_err().to_string();
        assert!(err.contains("not implemented"), "{err}");
    }

    const ONE_FILE_ADAPTER: &str = r#"
        [[adapter]]
        type = "file"
        dir = "/tmp/x"
    "#;

    #[test]
    fn zero_server_durations_are_boot_errors() {
        for key in [
            "ping_interval",
            "session_idle_timeout",
            "drain_deadline",
            "no_audio_timeout",
            "max_session_duration",
        ] {
            let text = format!("[server]\n{key} = \"0s\"\n{ONE_FILE_ADAPTER}");
            let err = Config::from_toml(&text, &env(&[])).unwrap_err().to_string();
            assert!(err.contains(key), "{key}: {err}");
        }
    }

    #[test]
    fn capacity_frames_is_bounded() {
        let ok = format!("[buffer]\ncapacity_frames = {MAX_CAPACITY_FRAMES}\n{ONE_FILE_ADAPTER}");
        assert!(Config::from_toml(&ok, &env(&[])).is_ok());

        let too_big = format!(
            "[buffer]\ncapacity_frames = {}\n{ONE_FILE_ADAPTER}",
            MAX_CAPACITY_FRAMES + 1
        );
        let err = Config::from_toml(&too_big, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("capacity_frames"), "{err}");
    }

    #[test]
    fn log_format_parses_and_a_typo_is_a_boot_error() {
        let pretty = format!("[log]\nformat = \"pretty\"\n{ONE_FILE_ADAPTER}");
        let cfg = Config::from_toml(&pretty, &env(&[])).unwrap();
        assert_eq!(cfg.log.format, LogFormat::Pretty);
        let default = Config::from_toml(ONE_FILE_ADAPTER, &env(&[])).unwrap();
        assert_eq!(default.log.format, LogFormat::Json);

        let typo = format!("[log]\nformat = \"text\"\n{ONE_FILE_ADAPTER}");
        let err = format!("{:#}", Config::from_toml(&typo, &env(&[])).unwrap_err());
        assert!(err.contains("text"), "{err}");
    }

    #[test]
    fn byte_sizes_parse_with_and_without_units() {
        assert_eq!(parse_bytes("65536").unwrap(), 65536);
        assert_eq!(parse_bytes("64KiB").unwrap(), 64 * 1024);
        assert_eq!(parse_bytes("2 MiB").unwrap(), 2 * 1024 * 1024);
        assert_eq!(parse_bytes("1GiB").unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_bytes("64KB").unwrap(), 64_000);
        assert!(parse_bytes("64kb").is_err());
        assert!(parse_bytes("lots").is_err());
        assert!(parse_bytes("-1").is_err());
        assert!(parse_bytes(&format!("{}GiB", usize::MAX)).is_err());

        let text = format!("[server]\nmax_message_bytes = \"2MiB\"\n{ONE_FILE_ADAPTER}");
        let cfg = Config::from_toml(&text, &env(&[])).unwrap();
        assert_eq!(cfg.server.max_message_bytes, 2 * 1024 * 1024);
        let text = format!("[server]\nmax_message_bytes = 131072\n{ONE_FILE_ADAPTER}");
        let cfg = Config::from_toml(&text, &env(&[])).unwrap();
        assert_eq!(cfg.server.max_message_bytes, 128 * 1024);
    }

    #[test]
    fn max_message_bytes_is_bounded() {
        for bad in ["0", "\"65MiB\""] {
            let text = format!("[server]\nmax_message_bytes = {bad}\n{ONE_FILE_ADAPTER}");
            let err = Config::from_toml(&text, &env(&[])).unwrap_err().to_string();
            assert!(err.contains("max_message_bytes"), "{bad}: {err}");
        }
    }

    #[test]
    fn buffer_limits_must_fit_the_largest_message_only_when_buffer_is_used() {
        let tight =
            "[server]\nmax_message_bytes = \"8MiB\"\n[buffer]\nmax_queue_bytes = \"4MiB\"\n";
        // No `buffer` adapter: the queue limits are unused, so they can't conflict.
        assert!(Config::from_toml(&format!("{tight}{ONE_FILE_ADAPTER}"), &env(&[])).is_ok());

        let buffered = format!("{tight}{ONE_FILE_ADAPTER}overflow = \"buffer\"\n");
        let err = Config::from_toml(&buffered, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("max_queue_bytes"), "{err}");

        let total = format!(
            "[buffer]\noverflow = \"buffer\"\nmax_queue_bytes = \"4MiB\"\nmax_total_bytes = \"1MiB\"\n{ONE_FILE_ADAPTER}"
        );
        let err = Config::from_toml(&total, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("max_total_bytes"), "{err}");
    }

    #[test]
    fn the_removed_block_policy_is_a_boot_error() {
        let text = format!("[buffer]\noverflow = \"block\"\n{ONE_FILE_ADAPTER}");
        let err = format!("{:#}", Config::from_toml(&text, &env(&[])).unwrap_err());
        assert!(err.contains("block"), "{err}");
    }

    #[test]
    fn segment_adapter_defaults_to_30s_pcm_base64() {
        let cfg = Config::from_toml(
            "[[adapter]]\ntype = \"segment\"\nurl = \"https://ingest.example.com/s\"",
            &env(&[]),
        )
        .unwrap();
        let AdapterCfg::Segment {
            length,
            format,
            timeout,
            ..
        } = &cfg.adapters[0]
        else {
            panic!("expected a segment adapter");
        };
        assert_eq!(*length, Duration::from_secs(30));
        assert_eq!(*format, SegmentFormat::PcmBase64);
        assert_eq!(*timeout, Duration::from_secs(30));
        assert_eq!(cfg.adapters[0].kind(), "segment");
    }

    #[test]
    fn every_segment_format_parses_and_a_typo_is_a_boot_error() {
        let with_format = |name: &str| {
            format!("[[adapter]]\ntype = \"segment\"\nurl = \"http://x/s\"\nformat = \"{name}\"")
        };
        for (name, want) in [
            ("pcm_base64", SegmentFormat::PcmBase64),
            ("pcm", SegmentFormat::Pcm),
            ("flac", SegmentFormat::Flac),
            ("wav", SegmentFormat::Wav),
        ] {
            let cfg = Config::from_toml(&with_format(name), &env(&[])).unwrap();
            let AdapterCfg::Segment { format, .. } = &cfg.adapters[0] else {
                panic!("expected a segment adapter");
            };
            assert_eq!(*format, want, "{name}");
        }

        let err = format!(
            "{:#}",
            Config::from_toml(&with_format("mp3"), &env(&[])).unwrap_err()
        );
        assert!(err.contains("mp3"), "names the bad value: {err}");
        assert!(err.contains("pcm_base64"), "lists the valid ones: {err}");
    }

    #[test]
    fn segment_length_and_timeout_are_range_checked() {
        for (field, bad) in [("length", "500ms"), ("length", "11m"), ("timeout", "0s")] {
            let text = format!(
                "[[adapter]]\ntype = \"segment\"\nurl = \"http://x/s\"\n{field} = \"{bad}\""
            );
            let err = Config::from_toml(&text, &env(&[])).unwrap_err().to_string();
            assert!(err.contains(field), "{field} = {bad}: {err}");
        }
    }

    #[test]
    fn per_adapter_overflow_is_optional_and_overrides_the_global_policy() {
        let text = r#"
            [buffer]
            overflow = "drop_oldest"
            [[adapter]]
            type = "file"
            dir = "/tmp/x"
            overflow = "buffer"
            [[adapter]]
            type = "websocket"
            url = "wss://example.com/ingest"
            [[adapter]]
            type = "deepgram"
            api_key = "k"
            overflow = "drop_oldest"
            [[adapter]]
            type = "openai-realtime"
            api_key = "k"
            overflow = "buffer"
        "#;
        let cfg = Config::from_toml(text, &env(&[])).unwrap();
        let overflows: Vec<_> = cfg.adapters.iter().map(AdapterCfg::overflow).collect();
        assert_eq!(
            overflows,
            [
                Some(OverflowPolicy::Buffer),
                None,
                Some(OverflowPolicy::DropOldest),
                Some(OverflowPolicy::Buffer),
            ]
        );

        let bad = r#"
            [[adapter]]
            type = "file"
            dir = "/tmp/x"
            overflow = "sometimes"
        "#;
        assert!(Config::from_toml(bad, &env(&[])).is_err());
    }

    #[test]
    fn results_sink_needs_exactly_one_destination_and_rejects_legacy_file() {
        let cfg = |results: &str| {
            format!(
                "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n[adapter.results]\n{results}\n"
            )
        };
        let ok = Config::from_toml(&cfg(r#"dir = "/tmp/results""#), &env(&[])).unwrap();
        let AdapterCfg::Deepgram { results, .. } = &ok.adapters[0] else {
            panic!("expected deepgram");
        };
        assert_eq!(results.len(), 1);
        let resolved = results[0].resolve(&ok.results);
        assert_eq!(resolved.queue_records, 64);
        assert_eq!(resolved.timeout, Duration::from_secs(5));
        assert_eq!(resolved.format, ResultsFormat::Normalized);
        assert!(!resolved.include_partials);
        assert_eq!(resolved.max_file_bytes, 16 * 1024 * 1024);
        assert_eq!(resolved.filename_template, "{call_id}.ndjson");
        assert!(!resolved.fsync);

        // All four valid URL schemes are accepted.
        for url in ["http://h/x", "https://h/x", "ws://h/x", "wss://h/x"] {
            assert!(
                Config::from_toml(&cfg(&format!("url = \"{url}\"")), &env(&[])).is_ok(),
                "expected {url} to be accepted"
            );
        }

        // Legacy `file` field is rejected as an unknown field (both single and array form).
        let legacy = format!(
            "{:#}",
            Config::from_toml(&cfg(r#"file = "/tmp/r.ndjson""#), &env(&[])).unwrap_err()
        );
        assert!(legacy.contains("file"), "{legacy}");
        let legacy_arr = format!(
            "{:#}",
            Config::from_toml(
                "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n[[adapter.results]]\nfile = \"/tmp/r.ndjson\"\n",
                &env(&[]),
            )
            .unwrap_err()
        );
        assert!(legacy_arr.contains("file"), "{legacy_arr}");

        // Missing or both destinations.
        assert!(Config::from_toml(&cfg(""), &env(&[])).is_err());
        let both = cfg("dir = \"/tmp/r\"\nurl = \"http://h/x\"");
        assert!(Config::from_toml(&both, &env(&[])).is_err());

        // Empty dir or filename_template.
        assert!(Config::from_toml(&cfg(r#"dir = "   ""#), &env(&[])).is_err());
        assert!(Config::from_toml(
            &cfg("dir = \"/tmp/r\"\nfilename_template = \"\""),
            &env(&[])
        )
        .is_err());

        // Bad URL schemes.
        for bad_url in ["ftp://h/x", "file:///tmp/x", "not-a-url"] {
            assert!(
                Config::from_toml(&cfg(&format!("url = \"{bad_url}\"")), &env(&[])).is_err(),
                "expected {bad_url} to fail"
            );
        }

        // auth_header only valid with url.
        let header_on_dir = cfg("dir = \"/tmp/r\"\nauth_header = \"Authorization: Bearer k\"");
        let err = Config::from_toml(&header_on_dir, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("auth_header"), "{err}");

        // dir-only fields rejected on both http and ws url sinks.
        for url in ["http://h/x", "ws://h/x"] {
            for field_line in [
                r#"filename_template = "{call_id}.ndjson""#,
                "fsync = true",
                r#"max_file_bytes = "8MiB""#,
            ] {
                let text = cfg(&format!("url = \"{url}\"\n{field_line}"));
                assert!(
                    Config::from_toml(&text, &env(&[])).is_err(),
                    "{url} with {field_line} should fail"
                );
            }
        }

        // queue_records bounds and zero timeout.
        assert!(Config::from_toml(&cfg("dir = \"/tmp/r\"\nqueue_records = 0"), &env(&[])).is_err());
        assert!(Config::from_toml(
            &cfg(&format!(
                "dir = \"/tmp/r\"\nqueue_records = {}",
                MAX_RESULTS_QUEUE + 1
            )),
            &env(&[])
        )
        .is_err());
        assert!(
            Config::from_toml(&cfg("url = \"http://h/x\"\ntimeout = \"0s\""), &env(&[])).is_err()
        );
    }

    #[test]
    fn results_defaults_and_precedence_and_transport_aware_partials() {
        // Built-in defaults + transport-aware include_partials.
        let text = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "k"
            [[adapter.results]]
            dir = "/tmp/out"
            [[adapter.results]]
            url = "https://example.com/hook"
            [[adapter.results]]
            url = "wss://example.com/stream"
        "#;
        let cfg = Config::from_toml(text, &env(&[])).unwrap();
        assert_eq!(cfg.results.format, ResultsFormat::Normalized);
        assert_eq!(cfg.results.include_partials, None);
        assert_eq!(cfg.results.max_file_bytes, 16 * 1024 * 1024);
        assert_eq!(cfg.results.queue_records, 64);
        assert_eq!(cfg.results.timeout, Duration::from_secs(5));

        let AdapterCfg::Deepgram { results, .. } = &cfg.adapters[0] else {
            panic!("expected deepgram");
        };
        assert_eq!(results.len(), 3);
        let dir_r = results[0].resolve(&cfg.results);
        let http_r = results[1].resolve(&cfg.results);
        let ws_r = results[2].resolve(&cfg.results);
        assert!(!dir_r.include_partials, "dir defaults to finals only");
        assert!(!http_r.include_partials, "http defaults to finals only");
        assert!(ws_r.include_partials, "ws defaults to partials included");
        assert!(matches!(dir_r.dest, ResultsDest::Dir { .. }));
        assert!(matches!(http_r.dest, ResultsDest::Http { .. }));
        assert!(matches!(ws_r.dest, ResultsDest::Ws { .. }));

        // Top-level [results] overrides built-ins; per-sink overrides [results].
        let layered = r#"
            [results]
            format = "raw"
            include_partials = true
            max_file_bytes = "32MiB"
            queue_records = 128
            timeout = "12s"

            [[adapter]]
            type = "deepgram"
            api_key = "k"
            [[adapter.results]]
            name = "inherited"
            dir = "/tmp/a"
            [[adapter.results]]
            name = "overridden"
            dir = "/tmp/b"
            format = "normalized"
            include_partials = false
            max_file_bytes = 0
            queue_records = 16
            timeout = "2s"
            filename_template = "{recording_id}.ndjson"
            fsync = true
            [[adapter.results]]
            name = "ws-no-partials"
            url = "ws://127.0.0.1:9000/res"
            include_partials = false
        "#;
        let cfg = Config::from_toml(layered, &env(&[])).unwrap();
        let AdapterCfg::Deepgram { results, .. } = &cfg.adapters[0] else {
            panic!("expected deepgram");
        };
        let r0 = results[0].resolve(&cfg.results);
        assert_eq!(r0.format, ResultsFormat::Raw);
        assert!(r0.include_partials);
        assert_eq!(r0.max_file_bytes, 32 * 1024 * 1024);
        assert_eq!(r0.queue_records, 128);
        assert_eq!(r0.timeout, Duration::from_secs(12));
        assert_eq!(r0.filename_template, "{call_id}.ndjson");
        assert!(!r0.fsync);

        let r1 = results[1].resolve(&cfg.results);
        assert_eq!(r1.format, ResultsFormat::Normalized);
        assert!(!r1.include_partials);
        assert_eq!(r1.max_file_bytes, 0);
        assert_eq!(r1.queue_records, 16);
        assert_eq!(r1.timeout, Duration::from_secs(2));
        assert_eq!(r1.filename_template, "{recording_id}.ndjson");
        assert!(r1.fsync);
        assert_eq!(
            r1.dest,
            ResultsDest::Dir {
                dir: "/tmp/b".into(),
                filename_template: "{recording_id}.ndjson".into(),
                fsync: true,
                max_file_bytes: 0,
            }
        );

        let r2 = results[2].resolve(&cfg.results);
        assert!(
            !r2.include_partials,
            "per-sink false overrides [results] and ws default"
        );
    }

    #[test]
    fn top_level_results_env_overrides_and_validation() {
        let base = "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n[adapter.results]\ndir = \"/tmp/out\"\n";
        let vars = env(&[
            ("DEMARC__RESULTS__FORMAT", "raw"),
            ("DEMARC__RESULTS__INCLUDE_PARTIALS", "true"),
            ("DEMARC__RESULTS__MAX_FILE_BYTES", "8MiB"),
            ("DEMARC__RESULTS__QUEUE_RECORDS", "256"),
            ("DEMARC__RESULTS__TIMEOUT", "15s"),
        ]);
        let cfg = Config::from_toml(base, &vars).unwrap();
        assert_eq!(cfg.results.format, ResultsFormat::Raw);
        assert_eq!(cfg.results.include_partials, Some(true));
        assert_eq!(cfg.results.max_file_bytes, 8 * 1024 * 1024);
        assert_eq!(cfg.results.queue_records, 256);
        assert_eq!(cfg.results.timeout, Duration::from_secs(15));

        let bad_q = env(&[("DEMARC__RESULTS__QUEUE_RECORDS", "0")]);
        assert!(Config::from_toml(base, &bad_q)
            .unwrap_err()
            .to_string()
            .contains("queue_records"));

        let bad_t = env(&[("DEMARC__RESULTS__TIMEOUT", "0s")]);
        assert!(Config::from_toml(base, &bad_t)
            .unwrap_err()
            .to_string()
            .contains("timeout"));
    }

    #[test]
    fn named_env_overrides_target_adapters_and_results_sinks() {
        let text = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "old-dg"
            [[adapter.results]]
            dir = "/tmp/old"
            [[adapter.results]]
            url = "http://old.example/hook"
            [[adapter.results]]
            name = "live-feed"
            url = "ws://old.example/ws"

            [[adapter]]
            type = "openai-realtime"
            api_key = "old-oai"
            [adapter.results]
            url = "https://old.example/oai"
        "#;
        let vars = env(&[
            ("DEMARC__ADAPTER__DEEPGRAM__API_KEY", "new-dg"),
            (
                "DEMARC__ADAPTER__DEEPGRAM__RESULTS__DIR__DIR",
                "/var/lib/demarc/res",
            ),
            (
                "DEMARC__ADAPTER__DEEPGRAM__RESULTS__DIR__MAX_FILE_BYTES",
                "24MiB",
            ),
            ("DEMARC__ADAPTER__DEEPGRAM__RESULTS__DIR__FSYNC", "true"),
            ("DEMARC__ADAPTER__DEEPGRAM__RESULTS__HTTP__FORMAT", "raw"),
            ("DEMARC__ADAPTER__DEEPGRAM__RESULTS__HTTP__TIMEOUT", "10s"),
            (
                "DEMARC__ADAPTER__DEEPGRAM__RESULTS__LIVE_FEED__INCLUDE_PARTIALS",
                "false",
            ),
            (
                "DEMARC__ADAPTER__DEEPGRAM__RESULTS__LIVE_FEED__URL",
                "wss://new.example/ws",
            ),
            (
                "DEMARC__ADAPTER__OPENAI_REALTIME__TRANSCRIPTION_MODEL",
                "gpt-4o-transcribe",
            ),
            (
                "DEMARC__ADAPTER__OPENAI_REALTIME__RESULTS__URL",
                "https://new.example/oai",
            ),
            (
                "DEMARC__ADAPTER__OPENAI_REALTIME__RESULTS__INCLUDE_PARTIALS",
                "true",
            ),
        ]);
        let cfg = Config::from_toml(text, &vars).unwrap();

        let AdapterCfg::Deepgram {
            api_key, results, ..
        } = &cfg.adapters[0]
        else {
            panic!("expected deepgram");
        };
        assert_eq!(api_key, "new-dg");
        let dir_r = results[0].resolve(&cfg.results);
        assert_eq!(
            dir_r.dest,
            ResultsDest::Dir {
                dir: "/var/lib/demarc/res".into(),
                filename_template: "{call_id}.ndjson".into(),
                fsync: true,
                max_file_bytes: 24 * 1024 * 1024,
            }
        );
        let http_r = results[1].resolve(&cfg.results);
        assert_eq!(http_r.format, ResultsFormat::Raw);
        assert_eq!(http_r.timeout, Duration::from_secs(10));
        let ws_r = results[2].resolve(&cfg.results);
        assert!(!ws_r.include_partials);
        assert_eq!(
            ws_r.dest,
            ResultsDest::Ws {
                url: "wss://new.example/ws".into(),
                auth_header: None,
                timeout: Duration::from_secs(5),
            }
        );

        let AdapterCfg::OpenaiRealtime {
            transcription_model,
            results: oai_results,
            ..
        } = &cfg.adapters[1]
        else {
            panic!("expected openai-realtime");
        };
        assert_eq!(transcription_model.as_deref(), Some("gpt-4o-transcribe"));
        let oai_r = oai_results[0].resolve(&cfg.results);
        assert!(oai_r.include_partials);
        assert_eq!(
            oai_r.dest,
            ResultsDest::Http {
                url: "https://new.example/oai".into(),
                auth_header: None,
                timeout: Duration::from_secs(5),
            }
        );
    }

    #[test]
    fn single_sink_shorthand_works_for_one_element_array_and_named_adapters() {
        let text = r#"
            [[adapter]]
            type = "deepgram"
            name = "dg-primary"
            api_key = "k1"
            [[adapter.results]]
            dir = "/tmp/p"

            [[adapter]]
            type = "deepgram"
            name = "dg-backup"
            api_key = "k2"
            [adapter.results]
            url = "ws://127.0.0.1:9001/b"
        "#;
        let vars = env(&[
            ("DEMARC__ADAPTER__DG_PRIMARY__RESULTS__DIR", "/tmp/p2"),
            (
                "DEMARC__ADAPTER__DG_PRIMARY__RESULTS__MAX_FILE_BYTES",
                "4MiB",
            ),
            (
                "DEMARC__ADAPTER__DG_BACKUP__RESULTS__INCLUDE_PARTIALS",
                "false",
            ),
        ]);
        let cfg = Config::from_toml(text, &vars).unwrap();
        let AdapterCfg::Deepgram { results: r0, .. } = &cfg.adapters[0] else {
            panic!("expected deepgram");
        };
        assert_eq!(r0[0].dir.as_deref(), Some("/tmp/p2"));
        assert_eq!(r0[0].max_file_bytes, Some(4 * 1024 * 1024));

        let AdapterCfg::Deepgram { results: r1, .. } = &cfg.adapters[1] else {
            panic!("expected deepgram");
        };
        assert!(!r1[0].resolve(&cfg.results).include_partials);
    }

    #[test]
    fn ambiguous_or_missing_env_overrides_and_duplicate_names_fail_loudly() {
        // Missing adapter match.
        let one_dg = "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n[adapter.results]\ndir = \"/tmp/x\"\n";
        let err = Config::from_toml(
            one_dg,
            &env(&[("DEMARC__ADAPTER__OPENAI_REALTIME__API_KEY", "x")]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("no [[adapter]] matched"), "{err}");

        // Ambiguous adapter match (>1 deepgram).
        let two_dg = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "k1"
            [[adapter]]
            type = "deepgram"
            api_key = "k2"
        "#;
        let err = Config::from_toml(two_dg, &env(&[("DEMARC__ADAPTER__DEEPGRAM__API_KEY", "x")]))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("2 [[adapter]]") && err.contains("name"),
            "{err}"
        );

        // Shorthand on adapter with 0 sinks.
        let no_sink = "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n";
        let err = Config::from_toml(
            no_sink,
            &env(&[("DEMARC__ADAPTER__DEEPGRAM__RESULTS__FORMAT", "raw")]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("no results sink"), "{err}");

        // Shorthand on adapter with >1 sinks.
        let two_sinks = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "k"
            [[adapter.results]]
            url = "http://a.example/1"
            [[adapter.results]]
            url = "http://b.example/2"
        "#;
        let err = Config::from_toml(
            two_sinks,
            &env(&[("DEMARC__ADAPTER__DEEPGRAM__RESULTS__TIMEOUT", "10s")]),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("2 results sinks") && err.contains("name"),
            "{err}"
        );

        // Ambiguous kind match (two http sinks).
        let err = Config::from_toml(
            two_sinks,
            &env(&[("DEMARC__ADAPTER__DEEPGRAM__RESULTS__HTTP__TIMEOUT", "10s")]),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("2 results sinks") && err.contains("name"),
            "{err}"
        );

        // Missing sink match.
        let err = Config::from_toml(
            two_sinks,
            &env(&[("DEMARC__ADAPTER__DEEPGRAM__RESULTS__WS__TIMEOUT", "10s")]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("no results sink"), "{err}");

        // Duplicate explicit adapter name (with hyphen/underscore normalization).
        let dup_adapter = r#"
            [[adapter]]
            type = "deepgram"
            name = "dg-main"
            api_key = "k1"
            [[adapter]]
            type = "openai-realtime"
            name = "dg_main"
            api_key = "k2"
        "#;
        let err = Config::from_toml(dup_adapter, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate"), "{err}");

        // Duplicate explicit sink name on the same adapter.
        let dup_sink = r#"
            [[adapter]]
            type = "deepgram"
            api_key = "k"
            [[adapter.results]]
            name = "hook-1"
            url = "http://a.example/1"
            [[adapter.results]]
            name = "HOOK_1"
            url = "http://b.example/2"
        "#;
        let err = Config::from_toml(dup_sink, &env(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("duplicate"), "{err}");

        // Empty adapter or sink name rejected.
        let empty_adapter_name = "[[adapter]]\ntype = \"file\"\nname = \"  \"\ndir = \"/tmp/x\"\n";
        assert!(Config::from_toml(empty_adapter_name, &env(&[])).is_err());
        let empty_sink_name = "[[adapter]]\ntype = \"deepgram\"\napi_key = \"k\"\n[adapter.results]\nname = \"\"\ndir = \"/tmp/x\"\n";
        assert!(Config::from_toml(empty_sink_name, &env(&[])).is_err());
    }

    #[test]
    fn the_results_budget_defaults_to_32mib_and_must_hold_one_record() {
        let cfg = Config::from_toml(ONE_FILE_ADAPTER, &env(&[])).unwrap();
        assert_eq!(cfg.buffer.max_results_bytes, 32 * 1024 * 1024);
        let tiny = format!("[buffer]\nmax_results_bytes = \"1KiB\"\n{ONE_FILE_ADAPTER}");
        let err = Config::from_toml(&tiny, &env(&[])).unwrap_err().to_string();
        assert!(err.contains("max_results_bytes"), "{err}");
    }

    #[test]
    fn duration_units() {
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse_duration("10s").unwrap(), Duration::from_secs(10));
        assert_eq!(parse_duration("1.5s").unwrap(), Duration::from_millis(1500));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert!(parse_duration("10").is_err());
        assert!(parse_duration("fast").is_err());
    }

    #[test]
    fn listeners_default_to_loopback() {
        let cfg =
            Config::from_toml("[[adapter]]\ntype = \"file\"\ndir = \"/tmp/x\"", &env(&[])).unwrap();
        assert_eq!(cfg.server.listen, "127.0.0.1:8080");
        assert_eq!(cfg.metrics.listen, "127.0.0.1:9090");
    }

    #[test]
    fn bad_access_control_settings_fail_at_load() {
        let base = "[[adapter]]\ntype = \"file\"\ndir = \"/tmp/x\"\n";
        let empty = format!("[server]\nauth_token = \"\"\n{base}");
        assert!(Config::from_toml(&empty, &env(&[]))
            .unwrap_err()
            .to_string()
            .contains("auth_token"));
        let bad = format!("[server]\nallow_cidrs = [\"10.0.0.0/40\"]\n{base}");
        let err = format!("{:#}", Config::from_toml(&bad, &env(&[])).unwrap_err());
        assert!(
            err.contains("allow_cidrs") && err.contains("10.0.0.0/40"),
            "{err}"
        );
        let ok = format!(
            "[server]\nauth_token = \"x\"\nallow_cidrs = [\"10.0.0.0/8\", \"::1\"]\n{base}"
        );
        Config::from_toml(&ok, &env(&[])).unwrap();
    }
}
