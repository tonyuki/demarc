//! Metric descriptions and the build-info gauge, kept in the library so tests can register
//! them against their own recorder. The series themselves are emitted where the events
//! happen; the table of what each means is in ARCHITECTURE.md ("Observability").

use metrics_exporter_prometheus::{BuildError, Matcher, PrometheusBuilder};

/// `demarc_frame_latency_seconds`. Frames arrive every 20 ms, so 20/40/60 ms read as one,
/// two and three frame periods behind; the tail covers frames held across a reconnect.
pub const FRAME_LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.02, 0.04, 0.06, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0,
];

/// `demarc_downstream_write_duration_seconds`. Down to 100 µs for file and WebSocket
/// writes; the segment adapter uploads inside `write`, bounded by its `timeout` (default
/// 30 s), which is the top bucket.
pub const WRITE_DURATION_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
    10.0, 30.0,
];

/// `demarc_downstream_outage_duration_seconds`. The shortest outage after a failed write
/// is one backoff delay (default `reconnect.initial` 250 ms); the tail runs to an hour for
/// a downstream that stays down for most of a long call.
pub const OUTAGE_DURATION_BUCKETS: &[f64] = &[
    0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// Explicit buckets for the latency histograms. Without them the exporter renders a
/// histogram as a summary (quantiles computed in-process), which can't be aggregated
/// across instances. The other histograms keep the exporter's default.
pub fn with_buckets(builder: PrometheusBuilder) -> Result<PrometheusBuilder, BuildError> {
    builder
        .set_buckets_for_metric(
            Matcher::Full("demarc_frame_latency_seconds".into()),
            FRAME_LATENCY_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("demarc_downstream_write_duration_seconds".into()),
            WRITE_DURATION_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full("demarc_downstream_outage_duration_seconds".into()),
            OUTAGE_DURATION_BUCKETS,
        )
}

/// Describe every demarc metric and publish `demarc_build_info`. Call once, after the
/// recorder is installed.
pub fn describe_all() {
    metrics::describe_gauge!("demarc_sessions_active", "calls currently connected");
    metrics::describe_counter!("demarc_sessions_total", "sessions opened since start");
    metrics::describe_counter!(
        "demarc_sessions_metadata_defaulted_total",
        "sessions whose field (sample_rate | channels) was absent or invalid and took its default (8000 | 1); a session missing both counts in both series"
    );
    metrics::describe_counter!("demarc_frames_received_total", "frames in from the sender");
    metrics::describe_counter!(
        "demarc_frames_forwarded_total",
        "frames written to downstreams"
    );
    metrics::describe_counter!(
        "demarc_frames_dropped_total",
        "frames dropped, by reason and adapter (see ARCHITECTURE.md for the reasons)"
    );
    metrics::describe_counter!(
        "demarc_results_delivered_total",
        "normalized or raw result records delivered to a results sink (including session.start/session.end), by adapter"
    );
    metrics::describe_counter!(
        "demarc_results_dropped_total",
        "normalized or raw result records not delivered to a results sink, by reason and adapter"
    );
    metrics::describe_gauge!(
        "demarc_results_buffered_bytes",
        "bytes of vendor results queued for a results sink, against [buffer].max_results_bytes"
    );
    metrics::describe_histogram!("demarc_buffer_depth", "per-session channel occupancy");
    metrics::describe_gauge!(
        "demarc_downstreams_connected",
        "downstream connections currently open, by adapter"
    );
    metrics::describe_counter!(
        "demarc_downstream_reconnects_total",
        "downstream reconnect attempts"
    );
    metrics::describe_histogram!("demarc_session_duration_seconds", "session lifetimes");
    metrics::describe_gauge!(
        "demarc_buffered_bytes",
        "bytes held by buffer-policy queues, against [buffer].max_total_bytes"
    );
    metrics::describe_counter!(
        "demarc_sessions_rejected_total",
        "connections refused before becoming a session, by reason"
    );
    metrics::describe_counter!("demarc_sessions_closed_total", "sessions ended, by reason");
    metrics::describe_gauge!(
        "demarc_max_sessions",
        "configured [server].max_sessions (0 = unlimited)"
    );
    metrics::describe_histogram!(
        "demarc_frame_latency_seconds",
        metrics::Unit::Seconds,
        "reader receipt to adapter write returning Ok, by adapter"
    );
    metrics::describe_histogram!(
        "demarc_downstream_write_duration_seconds",
        metrics::Unit::Seconds,
        "duration of successful adapter writes, by adapter"
    );
    metrics::describe_histogram!(
        "demarc_downstream_outage_duration_seconds",
        metrics::Unit::Seconds,
        "first downstream failure to recovery, by adapter"
    );
    metrics::describe_counter!(
        "demarc_downstream_errors_total",
        "downstream open, write, flush and close failures, by adapter and error class; counts the ones the log throttle suppresses too"
    );
    metrics::describe_counter!(
        "demarc_breaker_transitions_total",
        "circuit breaker transitions, by adapter and state (open | closed)"
    );
    metrics::describe_gauge!(
        "demarc_build_info",
        "always 1; version and git_sha as labels"
    );
    let git_sha = option_env!("DEMARC_GIT_SHA")
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown");
    metrics::gauge!("demarc_build_info", "version" => env!("CARGO_PKG_VERSION"), "git_sha" => git_sha)
        .set(1.0);
}
