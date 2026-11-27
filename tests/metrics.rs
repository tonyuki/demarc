//! Every Prometheus metric demarc exports, scraped from a real HTTP `/metrics` endpoint
//! after real sessions. The recorder is process-global and bound to this test's runtime,
//! so this file holds one serial test that runs each metrics scenario in turn and finishes
//! by verifying all 23 `demarc_*` families plus `process_*` are present on the scrape.

#[allow(dead_code)]
mod common;

use std::time::Duration;

use common::*;
use futures_util::SinkExt;
use tokio_tungstenite::tungstenite::Message;

async fn scrape(url: &str) -> String {
    reqwest::get(url).await.unwrap().text().await.unwrap()
}

fn series_value(scrape_body: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    scrape_body
        .lines()
        .find(|line| {
            if line.starts_with('#') {
                return false;
            }
            let Some((metric, _)) = line.split_once(' ') else {
                return false;
            };
            if labels.is_empty() {
                metric == name
            } else {
                metric.starts_with(&format!("{name}{{"))
                    && labels
                        .iter()
                        .all(|(k, v)| metric.contains(&format!(r#"{k}="{v}""#)))
            }
        })
        .and_then(|line| line.split_whitespace().last())
        .and_then(|val| val.parse::<f64>().ok())
}

fn counter_u64(scrape_body: &str, name: &str, labels: &[(&str, &str)]) -> u64 {
    series_value(scrape_body, name, labels).unwrap_or(0.0) as u64
}

async fn scrape_until(url: &str, check: impl Fn(&str) -> bool) -> String {
    let mut body = String::new();
    for _ in 0..100 {
        body = scrape(url).await;
        if check(&body) {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    body
}

#[tokio::test]
async fn a_session_leaves_the_operational_series_on_the_metrics_endpoint() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    demarc::telemetry::with_buckets(metrics_exporter_prometheus::PrometheusBuilder::new())
        .expect("histogram buckets")
        .with_http_listener(([127, 0, 0, 1], port))
        .install()
        .expect("install exporter");
    demarc::telemetry::describe_all();
    let process_collector = metrics_process::Collector::default();
    process_collector.describe();
    process_collector.collect();
    let url = format!("http://127.0.0.1:{port}/metrics");

    operational_series_on_metrics_endpoint(&url).await;
    buffer_overflow_breaker_and_metadata_default_metrics(&url).await;
    openai_vendor_errors_and_results_metrics(&url).await;

    // Final completeness check: every single metric exported by demarc (all 23 `demarc_*`
    // series described in `src/telemetry.rs` + `process_*` from `metrics-process`) must
    // appear on the real Prometheus `/metrics` scrape.
    let final_scrape = scrape(&url).await;
    for required in [
        "demarc_sessions_active",
        "demarc_sessions_total",
        "demarc_sessions_metadata_defaulted_total",
        "demarc_frames_received_total",
        "demarc_frames_forwarded_total",
        "demarc_frames_dropped_total",
        "demarc_results_delivered_total",
        "demarc_results_dropped_total",
        "demarc_results_buffered_bytes",
        "demarc_buffer_depth",
        "demarc_downstreams_connected",
        "demarc_downstream_reconnects_total",
        "demarc_session_duration_seconds",
        "demarc_buffered_bytes",
        "demarc_sessions_rejected_total",
        "demarc_sessions_closed_total",
        "demarc_max_sessions",
        "demarc_frame_latency_seconds",
        "demarc_downstream_write_duration_seconds",
        "demarc_downstream_outage_duration_seconds",
        "demarc_downstream_errors_total",
        "demarc_breaker_transitions_total",
        "demarc_build_info",
        "process_cpu_seconds_total",
        "process_resident_memory_bytes",
        "process_open_fds",
    ] {
        assert!(
            final_scrape.lines().any(|line| {
                !line.starts_with('#')
                    && (line.starts_with(&format!("{required} "))
                        || line.starts_with(&format!("{required}{{"))
                        || line.starts_with(&format!("{required}_count")))
            }),
            "missing exported metric {required} in final /metrics scrape:\n{final_scrape}"
        );
    }
}

async fn operational_series_on_metrics_endpoint(url: &str) {
    // The mock severs each downstream connection after 5 frames, so the run has an
    // outage that recovers.
    let (down_addr, _events) = start_mock_downstream(Some(5)).await;
    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "websocket"
            url = "ws://{down_addr}/flaky"
            [adapter.reconnect]
            initial = "20ms"
            max = "100ms"
            "#
        ),
        "max_sessions = 1",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-metrics-1", 8000).await;
    ws.send(Message::Binary(l16_frame(0).into())).await.unwrap();

    // While the session is live, active-session and connected-downstream gauges must be 1.
    let live_body = scrape_until(url, |b| {
        series_value(b, "demarc_sessions_active", &[]) == Some(1.0)
            && series_value(
                b,
                "demarc_downstreams_connected",
                &[("adapter", "websocket")],
            ) == Some(1.0)
    })
    .await;
    assert_eq!(
        series_value(&live_body, "demarc_sessions_active", &[]),
        Some(1.0),
        "expected demarc_sessions_active == 1 while live:\n{live_body}"
    );
    assert_eq!(
        series_value(
            &live_body,
            "demarc_downstreams_connected",
            &[("adapter", "websocket")]
        ),
        Some(1.0),
        "expected demarc_downstreams_connected == 1 while live:\n{live_body}"
    );

    // The only slot is taken, so a second sender is refused at HTTP upgrade with 503.
    let err = tokio_tungstenite::connect_async(format!("ws://{}/audio", g.addr))
        .await
        .expect_err("second sender must be refused at capacity");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(
                resp.status(),
                tokio_tungstenite::tungstenite::http::StatusCode::SERVICE_UNAVAILABLE
            );
        }
        other => panic!("expected HTTP 503 refusal, got {other:?}"),
    }

    for k in 1..30 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ws.close(None).await.unwrap();

    let needed = [
        "demarc_sessions_active 0",
        r#"demarc_sessions_rejected_total{reason="at_capacity"} 1"#,
        "demarc_sessions_total 1",
        r#"demarc_sessions_closed_total{reason="sender_closed"} 1"#,
        "demarc_frames_received_total 30",
        r#"demarc_downstreams_connected{adapter="websocket"} 0"#,
        "demarc_max_sessions 1",
        r#"demarc_build_info{version=""#,
        r#"demarc_buffer_depth_count{adapter="websocket"}"#,
        "demarc_session_duration_seconds_count 1",
        r#"demarc_frame_latency_seconds_count{adapter="websocket"}"#,
        r#"demarc_downstream_write_duration_seconds_count{adapter="websocket"}"#,
        r#"demarc_downstream_outage_duration_seconds_count{adapter="websocket"}"#,
        // The severed connection is a failed write, counted by class even when its
        // warn line is throttled.
        r#"demarc_downstream_errors_total{adapter="websocket",class=""#,
        // Histograms, not summaries: bucket series at the documented boundaries.
        r#"demarc_frame_latency_seconds_bucket{adapter="websocket",le="0.02"}"#,
        r#"demarc_frame_latency_seconds_bucket{adapter="websocket",le="+Inf"}"#,
        r#"demarc_downstream_write_duration_seconds_bucket{adapter="websocket",le="0.0001"}"#,
        r#"demarc_downstream_write_duration_seconds_bucket{adapter="websocket",le="+Inf"}"#,
        r#"demarc_downstream_outage_duration_seconds_bucket{adapter="websocket",le="0.25"}"#,
        r#"demarc_downstream_outage_duration_seconds_bucket{adapter="websocket",le="3600"}"#,
        r#"demarc_downstream_outage_duration_seconds_bucket{adapter="websocket",le="+Inf"}"#,
    ];
    let body = scrape_until(url, |b| needed.iter().all(|n| b.contains(n))).await;
    for n in needed {
        assert!(body.contains(n), "missing {n:?} in scrape:\n{body}");
    }
    assert!(
        counter_u64(
            &body,
            "demarc_frames_forwarded_total",
            &[("adapter", "websocket")]
        ) > 0,
        "expected forwarded frames > 0:\n{body}"
    );
    assert!(
        counter_u64(
            &body,
            "demarc_downstream_reconnects_total",
            &[("adapter", "websocket")]
        ) >= 1,
        "expected reconnects >= 1:\n{body}"
    );
    for name in [
        "demarc_frame_latency_seconds",
        "demarc_downstream_write_duration_seconds",
        "demarc_downstream_outage_duration_seconds",
    ] {
        assert!(
            !body.contains(&format!("{name}{{adapter=\"websocket\",quantile=")),
            "{name} rendered as a summary:\n{body}"
        );
    }
    assert!(
        !body.contains("call-metrics-1"),
        "call_id must never be a label"
    );
    assert!(
        !body.contains(r#"demarc_sessions_rejected_total{reason="handshake_failed"}"#),
        "503 at_capacity refusal must not be counted as handshake_failed:\n{body}"
    );

    let _ = g.shutdown.send(true);
    let _ = g.handle.await;
}

/// Exercises `buffer`-policy byte accounting (`demarc_buffered_bytes`), overflow drops
/// (`demarc_frames_dropped_total`), circuit-breaker open transitions
/// (`demarc_breaker_transitions_total`), and metadata defaulting
/// (`demarc_sessions_metadata_defaulted_total`) on the real `/metrics` endpoint.
async fn buffer_overflow_breaker_and_metadata_default_metrics(url: &str) {
    // Bind and drop an ephemeral port so outbound WS connects fail immediately.
    let dead_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let g = start_demarc_with_server(
        &format!(
            r#"
            [buffer]
            overflow = "buffer"
            max_queue_bytes = "1KiB"
            max_total_bytes = "64KiB"

            [[adapter]]
            type = "websocket"
            url = "ws://127.0.0.1:{dead_port}/down"
            [adapter.reconnect]
            initial = "10ms"
            max = "20ms"
            "#
        ),
        "max_message_bytes = \"1KiB\"\ndrain_deadline = \"1s\"",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    // Omit `channels` so `demarc_sessions_metadata_defaulted_total{field="channels"}` fires.
    ws.send(Message::Text(
        r#"{"call_id":"call-metrics-buffer","sample_rate":8000}"#.into(),
    ))
    .await
    .unwrap();

    // 6 frames * (320 B + 80 B overhead) = 2400 B > 1024 B `max_queue_bytes`, exercising
    // `demarc_buffered_bytes` and `demarc_frames_dropped_total{reason="overflow"}`.
    send_frames(&mut ws, 0..6).await;

    // Wait for 5 failed connect attempts to open the circuit breaker (~100 ms with 10-20 ms backoff).
    let open_body = scrape_until(url, |b| {
        counter_u64(
            b,
            "demarc_breaker_transitions_total",
            &[("adapter", "websocket"), ("state", "open")],
        ) >= 1
            && counter_u64(
                b,
                "demarc_frames_dropped_total",
                &[("reason", "overflow"), ("adapter", "websocket")],
            ) >= 1
            && counter_u64(
                b,
                "demarc_sessions_metadata_defaulted_total",
                &[("field", "channels")],
            ) >= 1
    })
    .await;
    assert!(
        counter_u64(
            &open_body,
            "demarc_breaker_transitions_total",
            &[("adapter", "websocket"), ("state", "open")]
        ) >= 1,
        "expected breaker open transition:\n{open_body}"
    );
    assert!(
        counter_u64(
            &open_body,
            "demarc_frames_dropped_total",
            &[("reason", "overflow"), ("adapter", "websocket")]
        ) >= 1,
        "expected buffer overflow drop:\n{open_body}"
    );
    assert!(
        counter_u64(
            &open_body,
            "demarc_sessions_metadata_defaulted_total",
            &[("field", "channels")]
        ) >= 1,
        "expected channels metadata default counter:\n{open_body}"
    );

    ws.close(None).await.unwrap();
    let _ = g.shutdown.send(true);
    let _ = g.handle.await;

    let drained = scrape_until(url, |b| {
        series_value(b, "demarc_buffered_bytes", &[]) == Some(0.0)
    })
    .await;
    assert_eq!(
        series_value(&drained, "demarc_buffered_bytes", &[]),
        Some(0.0),
        "expected demarc_buffered_bytes to return to 0 after drain:\n{drained}"
    );
    assert!(
        !drained.contains("call-metrics-buffer"),
        "call_id must never be a label"
    );
}

/// Both OpenAI `error` and `conversation.item.input_audio_transcription.failed` events
/// increment `demarc_downstream_errors_total{adapter="openai-realtime",class="vendor-error"}`,
/// even when the second log line within the 30 s window is throttled. Simultaneously
/// verifies `demarc_results_delivered_total`, `demarc_results_dropped_total`, and
/// `demarc_results_buffered_bytes` on the real `/metrics` endpoint.
async fn openai_vendor_errors_and_results_metrics(url: &str) {
    let before = counter_u64(
        &scrape(url).await,
        "demarc_downstream_errors_total",
        &[("adapter", "openai-realtime"), ("class", "vendor-error")],
    );

    let dir = tempfile::tempdir().unwrap();
    let dead_ws_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };

    let error = r#"{"type":"error","event_id":"e1","error":{"type":"invalid_request_error","code":"bad","message":"nope","param":null}}"#;
    let failed = r#"{"type":"conversation.item.input_audio_transcription.failed","event_id":"e2","item_id":"item_1","content_index":0,"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"no credits","param":null}}"#;
    let completed = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_2","transcript":"hello from metrics"}"#;
    let (down_addr, _events) = start_mock_vendor(vec![
        r#"{"type":"session.created"}"#.to_string(),
        error.to_string(),
        failed.to_string(),
        completed.to_string(),
    ])
    .await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "k"
        url = "ws://{down_addr}/v1/realtime"

        [[adapter.results]]
        dir = "{}"

        [[adapter.results]]
        url = "ws://127.0.0.1:{dead_ws_port}/down"
        timeout = "200ms"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-metrics-openai", 24000).await;
    send_frames(&mut ws, 0..3).await;

    let mid = scrape_until(url, |b| {
        counter_u64(
            b,
            "demarc_downstream_errors_total",
            &[("adapter", "openai-realtime"), ("class", "vendor-error")],
        ) >= before + 2
    })
    .await;
    assert_eq!(
        counter_u64(
            &mid,
            "demarc_downstream_errors_total",
            &[("adapter", "openai-realtime"), ("class", "vendor-error")]
        ),
        before + 2,
        "expected both error and transcription.failed to increment vendor-error:\n{mid}"
    );

    ws.close(None).await.unwrap();

    // Wait for both sinks to finish: `dir` delivers session.start + 2 vendor.error +
    // transcript.final + session.end (5 records); refused `ws://` drops as `ws_failed`;
    // `demarc_results_buffered_bytes` drains back to 0.
    let after = scrape_until(url, |b| {
        counter_u64(
            b,
            "demarc_results_delivered_total",
            &[("adapter", "openai-realtime")],
        ) >= 5
            && counter_u64(
                b,
                "demarc_results_dropped_total",
                &[("reason", "ws_failed"), ("adapter", "openai-realtime")],
            ) >= 1
            && series_value(b, "demarc_results_buffered_bytes", &[]) == Some(0.0)
    })
    .await;
    assert!(
        counter_u64(
            &after,
            "demarc_results_delivered_total",
            &[("adapter", "openai-realtime")]
        ) >= 5,
        "expected delivered results >= 5:\n{after}"
    );
    assert!(
        counter_u64(
            &after,
            "demarc_results_dropped_total",
            &[("reason", "ws_failed"), ("adapter", "openai-realtime")]
        ) >= 1,
        "expected ws_failed result drops >= 1:\n{after}"
    );
    assert_eq!(
        series_value(&after, "demarc_results_buffered_bytes", &[]),
        Some(0.0),
        "expected demarc_results_buffered_bytes == 0 after drain:\n{after}"
    );
    assert!(
        !after.contains("call-metrics-openai"),
        "call_id must never be a label"
    );

    let _ = g.shutdown.send(true);
    let _ = g.handle.await;
}
