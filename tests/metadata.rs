//! Metadata without a valid `sample_rate`/`channels` is served as 8 kHz mono. These tests
//! guard that the fallback is visible (a counter) and that `strict_metadata` refuses it
//! before any downstream is touched.

#[allow(dead_code)]
mod common;

use std::sync::OnceLock;
use std::time::Duration;

use common::*;
use futures_util::{SinkExt, StreamExt};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

/// One process-wide recorder: the server runs on spawned tasks, so a thread-local
/// recorder would not see its metrics. Tests in this file run in parallel and share it,
/// so each one asserts on the change in a `field` series no other test here increments.
fn metrics_handle() -> &'static PrometheusHandle {
    static H: OnceLock<PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install recorder");
        handle
    })
}

/// Current value of `demarc_sessions_metadata_defaulted_total{field}`; 0 before the
/// series exists.
fn defaulted(field: &str) -> u64 {
    series(&format!("demarc_sessions_metadata_defaulted_total{{field=\"{field}\"}}"))
}

/// Current value of one rendered series (name and labels); 0 before it exists.
fn series(name: &str) -> u64 {
    let prefix = format!("{name} ");
    metrics_handle()
        .render()
        .lines()
        .find_map(|l| l.strip_prefix(&prefix).map(|v| v.trim().parse().unwrap()))
        .unwrap_or(0)
}

fn file_adapter(dir: &std::path::Path) -> String {
    format!(
        "[[adapter]]\ntype = \"file\"\ndir = \"{}\"\n",
        dir.display()
    )
}

#[tokio::test]
async fn missing_sample_rate_is_counted_and_still_served_as_8khz() {
    let before = defaulted("sample_rate");
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&file_adapter(dir.path())).await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    ws.send(Message::Text(
        r#"{"call_id":"defaulted-1","channels":1}"#.into(),
    ))
    .await
    .unwrap();
    send_frames(&mut ws, 0..2).await;
    ws.close(None).await.unwrap();

    wait_for("defaulted counter", || {
        defaulted("sample_rate") == before + 1
    })
    .await;
    let path = dir.path().join("defaulted-1.wav");
    wait_for("WAV served at the default rate", || {
        hound::WavReader::open(&path)
            .map(|r| r.spec().sample_rate == 8000 && r.len() == 320)
            .unwrap_or(false)
    })
    .await;
}

#[tokio::test]
async fn strict_metadata_closes_a_session_with_missing_channels_and_opens_no_adapter() {
    let before = defaulted("channels");
    let closed = r#"demarc_sessions_closed_total{reason="metadata"}"#;
    let closed_before = series(closed);
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc_with_server(
        &format!("[[adapter]]\ntype = \"websocket\"\nurl = \"ws://{down_addr}/ingest\"\n"),
        "strict_metadata = true",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    ws.send(Message::Text(
        r#"{"call_id":"strict-1","sample_rate":16000}"#.into(),
    ))
    .await
    .unwrap();

    let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("server must answer")
        .expect("stream open")
        .expect("readable message");
    match msg {
        Message::Close(Some(frame)) => {
            assert_eq!(frame.code, CloseCode::Policy);
            assert!(
                frame.reason.contains("channels"),
                "reason: {}",
                frame.reason
            );
        }
        other => panic!("expected a close frame, got {other:?}"),
    }
    assert_eq!(defaulted("channels"), before + 1);
    // Already in sessions_total, so it is counted as a close, keeping the two equal. Only
    // this test sets strict_metadata with a defaulted field.
    wait_for("closed{reason=metadata}", || series(closed) == closed_before + 1).await;
    // Adapters connect as soon as they are spawned, so a session that built them before
    // rejecting would show up here as a connection.
    let seen = collect_events(&mut events, Duration::from_millis(500)).await;
    assert!(
        seen.is_empty(),
        "a rejected session must not reach a downstream: {seen:?}"
    );
}

#[tokio::test]
async fn strict_metadata_accepts_fully_described_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(&file_adapter(dir.path()), "strict_metadata = true").await;
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "strict-ok", 8000).await;
    send_frames(&mut ws, 0..2).await;
    ws.close(None).await.unwrap();
    let path = dir.path().join("strict-ok.wav");
    wait_for("WAV", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 320)
            .unwrap_or(false)
    })
    .await;
}
