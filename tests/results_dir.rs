//! End-to-end tests for the crash-safe per-call `dir` results sink:
//! `.part` staging + atomic publish, concurrent same-`call_id` collision avoidance,
//! `max_file_bytes` enforcement (including `file_limit` metrics and `session.end`),
//! startup orphan sweep, `fsync = true`, and `drain_deadline` abort safety.

#[allow(dead_code)]
mod common;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use common::*;
use futures_util::{SinkExt, StreamExt};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const DEEPGRAM_FINAL_1: &str = r#"{"type":"Results","channel_index":[0,1],"start":0.0,"duration":1.0,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"first utterance","confidence":0.95}]}}"#;
const DEEPGRAM_FINAL_2: &str = r#"{"type":"Results","channel_index":[0,1],"start":1.0,"duration":1.0,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"second utterance","confidence":0.97}]}}"#;
const DEEPGRAM_FINAL_3: &str = r#"{"type":"Results","channel_index":[0,1],"start":2.0,"duration":1.0,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"third utterance","confidence":0.98}]}}"#;
const DEEPGRAM_FINAL_4: &str = r#"{"type":"Results","channel_index":[0,1],"start":3.0,"duration":1.0,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"fourth utterance","confidence":0.99}]}}"#;

fn metrics_handle() -> &'static PrometheusHandle {
    static H: OnceLock<PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install recorder");
        handle
    })
}

fn dropped_metric(reason: &str, adapter: &str) -> u64 {
    let prefix =
        format!(r#"demarc_results_dropped_total{{reason="{reason}",adapter="{adapter}"}} "#);
    metrics_handle()
        .render()
        .lines()
        .find_map(|l| l.strip_prefix(&prefix).map(|v| v.trim().parse().unwrap()))
        .unwrap_or(0)
}

/// Mock Deepgram server that sends `replies` on the first binary audio frame and closes
/// cleanly on `CloseStream` (or stays open if `close_on_stream_end == false`).
async fn start_mock_deepgram(replies: Vec<String>, close_on_stream_end: bool) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut replies = Some(replies.clone());
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    match msg {
                        Message::Binary(_) => {
                            for reply in replies.take().into_iter().flatten() {
                                let _ = ws.send(Message::Text(reply.into())).await;
                            }
                        }
                        Message::Text(text) if text.contains("CloseStream") => {
                            if close_on_stream_end {
                                let _ = ws.send(Message::Close(None)).await;
                                break;
                            }
                            // Intentionally hold the socket open so the caller hits
                            // `drain_deadline`.
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            break;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            });
        }
    });
    addr
}

fn read_records(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).expect("every line must be valid JSON"))
        .collect()
}

fn dir_entries(dir: &Path) -> Vec<PathBuf> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    entries
}

fn part_files(dir: &Path) -> Vec<PathBuf> {
    dir_entries(dir)
        .into_iter()
        .filter(|p| p.to_string_lossy().ends_with(".part"))
        .collect()
}

#[tokio::test]
async fn per_call_transcript_stages_as_part_and_publishes_clean_ndjson_on_close() {
    let down_addr = start_mock_deepgram(vec![DEEPGRAM_FINAL_1.to_string()], true).await;
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("call-atomic-1.ndjson");
    let part_path = dir.path().join("call-atomic-1.ndjson.part");

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-atomic-1", 16000).await;
    send_frames(&mut ws, 0..3).await;

    // While the call is live, records stream into `.part` and the final name does not exist.
    wait_for("live records in .part", || {
        read_records(&part_path).len() == 2
    })
    .await;
    assert!(
        !final_path.exists(),
        "published file must not appear before close"
    );

    ws.close(None).await.unwrap();

    wait_for("published final file with session.end", || {
        final_path.exists() && part_files(dir.path()).is_empty()
    })
    .await;

    let records = read_records(&final_path);
    let events: Vec<&str> = records
        .iter()
        .map(|r| r["event"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["session.start", "transcript.final", "session.end"]);
    assert_eq!(records[1]["text"], "first utterance");
    assert_eq!(records[2]["dropped_results"], 0);
    assert!(part_files(dir.path()).is_empty());
}

#[tokio::test]
async fn concurrent_calls_with_same_call_id_do_not_clobber_each_other() {
    let down_addr = start_mock_deepgram(
        vec![DEEPGRAM_FINAL_1.to_string(), DEEPGRAM_FINAL_2.to_string()],
        true,
    )
    .await;
    let dir = tempfile::tempdir().unwrap();

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    // Open two live sessions concurrently with the exact same `call_id`.
    let mut ws1 = connect_sender(g.addr, "/audio").await;
    let mut ws2 = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws1, "shared-call", 16000).await;
    send_metadata(&mut ws2, "shared-call", 16000).await;
    send_frames(&mut ws1, 0..3).await;
    send_frames(&mut ws2, 0..3).await;

    // Both calls hold distinct `.part` files concurrently while live.
    wait_for("two concurrent .part files with 3 records each", || {
        let parts = part_files(dir.path());
        parts.len() == 2 && parts.iter().all(|p| read_records(p).len() == 3)
    })
    .await;

    ws1.close(None).await.unwrap();
    ws2.close(None).await.unwrap();

    wait_for(
        "both calls published with zero leftover .part files",
        || {
            let entries = dir_entries(dir.path());
            entries.len() == 2 && part_files(dir.path()).is_empty()
        },
    )
    .await;

    let files = dir_entries(dir.path());
    assert_eq!(files.len(), 2);
    assert!(
        files.contains(&dir.path().join("shared-call.ndjson")),
        "first call keeps plain name: {files:?}"
    );
    for path in &files {
        assert_eq!(path.extension().and_then(|e| e.to_str()), Some("ndjson"));
        let records = read_records(path);
        let events: Vec<&str> = records
            .iter()
            .map(|r| r["event"].as_str().unwrap())
            .collect();
        assert_eq!(
            events,
            [
                "session.start",
                "transcript.final",
                "transcript.final",
                "session.end",
            ],
            "each file has intact non-interleaved records: {}",
            path.display()
        );
        assert_eq!(records[3]["dropped_results"], 0);
    }
}

#[tokio::test]
async fn max_file_bytes_caps_transcripts_counts_file_limit_and_still_writes_session_end() {
    let before = dropped_metric("file_limit", "deepgram");
    let down_addr = start_mock_deepgram(
        vec![
            DEEPGRAM_FINAL_1.to_string(),
            DEEPGRAM_FINAL_2.to_string(),
            DEEPGRAM_FINAL_3.to_string(),
            DEEPGRAM_FINAL_4.to_string(),
        ],
        true,
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("call-capped.ndjson");

    // `session.start` (~215 B) + 1 `transcript.final` (~250 B) fits under 550 B; the
    // remaining 3 finals exceed `max_file_bytes` and must be dropped as `file_limit`,
    // while `session.end` is still written with `dropped_results == 3`.
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        dir = "{}"
        max_file_bytes = 550
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-capped", 16000).await;
    send_frames(&mut ws, 0..3).await;

    wait_for("file_limit drops counted before close", || {
        dropped_metric("file_limit", "deepgram") >= before + 3
    })
    .await;

    ws.close(None).await.unwrap();

    wait_for("capped file published cleanly", || {
        final_path.exists() && part_files(dir.path()).is_empty()
    })
    .await;

    let records = read_records(&final_path);
    assert!(
        records.len() >= 2 && records.len() < 6,
        "transcripts must be capped below all 4 finals: {records:?}"
    );
    assert_eq!(records.first().unwrap()["event"], "session.start");
    let end = records.last().unwrap();
    assert_eq!(end["event"], "session.end");
    let dropped_in_end = end["dropped_results"].as_u64().unwrap();
    assert!(
        dropped_in_end >= 2,
        "session.end must report file_limit drops, got {dropped_in_end}"
    );
    assert_eq!(
        records.len() as u64 + dropped_in_end,
        6, // session.start + 4 finals + session.end
        "every event is either written or counted in dropped_results"
    );
    assert_eq!(
        dropped_metric("file_limit", "deepgram") - before,
        dropped_in_end,
        "Prometheus file_limit counter must match dropped_results"
    );
    assert!(part_files(dir.path()).is_empty());
}

#[tokio::test]
async fn startup_sweeps_orphaned_part_in_results_dir_without_clobbering_it() {
    let down_addr = start_mock_deepgram(vec![DEEPGRAM_FINAL_1.to_string()], true).await;
    let dir = tempfile::tempdir().unwrap();
    let orphan = dir.path().join("orphan-call.ndjson.part");
    std::fs::write(
        &orphan,
        "{\"event\":\"session.start\",\"call_id\":\"orphan-call\"}\n",
    )
    .unwrap();

    // Binding the server runs `sweep_orphans` on configured results `dir`s: per the
    // crash-safety contract (matching `FileAdapter`), stale `.part` files are logged at
    // startup and deliberately left untouched so a concurrent instance is never corrupted.
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    assert!(
        orphan.exists(),
        "startup sweep must leave stale .part untouched (never promote half-written files)"
    );
    assert!(!dir.path().join("orphan-call.ndjson").exists());

    // A new call with the same `call_id` claims a UUID-suffixed fallback and never
    // overwrites the orphaned `.part`.
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "orphan-call", 16000).await;
    send_frames(&mut ws, 0..3).await;
    ws.close(None).await.unwrap();

    wait_for("new call published beside orphan .part", || {
        dir_entries(dir.path())
            .iter()
            .any(|p| p.extension().and_then(|e| e.to_str()) == Some("ndjson"))
    })
    .await;

    assert_eq!(
        std::fs::read_to_string(&orphan).unwrap(),
        "{\"event\":\"session.start\",\"call_id\":\"orphan-call\"}\n"
    );
    let published: Vec<PathBuf> = dir_entries(dir.path())
        .into_iter()
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("ndjson"))
        .collect();
    assert_eq!(published.len(), 1);
    assert_ne!(published[0], dir.path().join("orphan-call.ndjson"));
    let records = read_records(&published[0]);
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["event"], "session.start");
    assert_eq!(records[2]["event"], "session.end");
}

#[tokio::test]
async fn fsync_enabled_publishes_complete_per_call_transcript_file() {
    let down_addr = start_mock_deepgram(vec![DEEPGRAM_FINAL_1.to_string()], true).await;
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("call-fsync.ndjson");

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        dir = "{}"
        fsync = true
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-fsync", 16000).await;
    send_frames(&mut ws, 0..3).await;
    ws.close(None).await.unwrap();

    wait_for("fsynced file published", || {
        final_path.exists() && part_files(dir.path()).is_empty()
    })
    .await;

    let records = read_records(&final_path);
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["event"], "session.start");
    assert_eq!(records[1]["event"], "transcript.final");
    assert_eq!(records[2]["event"], "session.end");
}

#[tokio::test]
async fn drain_deadline_abort_still_publishes_written_records_without_leaving_part_behind() {
    // Vendor ignores `CloseStream` so Deepgram's close waits 5 s while `drain_deadline`
    // is 300 ms — forcing the session to abort the adapter and its results writer task.
    let down_addr = start_mock_deepgram(vec![DEEPGRAM_FINAL_1.to_string()], false).await;
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("call-drain-abort.ndjson");
    let part_path = dir.path().join("call-drain-abort.ndjson.part");

    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "deepgram"
            api_key = "k"
            url = "ws://{down_addr}/v1/listen"
            [adapter.results]
            dir = "{}"
            "#,
            dir.path().display()
        ),
        r#"drain_deadline = "300ms""#,
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-drain-abort", 16000).await;
    send_frames(&mut ws, 0..3).await;

    // Confirm both records landed in `.part` before ending the call.
    wait_for("records written to .part before abort", || {
        read_records(&part_path).len() == 2
    })
    .await;

    // Close sender: `drain_deadline` aborts the adapter + writer task before `close()`
    // runs, so `DirWriter::drop` must still publish `.part` on the blocking pool.
    ws.close(None).await.unwrap();

    wait_for("aborted writer publishes .part to final .ndjson", || {
        final_path.exists() && part_files(dir.path()).is_empty()
    })
    .await;

    let records = read_records(&final_path);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["event"], "session.start");
    assert_eq!(records[1]["event"], "transcript.final");
    assert_eq!(records[1]["text"], "first utterance");
}

#[tokio::test]
async fn failed_initial_vendor_handshake_emits_no_session_start_or_file() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Mock vendor that always refuses the WebSocket upgrade with HTTP 401.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down_addr = listener.local_addr().unwrap();
    let (refused_tx, mut refused_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let refused_tx = refused_tx.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = refused_tx.send(());
            });
        }
    });

    let (http_addr, mut posts) = start_mock_http(|_, _| 200).await;
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "bad-key"
        url = "ws://{down_addr}/v1/listen"
        [adapter.reconnect]
        initial = "20ms"
        max = "50ms"

        [[adapter.results]]
        dir = "{}"

        [[adapter.results]]
        url = "http://{http_addr}/hook"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-refused-401", 16000).await;
    send_frames(&mut ws, 0..3).await;

    tokio::time::timeout(Duration::from_secs(3), refused_rx.recv())
        .await
        .expect("at least one 401 refusal")
        .unwrap();

    ws.close(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = g.shutdown.send(true);
    tokio::time::timeout(Duration::from_secs(10), g.handle)
        .await
        .expect("server shuts down after retry budget")
        .unwrap();

    assert!(
        dir_entries(dir.path()).is_empty(),
        "failed initial vendor open must create neither .ndjson nor .part, found {:?}",
        dir_entries(dir.path())
    );
    assert!(
        posts.try_recv().is_err(),
        "failed initial vendor open must not emit phantom session.start to HTTP sink"
    );
}

#[tokio::test]
async fn mid_call_vendor_drop_and_abandon_publishes_paired_session_start_and_session_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down_addr = listener.local_addr().unwrap();
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        // Accept only the first connection, then drop the listener so reconnects fail.
        drop(listener);
        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        let mut seen = 0usize;
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Binary(_)) {
                seen += 1;
                if seen == 1 {
                    let _ = ws.send(Message::Text(DEEPGRAM_FINAL_1.into())).await;
                } else {
                    // Sever mid-call without a Close frame.
                    break;
                }
            }
        }
        drop(ws);
        let _ = dropped_tx.send(());
    });

    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("call-drop-abandon.ndjson");
    let part_path = dir.path().join("call-drop-abandon.ndjson.part");
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.reconnect]
        initial = "20ms"
        max = "50ms"

        [adapter.results]
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-drop-abandon", 16000).await;
    send_frames(&mut ws, 0..1).await;

    wait_for("session.start and transcript.final in .part", || {
        read_records(&part_path).len() == 2
    })
    .await;

    // Trigger the mid-call sever, then send frames so the adapter enters recover/reconnect
    // against the closed port before closing the sender.
    send_frames(&mut ws, 1..2).await;
    tokio::time::timeout(Duration::from_secs(3), dropped_rx)
        .await
        .expect("mock vendor severed connection")
        .unwrap();
    send_frames(&mut ws, 2..3).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    send_frames(&mut ws, 3..4).await;

    ws.close(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = g.shutdown.send(true);
    tokio::time::timeout(Duration::from_secs(10), g.handle)
        .await
        .expect("server shuts down after closed_retry_budget")
        .unwrap();

    assert!(
        final_path.exists(),
        "abandoned mid-call session must publish final .ndjson"
    );
    assert!(
        part_files(dir.path()).is_empty(),
        "no .part file left behind"
    );
    let records = read_records(&final_path);
    let events: Vec<&str> = records
        .iter()
        .map(|r| r["event"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["session.start", "transcript.final", "session.end"]);
    assert_eq!(records[1]["text"], "first utterance");
    assert_eq!(records[2]["dropped_results"], 0);
}
