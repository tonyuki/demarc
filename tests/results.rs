//! The results sink end to end: a real demarc, a mock vendor that sends text messages
//! back the way a transcriber does, and file and/or mock HTTP endpoints on the receiving
//! side.

#[allow(dead_code)] // each test file uses a different slice of the helpers
mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const DEEPGRAM_INTERIM: &str = r#"{"type":"Results","channel_index":[0,1],"start":0.0,"duration":0.5,"is_final":false,"speech_final":false,"channel":{"alternatives":[{"transcript":"hel","confidence":0.6}]}}"#;
const DEEPGRAM_FINAL_1: &str = r#"{"type":"Results","channel_index":[0,1],"start":0.0,"duration":1.25,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hello","confidence":0.95}]}}"#;
const DEEPGRAM_FINAL_2: &str = r#"{"type":"Results","channel_index":[0,1],"start":1.25,"duration":1.5,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hello world","confidence":0.99}]}}"#;
const DEEPGRAM_EMPTY: &str = r#"{"type":"Results","channel_index":[0,1],"start":2.75,"duration":0.4,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"","confidence":0.0}]}}"#;
const DEEPGRAM_METADATA: &str = r#"{"type":"Metadata","request_id":"req-1","duration":3.15}"#;

/// Mock Deepgram server that emits `replies` on the first incoming audio frame and closes
/// cleanly upon receiving Deepgram's `CloseStream` message (just like the live API, so
/// `WsConn::close` does not wait out `FINAL_RESULTS_TIMEOUT`).
async fn start_mock_deepgram(
    replies: Vec<String>,
) -> (SocketAddr, mpsc::UnboundedReceiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let tx = tx.clone();
            let mut replies = Some(replies.clone());
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    match msg {
                        Message::Binary(data) => {
                            for reply in replies.take().into_iter().flatten() {
                                let _ = ws.send(Message::Text(reply.into())).await;
                            }
                            let _ = tx.send(data.to_vec());
                        }
                        Message::Text(text) if text.contains("CloseStream") => {
                            let _ = ws.send(Message::Close(None)).await;
                            break;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, rx)
}

fn read_records(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).expect("every line is one JSON object"))
        .collect()
}

#[tokio::test]
async fn deepgram_normalized_default_emits_lifecycle_and_filters_empty_and_metadata() {
    let (down_addr, mut audio_rx) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
        DEEPGRAM_EMPTY.to_string(),
        DEEPGRAM_FINAL_2.to_string(),
        DEEPGRAM_METADATA.to_string(),
    ])
    .await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("call-dg-norm.ndjson");
    let part = dir.path().join("call-dg-norm.ndjson.part");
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
    send_metadata(&mut ws, "call-dg-norm", 16000).await;
    send_frames(&mut ws, 0..3).await;

    // While live: session.start + 2 non-empty finals staged in `.part` (interim, empty,
    // Metadata filtered out); final `.ndjson` is not published until close.
    wait_for("session.start and both final transcripts", || {
        read_records(&part).len() == 3
    })
    .await;
    assert!(
        !out.exists(),
        "final file must not exist while call is live"
    );

    // Audio flowed alongside.
    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(2), audio_rx.recv())
            .await
            .expect("binary frame within 2s")
            .unwrap();
    }

    ws.close(None).await.unwrap();

    // Closing the session drains the writer, emits session.end last, and publishes `.part`.
    wait_for("session.end after close", || {
        read_records(&out).len() == 4 && !part.exists()
    })
    .await;
    let records = read_records(&out);

    assert_eq!(records[0]["event"], "session.start");
    assert_eq!(records[0]["call_id"], "call-dg-norm");
    assert_eq!(records[0]["adapter"], "deepgram");
    assert_eq!(records[0]["sample_rate"], 16000);
    assert_eq!(records[0]["channels"], 1);
    assert_eq!(records[0]["metadata"]["source"], "integration-test");
    assert!(records[0]["received_at_ms"].as_u64().unwrap() > 1_600_000_000_000);

    assert_eq!(records[1]["event"], "transcript.final");
    assert_eq!(records[1]["call_id"], "call-dg-norm");
    assert_eq!(records[1]["adapter"], "deepgram");
    assert_eq!(records[1]["seq"], 0);
    assert_eq!(records[1]["offset_ms"], 0);
    assert_eq!(records[1]["resumed"], false);
    assert_eq!(records[1]["text"], "hello");
    assert_eq!(records[1]["start_ms"], 0);
    assert_eq!(records[1]["end_ms"], 1250);
    assert_eq!(records[1]["channel"], 0);
    assert_eq!(records[1]["speech_final"], true);

    assert_eq!(records[2]["event"], "transcript.final");
    assert_eq!(records[2]["text"], "hello world");
    assert_eq!(records[2]["start_ms"], 1250);
    assert_eq!(records[2]["end_ms"], 2750);

    assert_eq!(records[3]["event"], "session.end");
    assert_eq!(records[3]["call_id"], "call-dg-norm");
    assert_eq!(records[3]["adapter"], "deepgram");
    assert_eq!(records[3]["dropped_results"], 0);
    assert!(records[3]["duration_ms"].is_u64());
}

/// OpenAI Realtime normalized default: correlates VAD `speech_started`/`speech_stopped`
/// into `start_ms`/`end_ms`, filters `.delta` when `include_partials = false` and emits it
/// when `include_partials = true`, normalizes both `error` and
/// `conversation.item.input_audio_transcription.failed` into `vendor.error`, and emits
/// `session.start` / `session.end`. Tested with two `[[adapter.results]]` sinks fanning out
/// from one adapter.
#[tokio::test]
async fn openai_normalized_correlates_vad_filters_deltas_and_emits_vendor_errors() {
    let error = r#"{"type":"error","event_id":"e1","error":{"type":"invalid_request_error","code":"bad","message":"nope","param":null}}"#;
    let failed = r#"{"type":"conversation.item.input_audio_transcription.failed","event_id":"e2","item_id":"item_2","content_index":0,"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"no credits","param":null}}"#;
    let (down_addr, _events) = start_mock_vendor(vec![
        r#"{"type":"session.created"}"#.to_string(),
        r#"{"type":"input_audio_buffer.speech_started","audio_start_ms":724,"item_id":"item_1"}"#
            .to_string(),
        r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":3168,"item_id":"item_1"}"#
            .to_string(),
        r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"item_1","delta":"hi"}"#
            .to_string(),
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_1","transcript":"hi there","languages":[{"code":"en"}]}"#
            .to_string(),
        error.to_string(),
        failed.to_string(),
    ])
    .await;

    let dir = tempfile::tempdir().unwrap();
    let finals_only = dir.path().join("call-oai-norm.finals.ndjson");
    let finals_only_part = dir.path().join("call-oai-norm.finals.ndjson.part");
    let with_partials = dir.path().join("call-oai-norm.partials.ndjson");
    let with_partials_part = dir.path().join("call-oai-norm.partials.ndjson.part");
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "k"
        url = "ws://{down_addr}/v1/realtime"

        [[adapter.results]]
        dir = "{}"
        filename_template = "{{call_id}}.finals.ndjson"

        [[adapter.results]]
        dir = "{}"
        filename_template = "{{call_id}}.partials.ndjson"
        include_partials = true
        "#,
        dir.path().display(),
        dir.path().display(),
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-oai-norm", 24000).await;
    send_frames(&mut ws, 0..3).await;

    // Finals-only: session.start + transcript.final + 2 vendor.errors = 4 before close.
    wait_for("finals-only sink records", || {
        read_records(&finals_only_part).len() == 4
    })
    .await;
    // With-partials: session.start + transcript.delta + transcript.final + 2 vendor.errors = 5.
    wait_for("with-partials sink records", || {
        read_records(&with_partials_part).len() == 5
    })
    .await;

    ws.close(None).await.unwrap();

    wait_for("session.end on both sinks", || {
        read_records(&finals_only).len() == 5
            && read_records(&with_partials).len() == 6
            && !finals_only_part.exists()
            && !with_partials_part.exists()
    })
    .await;

    let finals = read_records(&finals_only);
    let final_events: Vec<&str> = finals
        .iter()
        .map(|r| r["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        final_events,
        [
            "session.start",
            "transcript.final",
            "vendor.error",
            "vendor.error",
            "session.end",
        ]
    );
    assert_eq!(finals[1]["adapter"], "openai-realtime");
    assert_eq!(finals[1]["text"], "hi there");
    assert_eq!(finals[1]["start_ms"], 724);
    assert_eq!(finals[1]["end_ms"], 3168);
    assert_eq!(finals[1]["turn_id"], "item_1");
    assert_eq!(finals[1]["language"], "en");
    assert_eq!(finals[2]["error_type"], "invalid_request_error");
    assert_eq!(finals[2]["code"], "bad");
    assert_eq!(finals[2]["message"], "nope");
    assert_eq!(finals[3]["error_type"], "insufficient_quota");
    assert_eq!(finals[3]["code"], "credit_balance_exhausted");
    assert_eq!(finals[3]["message"], "no credits");
    assert_eq!(finals[4]["dropped_results"], 0);

    let partials = read_records(&with_partials);
    let partial_events: Vec<&str> = partials
        .iter()
        .map(|r| r["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        partial_events,
        [
            "session.start",
            "transcript.delta",
            "transcript.final",
            "vendor.error",
            "vendor.error",
            "session.end",
        ]
    );
    assert_eq!(partials[1]["text"], "hi");
    assert_eq!(partials[1]["turn_id"], "item_1");
    assert_eq!(partials[1]["start_ms"], 724);
}

#[tokio::test]
async fn raw_format_opt_in_preserves_vendor_json_without_lifecycle_events() {
    let (down_addr, _events) = start_mock_vendor(vec![
        r#"{"type":"session.created"}"#.to_string(),
        "plain text, not json".to_string(),
    ])
    .await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("call-raw-opt.ndjson");
    let part = dir.path().join("call-raw-opt.ndjson.part");
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "k"
        url = "ws://{down_addr}/v1/realtime"
        [adapter.results]
        dir = "{}"
        format = "raw"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-raw-opt", 24000).await;
    send_frames(&mut ws, 0..3).await;

    wait_for("both raw vendor messages in the results file", || {
        read_records(&part).len() == 2
    })
    .await;
    ws.close(None).await.unwrap();
    wait_for("raw file published on close", || {
        out.exists() && !part.exists()
    })
    .await;
    // Give close time to settle and confirm no session.end was appended.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let records = read_records(&out);
    assert_eq!(
        records.len(),
        2,
        "raw mode emits no session.start/session.end"
    );
    assert_eq!(records[0]["adapter"], "openai-realtime");
    assert_eq!(records[0]["call_id"], "call-raw-opt");
    assert_eq!(records[0]["seq"], 0);
    assert_eq!(records[0]["offset_ms"], 0);
    assert_eq!(records[0]["resumed"], false);
    assert_eq!(records[0]["message"]["type"], "session.created");
    assert_eq!(records[1]["message"], "plain text, not json");
}

#[tokio::test]
async fn http_webhook_receives_normalized_events_with_demarc_headers_and_auth() {
    let (down_addr, _audio) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
        DEEPGRAM_FINAL_2.to_string(),
    ])
    .await;
    let (http_addr, mut posts) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "http://{http_addr}/hook"
        auth_header = "Authorization: Bearer hook-secret"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-res-http", 16000).await;
    send_frames(&mut ws, 0..3).await;

    let mut received = Vec::new();
    for _ in 0..3 {
        let req = tokio::time::timeout(Duration::from_secs(5), posts.recv())
            .await
            .expect("a POST within 5s")
            .unwrap();
        received.push(req);
    }

    ws.close(None).await.unwrap();

    let end_req = tokio::time::timeout(Duration::from_secs(5), posts.recv())
        .await
        .expect("session.end POST within 5s")
        .unwrap();
    received.push(end_req);

    let expected_events = [
        "session.start",
        "transcript.final",
        "transcript.final",
        "session.end",
    ];
    for (req, expected_event) in received.iter().zip(expected_events) {
        assert_eq!(req.headers["content-type"], "application/json");
        assert_eq!(req.headers["authorization"], "Bearer hook-secret");
        assert_eq!(req.headers["x-demarc-call-id"], "call-res-http");
        assert_eq!(req.headers["x-demarc-adapter"], "deepgram");
        assert_eq!(req.headers["x-demarc-event"], expected_event);
        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body["event"], expected_event);
        assert_eq!(body["call_id"], "call-res-http");
        assert_eq!(body["adapter"], "deepgram");
    }

    let first_final: serde_json::Value = serde_json::from_slice(&received[1].body).unwrap();
    assert_eq!(first_final["text"], "hello");
    let second_final: serde_json::Value = serde_json::from_slice(&received[2].body).unwrap();
    assert_eq!(second_final["text"], "hello world");
    let end_body: serde_json::Value = serde_json::from_slice(&received[3].body).unwrap();
    assert_eq!(end_body["dropped_results"], 0);
}

#[tokio::test]
async fn multi_sink_fan_out_delivers_normalized_and_raw_simultaneously() {
    let (down_addr, _audio) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
    ])
    .await;
    let (http_addr, mut posts) = start_mock_http(|_, _| 200).await;
    let dir = tempfile::tempdir().unwrap();
    let raw_out = dir.path().join("call-fanout.raw.ndjson");
    let raw_part = dir.path().join("call-fanout.raw.ndjson.part");
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"

        [[adapter.results]]
        url = "http://{http_addr}/hook"

        [[adapter.results]]
        dir = "{}"
        filename_template = "{{call_id}}.raw.ndjson"
        format = "raw"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-fanout", 16000).await;
    send_frames(&mut ws, 0..3).await;

    // Normalized HTTP sink defaults to include_partials = false: receives session.start
    // and transcript.final (filtering out DEEPGRAM_INTERIM) while live.
    let mut http_reqs = Vec::new();
    for _ in 0..2 {
        let req = tokio::time::timeout(Duration::from_secs(5), posts.recv())
            .await
            .expect("normalized POST within 5s")
            .unwrap();
        http_reqs.push(req);
    }
    // Raw dir sink simultaneously receives both raw vendor messages without lifecycle events.
    wait_for("both raw messages in dir sink", || {
        read_records(&raw_part).len() == 2
    })
    .await;

    ws.close(None).await.unwrap();

    let end_req = tokio::time::timeout(Duration::from_secs(5), posts.recv())
        .await
        .expect("session.end POST within 5s")
        .unwrap();
    http_reqs.push(end_req);

    wait_for("raw fanout file published on close", || {
        read_records(&raw_out).len() == 2 && !raw_part.exists()
    })
    .await;
    // Confirm no extra normalized events (like interim or duplicate end) or raw lifecycle events arrived.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(posts.try_recv().is_err(), "unexpected extra HTTP POSTs");

    let expected_http_events = ["session.start", "transcript.final", "session.end"];
    for (req, expected_event) in http_reqs.iter().zip(expected_http_events) {
        assert_eq!(req.headers["x-demarc-call-id"], "call-fanout");
        assert_eq!(req.headers["x-demarc-adapter"], "deepgram");
        assert_eq!(req.headers["x-demarc-event"], expected_event);
        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body["event"], expected_event);
        assert_eq!(body["call_id"], "call-fanout");
        assert_eq!(body["adapter"], "deepgram");
    }
    let final_body: serde_json::Value = serde_json::from_slice(&http_reqs[1].body).unwrap();
    assert_eq!(final_body["text"], "hello");
    let end_body: serde_json::Value = serde_json::from_slice(&http_reqs[2].body).unwrap();
    assert_eq!(end_body["dropped_results"], 0);

    let raw_records = read_records(&raw_out);
    assert_eq!(
        raw_records.len(),
        2,
        "raw sink must emit only the 2 vendor messages and no lifecycle events"
    );
    assert_eq!(raw_records[0]["call_id"], "call-fanout");
    assert_eq!(raw_records[0]["adapter"], "deepgram");
    assert_eq!(raw_records[0]["message"]["is_final"], false);
    assert_eq!(
        raw_records[0]["message"]["channel"]["alternatives"][0]["transcript"],
        "hel"
    );
    assert_eq!(raw_records[1]["message"]["is_final"], true);
    assert_eq!(
        raw_records[1]["message"]["channel"]["alternatives"][0]["transcript"],
        "hello"
    );
}

#[tokio::test]
async fn a_failing_http_sink_is_retried_a_bounded_number_of_times_and_audio_still_flows() {
    let (down_addr, mut events) = start_mock_vendor(vec![DEEPGRAM_FINAL_1.to_string()]).await;
    let (http_addr, mut posts) = start_mock_http(|_, _| 500).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "http://{http_addr}/hook"
        format = "raw"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-res-4", 16000).await;
    send_frames(&mut ws, 0..5).await;

    // Audio is not held up by the failing sink.
    let audio = collect_binary(&mut events, 5).await;
    assert_eq!(audio.len(), 5);

    // The one record is attempted 3 times in all (0.25 s + 0.5 s of pauses), then dropped.
    let mut attempts = 0;
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(2500), posts.recv()).await {
        attempts += 1;
    }
    assert_eq!(attempts, 3, "retries are bounded, not endless");
    ws.close(None).await.unwrap();
}

#[tokio::test]
async fn a_hanging_http_sink_never_holds_up_audio() {
    // More vendor messages than the results queue holds, sent to an endpoint that accepts
    // connections and never answers.
    let replies = (0..20)
        .map(|i| {
            format!(
                r#"{{"type":"Results","is_final":true,"channel":{{"alternatives":[{{"transcript":"msg {i}"}}]}}}}"#
            )
        })
        .collect();
    let (down_addr, mut events) = start_mock_vendor(replies).await;
    let hole = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hole_addr = hole.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = hole.accept().await {
            held.push(sock);
        }
    });
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "http://{hole_addr}/hook"
        queue_records = 2
        timeout = "60s"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-res-5", 16000).await;
    send_frames(&mut ws, 0..50).await;

    let audio = tokio::time::timeout(Duration::from_secs(5), collect_binary(&mut events, 50))
        .await
        .expect("audio reaches the vendor while the results endpoint hangs");
    assert_eq!(audio.len(), 50);
    ws.close(None).await.unwrap();
}
