//! Generic live WebSocket results sink (`ws://`) and multi-sink fan-out latency isolation
//! integration tests: a real demarc, mock STT downstreams, and mock live WebSocket / HTTP
//! results consumers.

#[allow(dead_code)] // each test file uses a different slice of the helpers
mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use common::*;
use futures_util::{SinkExt, StreamExt};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

const DEEPGRAM_INTERIM: &str = r#"{"type":"Results","channel_index":[0,1],"start":0.0,"duration":0.5,"is_final":false,"speech_final":false,"channel":{"alternatives":[{"transcript":"hel","confidence":0.6}]}}"#;
const DEEPGRAM_FINAL_1: &str = r#"{"type":"Results","channel_index":[0,1],"start":0.0,"duration":1.25,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hello","confidence":0.95}]}}"#;
const DEEPGRAM_FINAL_2: &str = r#"{"type":"Results","channel_index":[0,1],"start":1.25,"duration":1.5,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hello world","confidence":0.99}]}}"#;
const DEEPGRAM_EMPTY: &str = r#"{"type":"Results","channel_index":[0,1],"start":2.75,"duration":0.4,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"","confidence":0.0}]}}"#;

/// One global Prometheus recorder for this test binary; tests compare counter deltas so
/// parallel tests never interfere with each other.
fn metrics_handle() -> &'static PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install recorder");
        handle
    })
}

fn counter_value(name: &str, labels: &[(&str, &str)]) -> u64 {
    let rendered = metrics_handle().render();
    for line in rendered.lines() {
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        let Some((label_part, val_part)) = rest.split_once(' ') else {
            continue;
        };
        if labels
            .iter()
            .all(|(k, v)| label_part.contains(&format!(r#"{k}="{v}""#)))
        {
            if let Ok(n) = val_part.trim().parse::<u64>() {
                return n;
            }
        }
    }
    0
}

#[derive(Debug)]
enum ConsumerEvent {
    Connected {
        conn: usize,
        headers: HashMap<String, String>,
    },
    Text {
        json: serde_json::Value,
    },
    Closed {
        code: Option<CloseCode>,
    },
}

/// Mock live WebSocket results consumer capturing upgrade headers, parsed JSON text
/// frames, and Close frame codes. Dropping `stop_tx` closes the listener and any active
/// connection immediately (simulating a consumer outage).
async fn start_mock_ws_consumer(
    bind: &str,
) -> (
    SocketAddr,
    mpsc::UnboundedReceiver<ConsumerEvent>,
    oneshot::Sender<()>,
) {
    let listener = TcpListener::bind(bind)
        .await
        .expect("bind mock ws consumer");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let conn_seq = Arc::new(AtomicUsize::new(0));
    let (conn_stop_tx, _) = tokio::sync::broadcast::channel::<()>(1);

    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => res,
            };
            let Ok((stream, _)) = accepted else {
                break;
            };
            let tx = tx.clone();
            let conn = conn_seq.fetch_add(1, Ordering::SeqCst);
            let mut conn_stop = conn_stop_tx.subscribe();
            tokio::spawn(async move {
                let tx_hdr = tx.clone();
                #[allow(clippy::result_large_err)]
                let capture = move |req: &Request, resp: Response| {
                    let headers = req
                        .headers()
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.as_str().to_lowercase(),
                                v.to_str().unwrap_or("").to_string(),
                            )
                        })
                        .collect();
                    let _ = tx_hdr.send(ConsumerEvent::Connected { conn, headers });
                    Ok(resp)
                };
                let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, capture).await else {
                    return;
                };
                loop {
                    let next = tokio::select! {
                        _ = conn_stop.recv() => {
                            let _ = ws.close(None).await;
                            break;
                        }
                        msg = ws.next() => msg,
                    };
                    match next {
                        Some(Ok(Message::Text(text))) => {
                            let json: serde_json::Value =
                                serde_json::from_str(&text).expect("consumer expects JSON text");
                            let _ = tx.send(ConsumerEvent::Text { json });
                        }
                        Some(Ok(Message::Close(frame))) => {
                            let code = frame.as_ref().map(|f| f.code);
                            let _ = ws.send(Message::Close(frame)).await;
                            let _ = tx.send(ConsumerEvent::Closed { code });
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => {
                            let _ = tx.send(ConsumerEvent::Closed { code: None });
                            break;
                        }
                    }
                }
            });
        }
        // Signal any active connections to tear down and release the listener immediately.
        let _ = conn_stop_tx.send(());
        drop(listener);
    });

    (addr, rx, stop_tx)
}

/// Mock Deepgram server that emits `replies` on the first audio frame, tracks connection
/// count, and closes cleanly on `CloseStream`.
async fn start_mock_deepgram(
    replies: Vec<String>,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    mpsc::UnboundedReceiver<Vec<u8>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_task = conn_count.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            conn_count_task.fetch_add(1, Ordering::SeqCst);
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
    (addr, conn_count, rx)
}

/// Mock Deepgram server whose outbound vendor messages are pushed on demand via the
/// returned `UnboundedSender<String>`, allowing tests to inject transcripts at exact
/// points in a call (mid-call outages, latency isolation bursts).
async fn start_controllable_deepgram() -> (
    SocketAddr,
    mpsc::UnboundedSender<String>,
    mpsc::UnboundedReceiver<Vec<u8>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (push_tx, push_rx) = mpsc::unbounded_channel::<String>();
    let (audio_tx, audio_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let push_rx = Arc::new(tokio::sync::Mutex::new(push_rx));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let audio_tx = audio_tx.clone();
            let push_rx = push_rx.clone();
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                let mut rx = push_rx.lock().await;
                loop {
                    tokio::select! {
                        Some(text) = rx.recv() => {
                            if ws.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        msg = ws.next() => match msg {
                            Some(Ok(Message::Binary(data))) => {
                                let _ = audio_tx.send(data.to_vec());
                            }
                            Some(Ok(Message::Text(text))) if text.contains("CloseStream") => {
                                let _ = ws.send(Message::Close(None)).await;
                                break;
                            }
                            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                            _ => {}
                        }
                    }
                }
            });
        }
    });
    (addr, push_tx, audio_rx)
}

async fn recv_consumer(rx: &mut mpsc::UnboundedReceiver<ConsumerEvent>) -> ConsumerEvent {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("consumer event within 5s")
        .expect("consumer channel open")
}

#[tokio::test]
async fn live_normalized_ws_delivery_headers_events_and_normal_close() {
    let error = r#"{"type":"error","event_id":"e1","error":{"type":"invalid_request_error","code":"bad_param","message":"bad input","param":null}}"#;
    let (down_addr, _vendor_events) = start_mock_vendor(vec![
        r#"{"type":"session.created"}"#.to_string(),
        r#"{"type":"input_audio_buffer.speech_started","audio_start_ms":500,"item_id":"turn_1"}"#
            .to_string(),
        r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":1800,"item_id":"turn_1"}"#
            .to_string(),
        r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"turn_1","delta":"hel"}"#
            .to_string(),
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"turn_1","transcript":"hello there","languages":[{"code":"en"}]}"#
            .to_string(),
        error.to_string(),
    ])
    .await;
    let (ws_addr, mut consumer_rx, _stop) = start_mock_ws_consumer("127.0.0.1:0").await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "k"
        url = "ws://{down_addr}/v1/realtime"
        [adapter.results]
        url = "ws://{ws_addr}/live"
        auth_header = "Authorization: Bearer live-secret"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-ws-live", 24000).await;
    send_frames(&mut ws, 0..3).await;

    // Upgrade request carries routing + auth headers before the first frame arrives.
    let ConsumerEvent::Connected { conn, headers } = recv_consumer(&mut consumer_rx).await else {
        panic!("expected Connected first");
    };
    assert_eq!(conn, 0);
    assert_eq!(headers["x-demarc-call-id"], "call-ws-live");
    assert_eq!(headers["x-demarc-adapter"], "openai-realtime");
    assert_eq!(headers["authorization"], "Bearer live-secret");

    // Live events arrive in order with default `include_partials = true` for `ws://`.
    let mut live_events = Vec::new();
    for _ in 0..4 {
        match recv_consumer(&mut consumer_rx).await {
            ConsumerEvent::Text { json, .. } => live_events.push(json),
            other => panic!("expected Text event, got {other:?}"),
        }
    }

    // End the call and expect `session.end` followed by RFC 6455 Close 1000.
    ws.close(None).await.unwrap();

    let end_json = match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected session.end Text, got {other:?}"),
    };
    let close_code = match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Closed { code, .. } => code,
        other => panic!("expected Closed after session.end, got {other:?}"),
    };

    let names: Vec<&str> = live_events
        .iter()
        .chain(std::iter::once(&end_json))
        .map(|v| v["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "session.start",
            "transcript.delta",
            "transcript.final",
            "vendor.error",
            "session.end",
        ]
    );

    assert_eq!(live_events[0]["call_id"], "call-ws-live");
    assert_eq!(live_events[0]["adapter"], "openai-realtime");
    assert_eq!(live_events[0]["sample_rate"], 24000);
    assert_eq!(live_events[0]["channels"], 1);

    assert_eq!(live_events[1]["text"], "hel");
    assert_eq!(live_events[1]["turn_id"], "turn_1");
    assert_eq!(live_events[1]["start_ms"], 500);

    assert_eq!(live_events[2]["text"], "hello there");
    assert_eq!(live_events[2]["start_ms"], 500);
    assert_eq!(live_events[2]["end_ms"], 1800);
    assert_eq!(live_events[2]["turn_id"], "turn_1");
    assert_eq!(live_events[2]["language"], "en");

    assert_eq!(live_events[3]["error_type"], "invalid_request_error");
    assert_eq!(live_events[3]["code"], "bad_param");
    assert_eq!(live_events[3]["message"], "bad input");

    assert_eq!(end_json["call_id"], "call-ws-live");
    assert_eq!(end_json["adapter"], "openai-realtime");
    assert_eq!(end_json["dropped_results"], 0);
    assert!(end_json["duration_ms"].is_u64());
    assert_eq!(close_code, Some(CloseCode::Normal));
}

#[tokio::test]
async fn include_partials_false_suppresses_deltas_on_ws_sink() {
    let (down_addr, _conns, _audio) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
        DEEPGRAM_EMPTY.to_string(),
        DEEPGRAM_FINAL_2.to_string(),
    ])
    .await;
    let (ws_addr, mut consumer_rx, _stop) = start_mock_ws_consumer("127.0.0.1:0").await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "ws://{ws_addr}/live"
        include_partials = false
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-ws-no-partials", 16000).await;
    send_frames(&mut ws, 0..3).await;

    assert!(matches!(
        recv_consumer(&mut consumer_rx).await,
        ConsumerEvent::Connected { .. }
    ));

    let mut received = Vec::new();
    for _ in 0..3 {
        match recv_consumer(&mut consumer_rx).await {
            ConsumerEvent::Text { json, .. } => received.push(json),
            other => panic!("expected Text event, got {other:?}"),
        }
    }

    ws.close(None).await.unwrap();

    match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Text { json, .. } => received.push(json),
        other => panic!("expected session.end Text, got {other:?}"),
    }
    let close = recv_consumer(&mut consumer_rx).await;
    assert!(
        matches!(
            close,
            ConsumerEvent::Closed {
                code: Some(CloseCode::Normal),
                ..
            }
        ),
        "expected Close 1000, got {close:?}"
    );

    let names: Vec<&str> = received
        .iter()
        .map(|v| v["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "session.start",
            "transcript.final",
            "transcript.final",
            "session.end",
        ]
    );
    assert!(
        !names.contains(&"transcript.delta"),
        "include_partials = false must emit zero deltas"
    );
    assert_eq!(received[1]["text"], "hello");
    assert_eq!(received[2]["text"], "hello world");
    assert_eq!(received[3]["dropped_results"], 0);
}

#[tokio::test]
async fn downed_ws_consumer_counts_ws_failed_and_never_stalls_audio() {
    // Ensure global metrics recorder is installed before starting demarc.
    let _ = metrics_handle();
    let before = counter_value(
        "demarc_results_dropped_total",
        &[("reason", "ws_failed"), ("adapter", "deepgram")],
    );

    // Reserve an unbound port so connections are actively refused.
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_ws_addr = unused.local_addr().unwrap();
    drop(unused);

    let (down_addr, _conns, mut audio_rx) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
        DEEPGRAM_FINAL_2.to_string(),
    ])
    .await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "ws://{dead_ws_addr}/live"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-ws-down", 16000).await;
    send_frames(&mut ws, 0..20).await;

    // Audio delivery to the STT downstream must never be stalled by a downed results consumer.
    for _ in 0..20 {
        tokio::time::timeout(Duration::from_secs(2), audio_rx.recv())
            .await
            .expect("binary frame within 2s while ws results consumer is down")
            .unwrap();
    }

    ws.close(None).await.unwrap();

    wait_for("ws_failed metric increment", || {
        counter_value(
            "demarc_results_dropped_total",
            &[("reason", "ws_failed"), ("adapter", "deepgram")],
        ) > before
    })
    .await;
}

#[tokio::test]
async fn ws_consumer_mid_call_drop_reconnects_after_backoff_and_reports_dropped_results() {
    let (down_addr, push_tx, mut audio_rx) = start_controllable_deepgram().await;
    let (ws_addr, mut consumer_rx1, stop1) = start_mock_ws_consumer("127.0.0.1:0").await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"
        [adapter.results]
        url = "ws://{ws_addr}/live"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-ws-reconnect", 16000).await;
    send_frames(&mut ws, 0..2).await;

    // Confirm audio reached the mock vendor so the vendor WS connection is open.
    tokio::time::timeout(Duration::from_secs(2), audio_rx.recv())
        .await
        .expect("initial audio frame")
        .unwrap();

    assert!(matches!(
        recv_consumer(&mut consumer_rx1).await,
        ConsumerEvent::Connected { .. }
    ));
    let start_ev = match recv_consumer(&mut consumer_rx1).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected session.start, got {other:?}"),
    };
    assert_eq!(start_ev["event"], "session.start");

    // First transcript delivered before outage.
    push_tx.send(DEEPGRAM_FINAL_1.to_string()).unwrap();
    let first_tx = match recv_consumer(&mut consumer_rx1).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected first transcript, got {other:?}"),
    };
    assert_eq!(first_tx["text"], "hello");

    // Tear down consumer #1 completely (closes active WS and unbinds the port).
    drop(stop1);
    // Give the listener teardown and WsWriter's background reader time to observe close.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Send two transcripts while consumer is down: they fail/drop and arm backoff.
    push_tx
        .send(
            r#"{"type":"Results","channel_index":[0,1],"start":2.0,"duration":0.5,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"lost-1","confidence":0.9}]}}"#
                .to_string(),
        )
        .unwrap();
    push_tx
        .send(
            r#"{"type":"Results","channel_index":[0,1],"start":2.5,"duration":0.5,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"lost-2","confidence":0.9}]}}"#
                .to_string(),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Bring consumer #2 back up on the exact same address, wait past the 100 ms initial
    // reconnect backoff, and push a new transcript.
    let (_addr2, mut consumer_rx2, _stop2) = start_mock_ws_consumer(&ws_addr.to_string()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    push_tx.send(DEEPGRAM_FINAL_2.to_string()).unwrap();

    let ConsumerEvent::Connected { headers, .. } = recv_consumer(&mut consumer_rx2).await else {
        panic!("expected reconnect on consumer #2");
    };
    assert_eq!(headers["x-demarc-call-id"], "call-ws-reconnect");
    assert_eq!(headers["x-demarc-adapter"], "deepgram");

    let resumed_tx = match recv_consumer(&mut consumer_rx2).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected post-reconnect transcript, got {other:?}"),
    };
    assert_eq!(resumed_tx["event"], "transcript.final");
    assert_eq!(resumed_tx["text"], "hello world");

    // End call: consumer #2 receives `session.end` reporting the outage drops + Close 1000.
    ws.close(None).await.unwrap();

    let end_ev = match recv_consumer(&mut consumer_rx2).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected session.end on consumer #2, got {other:?}"),
    };
    assert_eq!(end_ev["event"], "session.end");
    assert!(
        end_ev["dropped_results"].as_u64().unwrap() >= 1,
        "dropped_results must reflect outage drops, got: {end_ev}"
    );
    let close = recv_consumer(&mut consumer_rx2).await;
    assert!(
        matches!(
            close,
            ConsumerEvent::Closed {
                code: Some(CloseCode::Normal),
                ..
            }
        ),
        "expected Close 1000 after reconnect, got {close:?}"
    );
}

#[tokio::test]
async fn multi_sink_fan_out_delivers_live_partials_to_ws_and_finals_only_to_http_over_one_stt_connection(
) {
    let (down_addr, conn_count, _audio) = start_mock_deepgram(vec![
        DEEPGRAM_INTERIM.to_string(),
        DEEPGRAM_FINAL_1.to_string(),
        DEEPGRAM_FINAL_2.to_string(),
    ])
    .await;
    let (ws_addr, mut consumer_rx, _stop) = start_mock_ws_consumer("127.0.0.1:0").await;
    let (http_addr, mut posts) = start_mock_http(|_, _| 200).await;

    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"

        [[adapter.results]]
        url = "http://{http_addr}/hook"

        [[adapter.results]]
        url = "ws://{ws_addr}/live"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-fanout-ws-http", 16000).await;
    send_frames(&mut ws, 0..3).await;

    // Live WS consumer receives session.start + delta + 2 finals while call is active.
    assert!(matches!(
        recv_consumer(&mut consumer_rx).await,
        ConsumerEvent::Connected { .. }
    ));
    let mut ws_events = Vec::new();
    for _ in 0..4 {
        match recv_consumer(&mut consumer_rx).await {
            ConsumerEvent::Text { json, .. } => ws_events.push(json),
            other => panic!("expected live WS event, got {other:?}"),
        }
    }

    // HTTP sink receives session.start + 2 finals (no partials by default).
    let mut http_events = Vec::new();
    for _ in 0..3 {
        let req = tokio::time::timeout(Duration::from_secs(5), posts.recv())
            .await
            .expect("HTTP POST within 5s")
            .unwrap();
        http_events.push(req);
    }

    ws.close(None).await.unwrap();

    // Both sinks receive session.end; WS also gets Close 1000.
    match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Text { json, .. } => ws_events.push(json),
        other => panic!("expected WS session.end, got {other:?}"),
    }
    assert!(matches!(
        recv_consumer(&mut consumer_rx).await,
        ConsumerEvent::Closed {
            code: Some(CloseCode::Normal),
            ..
        }
    ));
    let http_end = tokio::time::timeout(Duration::from_secs(5), posts.recv())
        .await
        .expect("HTTP session.end POST within 5s")
        .unwrap();
    http_events.push(http_end);

    assert_eq!(
        conn_count.load(Ordering::SeqCst),
        1,
        "fan-out must reuse a single STT vendor connection"
    );

    let ws_names: Vec<&str> = ws_events
        .iter()
        .map(|v| v["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        ws_names,
        [
            "session.start",
            "transcript.delta",
            "transcript.final",
            "transcript.final",
            "session.end",
        ]
    );

    let http_names: Vec<&str> = http_events
        .iter()
        .map(|r| r.headers["x-demarc-event"].as_str())
        .collect();
    assert_eq!(
        http_names,
        [
            "session.start",
            "transcript.final",
            "transcript.final",
            "session.end",
        ]
    );
}

#[tokio::test]
async fn fan_out_latency_isolation_hanging_http_sink_does_not_delay_live_ws_delivery() {
    let (down_addr, push_tx, mut audio_rx) = start_controllable_deepgram().await;
    let (ws_addr, mut consumer_rx, _stop) = start_mock_ws_consumer("127.0.0.1:0").await;

    // Deliberately hanging HTTP sink: accepts TCP connections and never answers.
    let hole = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hole_addr = hole.local_addr().unwrap();
    let (http_accepted_tx, http_accepted_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut held = Vec::new();
        let mut notify = Some(http_accepted_tx);
        while let Ok((sock, _)) = hole.accept().await {
            if let Some(tx) = notify.take() {
                let _ = tx.send(());
            }
            held.push(sock);
        }
    });

    // Configure hanging HTTP sink first and live WS sink second on the same STT adapter.
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "k"
        url = "ws://{down_addr}/v1/listen"

        [[adapter.results]]
        url = "http://{hole_addr}/hanging-hook"
        queue_records = 4
        timeout = "30s"

        [[adapter.results]]
        url = "ws://{ws_addr}/live"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-latency-iso", 16000).await;
    send_frames(&mut ws, 0..1).await;

    // Wait until the audio pipeline is open, WS consumer got `session.start`, AND the HTTP
    // sink is actively stalled mid-POST on `session.start`.
    tokio::time::timeout(Duration::from_secs(2), audio_rx.recv())
        .await
        .expect("initial audio frame")
        .unwrap();
    assert!(matches!(
        recv_consumer(&mut consumer_rx).await,
        ConsumerEvent::Connected { .. }
    ));
    let start_ev = match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected session.start on live WS, got {other:?}"),
    };
    assert_eq!(start_ev["event"], "session.start");
    tokio::time::timeout(Duration::from_secs(2), http_accepted_rx)
        .await
        .expect("hanging HTTP sink accepted connection for session.start")
        .unwrap();

    // Send a burst of 20 vendor transcripts (exceeding the HTTP sink's queue_records = 4)
    // alongside 20 audio frames while the HTTP sink is completely stalled.
    const BURST: usize = 20;
    let burst_start = Instant::now();
    for i in 0..BURST {
        let is_final = i % 2 == 1;
        let msg = format!(
            r#"{{"type":"Results","channel_index":[0,1],"start":{start},"duration":0.2,"is_final":{is_final},"speech_final":{is_final},"channel":{{"alternatives":[{{"transcript":"word-{i}","confidence":0.95}}]}}}}"#,
            start = i as f64 * 0.2
        );
        push_tx.send(msg).unwrap();
    }
    send_frames(&mut ws, 1..1 + BURST).await;

    // Every single transcript must arrive on the live WS consumer promptly (well under
    // 250 ms, completely unaffected by the hanging HTTP sink's 30 s timeout).
    for i in 0..BURST {
        let ev = match recv_consumer(&mut consumer_rx).await {
            ConsumerEvent::Text { json, .. } => json,
            other => panic!("expected burst event {i}, got {other:?}"),
        };
        let expected_event = if i % 2 == 1 {
            "transcript.final"
        } else {
            "transcript.delta"
        };
        assert_eq!(ev["event"], expected_event);
        assert_eq!(ev["text"], format!("word-{i}"));
    }
    let burst_elapsed = burst_start.elapsed();
    assert!(
        burst_elapsed < Duration::from_millis(250),
        "live WS burst took {burst_elapsed:?}; hanging HTTP sink must not delay WS delivery"
    );

    // Audio delivery also continued unimpeded.
    for _ in 0..BURST {
        tokio::time::timeout(Duration::from_secs(2), audio_rx.recv())
            .await
            .expect("audio frame delivered unimpeded")
            .unwrap();
    }

    // Closing the call still delivers `session.end` + Close 1000 to the live WS consumer
    // without waiting for the hanging HTTP sink's 30 s timeout.
    ws.close(None).await.unwrap();
    let end_ev = match recv_consumer(&mut consumer_rx).await {
        ConsumerEvent::Text { json, .. } => json,
        other => panic!("expected session.end on live WS, got {other:?}"),
    };
    assert_eq!(end_ev["event"], "session.end");
    assert_eq!(end_ev["dropped_results"], 0);
    assert!(matches!(
        recv_consumer(&mut consumer_rx).await,
        ConsumerEvent::Closed {
            code: Some(CloseCode::Normal),
            ..
        }
    ));
}
