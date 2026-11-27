//! End-to-end tests: a real demarc server on an ephemeral port, clients speaking the
//! sender's wire protocol, and mock downstreams standing in for vendors. What the post
//! calls the production checklist — translation, backpressure, reconnect, fan-out,
//! admission control — each gets exercised here over real sockets.

mod common;

use std::sync::OnceLock;
use std::time::Duration;

use base64::Engine;
use common::*;
use futures_util::{SinkExt, StreamExt};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn file_adapter_records_a_bit_exact_wav() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [buffer]
        overflow = "buffer"
        [[adapter]]
        type = "file"
        dir = "{}"
        format = "wav"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-wav-1", 8000).await;
    send_frames(&mut ws, 0..50).await;
    ws.close(None).await.unwrap();

    let path = dir.path().join("call-wav-1.wav");
    wait_for("finalized WAV", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 50 * 160)
            .unwrap_or(false)
    })
    .await;

    let mut reader = hound::WavReader::open(&path).unwrap();
    assert_eq!(reader.spec().sample_rate, 8000);
    assert_eq!(reader.spec().channels, 1);
    let samples: Vec<i16> = reader.samples::<i16>().map(Result::unwrap).collect();
    let expected: Vec<i16> = (0..50 * 160).map(|n| n as i16).collect();
    assert_eq!(samples, expected, "recorded audio must be bit-exact");
}

#[tokio::test]
async fn websocket_adapter_replays_the_senders_wire_protocol() {
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "websocket"
        url = "ws://{down_addr}/ingest"
        auth_header = "Authorization: Bearer test-token"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-ws-1", 8000).await;
    send_frames(&mut ws, 0..10).await;
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(500)).await;

    let MockEvent::Connected { uri, headers, .. } = &evs[0] else {
        panic!(
            "first event must be the downstream connection, got {:?}",
            evs[0]
        );
    };
    assert_eq!(uri, "/ingest");
    assert_eq!(
        headers.get("authorization").map(String::as_str),
        Some("Bearer test-token"),
        "auth_header must reach the downstream handshake"
    );

    // Wire protocol replay: metadata text frame first, then the binary frames.
    let MockEvent::Text { text, .. } = &evs[1] else {
        panic!("metadata text frame must precede audio, got {:?}", evs[1]);
    };
    let meta: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(meta["call_id"], "call-ws-1");
    assert_eq!(meta["source"], "integration-test"); // unknown fields forwarded intact

    let frames: Vec<&Vec<u8>> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Binary { data, .. } => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(frames.len(), 10, "all frames must be forwarded");
    assert_eq!(frames[0], &l16_frame(0));
    assert_eq!(frames[9], &l16_frame(9));
}

#[tokio::test]
async fn fan_out_delivers_the_same_audio_to_two_downstreams() {
    let dir = tempfile::tempdir().unwrap();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "websocket"
        url = "ws://{down_addr}/stt"

        [[adapter]]
        type = "file"
        dir = "{}"
        format = "wav"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-fan-1", 8000).await;
    send_frames(&mut ws, 0..20).await;
    ws.close(None).await.unwrap();

    // Both consumers, one call: the recorder gets a complete WAV...
    let path = dir.path().join("call-fan-1.wav");
    wait_for("fan-out WAV", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 20 * 160)
            .unwrap_or(false)
    })
    .await;

    // ...and the live consumer gets every frame too.
    let evs = collect_events(&mut events, Duration::from_millis(500)).await;
    let n_binary = evs
        .iter()
        .filter(|e| matches!(e, MockEvent::Binary { .. }))
        .count();
    assert_eq!(n_binary, 20);
}

#[tokio::test]
async fn reconnects_with_backoff_after_the_downstream_drops_mid_call() {
    // The mock severs each connection (no close frame) after 5 binary frames.
    let (down_addr, mut events) = start_mock_downstream(Some(5)).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "websocket"
        url = "ws://{down_addr}/flaky"
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-flaky-1", 8000).await;
    // Pace frames so the outage happens mid-stream, like live audio would.
    for k in 0..30 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(700)).await;
    let connections: Vec<usize> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Connected { conn, .. } => Some(*conn),
            _ => None,
        })
        .collect();
    assert!(
        connections.len() >= 2,
        "adapter must reconnect after the downstream drop (saw {} connection(s))",
        connections.len()
    );

    // Audio kept flowing on the new connection(s): later frames arrive after the drop.
    let last_conn = *connections.last().unwrap();
    let frames_on_last: Vec<i16> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Binary { conn, data } if *conn == last_conn => {
                Some(i16::from_le_bytes([data[0], data[1]])) // first sample = k*160
            }
            _ => None,
        })
        .collect();
    assert!(
        !frames_on_last.is_empty(),
        "reconnected connection must carry audio"
    );
    assert!(
        frames_on_last.iter().any(|&s| s >= 5 * 160),
        "post-outage frames must reach the downstream, got first samples {frames_on_last:?}"
    );
}

/// After a reconnect the downstream is told, in the replayed metadata, that the stream
/// resumed and where in the call the new connection starts.
#[tokio::test]
async fn websocket_replays_metadata_with_resume_position_after_a_reconnect() {
    let (down_addr, mut events) = start_mock_downstream(Some(5)).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "websocket"
        url = "ws://{down_addr}/flaky"
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-resume-1", 8000).await;
    for k in 0..30 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(700)).await;
    let texts: Vec<(usize, serde_json::Value)> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Text { conn, text } => Some((*conn, serde_json::from_str(text).unwrap())),
            _ => None,
        })
        .collect();
    assert!(
        texts.len() >= 2,
        "expected a replayed metadata frame, got {texts:?}"
    );

    let (_, first) = &texts[0];
    assert_eq!(first["call_id"], "call-resume-1");
    assert_eq!(
        first["source"], "integration-test",
        "sender fields are kept"
    );
    assert_eq!(first["seq"], 0);
    assert_eq!(first["offset_ms"], 0);
    assert!(
        first.get("resumed").is_none(),
        "the first connection is not a resume"
    );

    // 5 frames (100 ms) were delivered before the cut, so the new connection starts at
    // or after 100 ms; there are only 30 frames (600 ms) in all. Frames are 20 ms.
    let (_, second) = &texts[1];
    assert_eq!(second["call_id"], "call-resume-1");
    assert_eq!(second["seq"], 1);
    assert_eq!(second["resumed"], true);
    let offset = second["offset_ms"].as_u64().unwrap();
    assert!(
        (100..=600).contains(&offset),
        "implausible offset_ms {offset}"
    );
    assert_eq!(offset % 20, 0, "offset must fall on a frame boundary");
}

/// `buffer` holds what the downstream can't take yet, in demarc: while the downstream is
/// unreachable the frames wait in the queue (within `max_queue_bytes`) and all of them
/// arrive, in order, once it comes up.
#[tokio::test]
async fn buffer_policy_loses_no_frames_while_the_downstream_is_briefly_down() {
    const FRAMES: usize = 60;

    // Refused connections until we bring the vendor up on this very port.
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down_port = reserved.local_addr().unwrap().port();
    drop(reserved);

    let g = start_demarc(&format!(
        r#"
        [buffer]
        overflow = "buffer"
        [[adapter]]
        type = "websocket"
        url = "ws://127.0.0.1:{down_port}/ingest"
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-buffer-1", 8000).await;
    send_frames(&mut ws, 0..FRAMES).await;

    tokio::time::sleep(Duration::from_millis(500)).await;
    let (_, mut events) = start_mock_downstream_at(&format!("127.0.0.1:{down_port}"), None).await;
    ws.close(None).await.unwrap();

    let received = collect_binary(&mut events, FRAMES).await;
    let expected: Vec<Vec<u8>> = (0..FRAMES).map(l16_frame).collect();
    assert_eq!(
        received.len(),
        FRAMES,
        "buffer policy must deliver every frame that fits in the queue"
    );
    assert_eq!(
        received, expected,
        "frames must arrive complete and in order"
    );
}

/// Past `max_queue_bytes` the `buffer` policy drops the *new* frames and keeps reading the
/// sender, so nothing backs up into FreeSWITCH. What was queued is delivered first, then
/// live audio resumes with no backlog behind it.
#[tokio::test]
async fn buffer_policy_drops_new_frames_past_its_limit_and_keeps_reading() {
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down_port = reserved.local_addr().unwrap().port();
    drop(reserved);

    // A 320-byte frame costs 384 bytes of queue, so 1 KiB holds two of them.
    let g = start_demarc_with_server(
        &format!(
            r#"
        [buffer]
        overflow = "buffer"
        max_queue_bytes = "1KiB"
        [[adapter]]
        type = "websocket"
        url = "ws://127.0.0.1:{down_port}/ingest"
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
        ),
        "max_message_bytes = \"1KiB\"",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-buffer-2", 8000).await;
    send_frames(&mut ws, 0..50).await;
    tokio::time::sleep(Duration::from_millis(300)).await; // read (and mostly dropped)

    let (_, mut events) = start_mock_downstream_at(&format!("127.0.0.1:{down_port}"), None).await;
    // Wait for the two queued frames, so the next ones are live.
    let queued = collect_binary(&mut events, 2).await;
    assert_eq!(
        queued,
        [l16_frame(0), l16_frame(1)],
        "the head of the stall is kept"
    );

    // Live frames, one at a time as a real sender paces them (the queue holds only two).
    let mut live = Vec::new();
    for k in 50..55 {
        send_frames(&mut ws, k..k + 1).await;
        live.extend(collect_binary(&mut events, 1).await);
    }
    ws.close(None).await.unwrap();
    let expected: Vec<Vec<u8>> = (50..55).map(l16_frame).collect();
    assert_eq!(
        live, expected,
        "frames 2..50 were dropped in demarc, not left in the socket"
    );
}

#[tokio::test]
async fn max_sessions_rejects_at_admission_never_on_live_calls() {
    let dir = tempfile::tempdir().unwrap();
    // max_sessions lives under [server], which start_demarc owns — build this one by hand.
    let env: std::collections::HashMap<String, String> = Default::default();
    let cfg = demarc::config::Config::from_toml(
        &format!(
            r#"
            [server]
            listen = "127.0.0.1:0"
            max_sessions = 1
            [metrics]
            listen = ""
            [[adapter]]
            type = "file"
            dir = "{}"
            "#,
            dir.path().display()
        ),
        &env,
    )
    .unwrap();
    let server = demarc::server::Server::bind(cfg).await.unwrap();
    let addr = server.local_addr;
    let (_shutdown, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(server.run(rx));

    // First session occupies the only slot.
    let mut first = connect_sender(addr, "/audio").await;
    send_metadata(&mut first, "call-a", 8000).await;
    send_frames(&mut first, 0..2).await;
    tokio::time::sleep(Duration::from_millis(100)).await; // let admission land

    // Second connection must be turned away at HTTP upgrade with 503, not queued and not served.
    let err = tokio_tungstenite::connect_async(format!("ws://{addr}/audio"))
        .await
        .expect_err("server must refuse the over-capacity upgrade");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(
                resp.status(),
                tokio_tungstenite::tungstenite::http::StatusCode::SERVICE_UNAVAILABLE,
                "expected HTTP 503 Service Unavailable"
            );
        }
        other => panic!("expected HTTP 503 refusal, got {other:?}"),
    }

    // The live call is untouched by the rejection.
    send_frames(&mut first, 2..4).await;
    first.close(None).await.unwrap();
    let path = dir.path().join("call-a.wav");
    wait_for("first session's WAV", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 4 * 160)
            .unwrap_or(false)
    })
    .await;

    // Once the live call ends, capacity recovers (the 503 refusal did not leak a slot).
    drop(first);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut third = loop {
        match tokio_tungstenite::connect_async(format!("ws://{addr}/audio")).await {
            Ok((ws, _)) => break ws,
            Err(tokio_tungstenite::tungstenite::Error::Http(resp))
                if resp.status()
                    == tokio_tungstenite::tungstenite::http::StatusCode::SERVICE_UNAVAILABLE =>
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "slot never freed after first call ended"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(e) => panic!("unexpected connect error after capacity freed: {e}"),
        }
    };
    send_metadata(&mut third, "call-b", 8000).await;
    send_frames(&mut third, 0..2).await;
    third.close(None).await.unwrap();
    let path_b = dir.path().join("call-b.wav");
    wait_for("third session's WAV", || {
        hound::WavReader::open(&path_b)
            .map(|r| r.len() == 2 * 160)
            .unwrap_or(false)
    })
    .await;
}

#[tokio::test]
async fn deepgram_adapter_speaks_deepgrams_protocol() {
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "deepgram"
        api_key = "dg-secret"
        url = "ws://{down_addr}/v1/listen"
        model = "nova-2-phonecall"
        language = "en"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-dg-1", 16000).await;
    send_frames(&mut ws, 0..5).await;
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(500)).await;

    let MockEvent::Connected { uri, headers, .. } = &evs[0] else {
        panic!("expected connection first");
    };
    // Stream parameters travel in the URL, derived from the session's metadata.
    assert!(uri.contains("encoding=linear16"), "uri: {uri}");
    assert!(uri.contains("sample_rate=16000"), "uri: {uri}");
    assert!(uri.contains("channels=1"), "uri: {uri}");
    assert!(uri.contains("model=nova-2-phonecall"), "uri: {uri}");
    assert!(uri.contains("language=en"), "uri: {uri}");
    assert_eq!(
        headers.get("authorization").map(String::as_str),
        Some("Token dg-secret"),
        "Deepgram auth scheme is `Token`, not `Bearer`"
    );

    // Audio goes as raw binary; the session ends with an explicit CloseStream.
    let n_binary = evs
        .iter()
        .filter(|e| matches!(e, MockEvent::Binary { .. }))
        .count();
    assert_eq!(n_binary, 5);
    let close_stream = evs.iter().any(|e| {
        matches!(
            e,
            MockEvent::Text { text, .. } if text.contains("CloseStream")
        )
    });
    assert!(
        close_stream,
        "CloseStream must be sent so the final transcript flushes"
    );
}

#[tokio::test]
async fn openai_adapter_wraps_audio_in_append_events() {
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "oai-secret"
        url = "ws://{down_addr}/v1/realtime"
        transcription_model = "whisper-1"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    // Realtime wants 24 kHz mono, so only 24 kHz metadata is relayed untouched.
    send_metadata(&mut ws, "call-oai-1", 24000).await;
    send_frames(&mut ws, 0..3).await;
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(500)).await;

    let MockEvent::Connected { uri, headers, .. } = &evs[0] else {
        panic!("expected connection first");
    };
    assert!(uri.contains("intent=transcription"), "uri: {uri}");
    assert!(
        !uri.contains("model="),
        "a transcription session takes no model in the URL: {uri}"
    );
    assert_eq!(
        headers.get("authorization").map(String::as_str),
        Some("Bearer oai-secret")
    );
    assert!(
        !headers.contains_key("openai-beta"),
        "GA API: no beta header"
    );

    // The session configuration is the first message, before any audio.
    let MockEvent::Text { text: first, .. } = &evs[1] else {
        panic!(
            "expected session.update right after connect, got {:?}",
            evs[1]
        );
    };
    let first: serde_json::Value = serde_json::from_str(first).unwrap();
    assert_eq!(first["type"], "session.update");
    assert_eq!(first["session"]["type"], "transcription");
    assert_eq!(
        first["session"]["audio"]["input"]["format"]["type"],
        "audio/pcm"
    );
    assert_eq!(first["session"]["audio"]["input"]["format"]["rate"], 24000);
    assert_eq!(
        first["session"]["audio"]["input"]["transcription"]["model"],
        "whisper-1"
    );

    // No binary frames on this wire — audio must arrive base64'd inside JSON events.
    assert!(
        !evs.iter().any(|e| matches!(e, MockEvent::Binary { .. })),
        "OpenAI Realtime does not accept binary audio frames"
    );
    let appends: Vec<serde_json::Value> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Text { text, .. } => serde_json::from_str(text).ok(),
            _ => None,
        })
        .filter(|v: &serde_json::Value| v["type"] == "input_audio_buffer.append")
        .collect();
    assert_eq!(appends.len(), 3);
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(appends[0]["audio"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        decoded,
        l16_frame(0),
        "audio must round-trip through base64 exactly"
    );
}

#[tokio::test]
async fn openai_adapter_resends_session_config_first_after_a_reconnect() {
    // Each connection is severed after 3 text messages: session.update + 2 appends.
    let (down_addr, mut events) = start_mock_downstream_dropping_text(3).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "oai-secret"
        url = "ws://{down_addr}/v1/realtime"
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-oai-3", 24000).await;
    for k in 0..12 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(700)).await;
    let mut conns: Vec<usize> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Connected { conn, .. } => Some(*conn),
            _ => None,
        })
        .collect();
    conns.sort();
    assert!(
        conns.len() >= 2,
        "adapter must reconnect (saw {})",
        conns.len()
    );
    for c in conns {
        let first_text = evs.iter().find_map(|e| match e {
            MockEvent::Text { conn, text } if *conn == c => Some(text.clone()),
            _ => None,
        });
        let v: serde_json::Value = serde_json::from_str(&first_text.expect("a message")).unwrap();
        assert_eq!(
            v["type"], "session.update",
            "connection {c} must start with the session config"
        );
        assert_eq!(v["session"]["type"], "transcription");
    }
}

#[tokio::test]
async fn openai_adapter_resamples_8khz_audio_to_24khz() {
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "openai-realtime"
        api_key = "oai-secret"
        url = "ws://{down_addr}/v1/realtime"
        "#
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-oai-2", 8000).await;
    send_frames(&mut ws, 0..3).await;
    ws.close(None).await.unwrap();
    drop(g);

    let evs = collect_events(&mut events, Duration::from_millis(500)).await;
    let samples: Vec<i16> = evs
        .iter()
        .filter_map(|e| match e {
            MockEvent::Text { text, .. } => serde_json::from_str::<serde_json::Value>(text).ok(),
            _ => None,
        })
        .filter(|v| v["type"] == "input_audio_buffer.append")
        .flat_map(|v| {
            base64::engine::general_purpose::STANDARD
                .decode(v["audio"].as_str().unwrap())
                .unwrap()
        })
        .collect::<Vec<u8>>()
        .chunks_exact(2)
        .map(|b| i16::from_le_bytes([b[0], b[1]]))
        .collect();

    // 3 frames x 160 samples at 8 kHz become ~3x as many samples at 24 kHz (the
    // resampler holds back the final input sample, so a hair under).
    assert_eq!(samples.len(), 3 * (3 * 160 - 1));
    // The test audio is a rising ramp; linear interpolation keeps it rising.
    assert_eq!(samples[0], 0);
    assert!(
        samples.windows(2).all(|w| w[0] <= w[1]),
        "ramp must stay monotonic"
    );
}

#[tokio::test]
async fn a_sender_that_skips_metadata_is_still_served() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "file"
        dir = "{}"
        format = "raw"
        filename_template = "{{call_id}}.pcm"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    // Straight to binary — no metadata frame at all.
    ws.send(Message::Binary(l16_frame(0).into())).await.unwrap();
    ws.send(Message::Binary(l16_frame(1).into())).await.unwrap();
    ws.close(None).await.unwrap();

    wait_for("raw PCM under a generated call_id", || {
        std::fs::read_dir(dir.path())
            .map(|entries| {
                entries.filter_map(Result::ok).any(|e| {
                    e.file_name().to_string_lossy().starts_with("anon-")
                        && e.metadata().map(|m| m.len() == 2 * 320).unwrap_or(false)
                })
            })
            .unwrap_or(false)
    })
    .await;
}

/// A Ping ahead of the metadata used to make the session decide metadata was absent and
/// then ignore the real metadata frame as a "mid-session text frame".
#[tokio::test]
async fn a_ping_before_the_metadata_does_not_hide_the_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "file"
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    ws.send(Message::Ping(b"hello".as_slice().into()))
        .await
        .unwrap();
    ws.send(Message::Pong(Default::default())).await.unwrap();
    send_metadata(&mut ws, "call-ping-first", 8000).await;
    send_frames(&mut ws, 0..5).await;
    ws.close(None).await.unwrap();

    let path = dir.path().join("call-ping-first.wav");
    wait_for("WAV named by the call_id from the metadata", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 5 * 160)
            .unwrap_or(false)
    })
    .await;
}

/// A sender that hangs up before saying anything has no audio to record: no downstream
/// connection should be opened for it and no empty file created.
#[tokio::test]
async fn a_sender_that_closes_first_opens_no_downstream_and_creates_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "file"
        dir = "{}"
        [[adapter]]
        type = "websocket"
        url = "ws://{down_addr}/ingest"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    ws.send(Message::Ping(Default::default())).await.unwrap();
    ws.send(Message::Close(None)).await.unwrap();
    // The server ends the connection once it has seen the Close.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while ws.next().await.is_some() {}
    })
    .await;

    let evs = collect_events(&mut events, Duration::from_millis(300)).await;
    assert!(evs.is_empty(), "downstream was contacted: {evs:?}");
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "empty file created"
    );
}

#[tokio::test]
async fn non_ingest_paths_are_rejected_at_the_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [[adapter]]
        type = "file"
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    let err = tokio_tungstenite::connect_async(format!("ws://{}/definitely-not-audio", g.addr))
        .await
        .expect_err("handshake on a wrong path must fail");
    assert!(
        err.to_string().contains("404"),
        "expected a 404 rejection, got: {err}"
    );
}

#[tokio::test]
async fn graceful_shutdown_drains_buffers_and_finalizes_files() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&format!(
        r#"
        [buffer]
        overflow = "buffer"
        [[adapter]]
        type = "file"
        dir = "{}"
        "#,
        dir.path().display()
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-drain-1", 8000).await;
    send_frames(&mut ws, 0..25).await;
    tokio::time::sleep(Duration::from_millis(150)).await; // let frames reach the queue

    // SIGTERM-equivalent: flip the shutdown signal while the session is live.
    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("server must stop within the drain deadline")
        .unwrap();

    // A redeploy may lose at most the in-flight tail — never the finalized header.
    let mut reader = hound::WavReader::open(dir.path().join("call-drain-1.wav"))
        .expect("WAV must be finalized (readable) after shutdown");
    assert_eq!(
        reader.len(),
        25 * 160,
        "all buffered frames must drain before exit"
    );
    let ok = reader.samples::<i16>().all(|s| s.is_ok());
    assert!(ok);
}

/// A sender that never answers Pings is still alive while audio arrives: frames count as
/// activity for `session_idle_timeout`, so the session must outlive the timeout many
/// times over. The sender never reads, so tungstenite never sees the Pings to answer them.
#[tokio::test]
async fn a_sender_that_never_pongs_is_kept_while_audio_flows() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "file"
            dir = "{}"
            "#,
            dir.path().display()
        ),
        "ping_interval = \"50ms\"\nsession_idle_timeout = \"200ms\"",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-no-pong", 8000).await;
    // 60 frames at real-time pace: 1.2 s, six idle timeouts.
    for k in 0..60 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ws.close(None).await.unwrap();

    let path = dir.path().join("call-no-pong.wav");
    wait_for("every frame recorded, none lost to an idle drop", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 60 * 160)
            .unwrap_or(false)
    })
    .await;
}

/// The control for the test above: with neither frames nor Pongs, the same timeout does
/// end the session (the WAV is finalized while the socket is still open).
#[tokio::test]
async fn a_sender_that_goes_silent_and_never_pongs_is_dropped_after_the_idle_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "file"
            dir = "{}"
            "#,
            dir.path().display()
        ),
        "ping_interval = \"50ms\"\nsession_idle_timeout = \"200ms\"",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-silent", 8000).await;
    send_frames(&mut ws, 0..5).await;

    let path = dir.path().join("call-silent.wav");
    wait_for("session ended by the idle timeout, WAV finalized", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 5 * 160)
            .unwrap_or(false)
    })
    .await;
    drop(ws);
}

fn file_adapter_toml(dir: &std::path::Path) -> String {
    format!(
        "[[adapter]]\ntype = \"file\"\ndir = \"{}\"\n",
        dir.display()
    )
}

/// One process-wide recorder: the server runs on spawned tasks, so a thread-local
/// recorder would not see its metrics. Tests in this file run in parallel and share it,
/// so a test asserts on how a series changed, never on its absolute value.
fn metrics_handle() -> &'static PrometheusHandle {
    static H: OnceLock<PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install recorder");
        handle
    })
}

/// Current value of `demarc_sessions_closed_total{reason}`; 0 before the series exists.
fn closed_with(reason: &str) -> u64 {
    let prefix = format!("demarc_sessions_closed_total{{reason=\"{reason}\"}} ");
    metrics_handle()
        .render()
        .lines()
        .find_map(|l| l.strip_prefix(&prefix).map(|v| v.trim().parse().unwrap()))
        .unwrap_or(0)
}

/// Waits for the server's Close frame while polling the stream, which makes tungstenite
/// answer the server's Pings: the sender looks alive to `session_idle_timeout`.
async fn expect_policy_close(ws: &mut SenderWs, reason_has: &str) {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("server must close the session")
            .expect("stream open")
            .expect("readable message");
        match msg {
            Message::Close(Some(frame)) => {
                assert_eq!(frame.code, CloseCode::Policy);
                assert!(
                    frame.reason.contains(reason_has),
                    "reason: {}",
                    frame.reason
                );
                return;
            }
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("expected a close frame, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_sender_that_answers_pings_but_sends_no_audio_is_closed_by_no_audio_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter_toml(dir.path()),
        "ping_interval = \"50ms\"\nno_audio_timeout = \"300ms\"",
    )
    .await;
    let before = closed_with("no_audio_timeout");
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-no-audio", 8000).await;
    send_frames(&mut ws, 0..3).await;

    expect_policy_close(&mut ws, "no audio").await;
    // `>`, not `== before + 1`: another test here also ends a session this way.
    wait_for("close counted as no_audio_timeout", || {
        closed_with("no_audio_timeout") > before
    })
    .await;
    let path = dir.path().join("call-no-audio.wav");
    wait_for(
        "WAV finalized with the frames sent before the silence",
        || {
            hound::WavReader::open(&path)
                .map(|r| r.len() == 3 * 160)
                .unwrap_or(false)
        },
    )
    .await;
}

#[tokio::test]
async fn empty_binary_messages_do_not_hold_off_no_audio_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter_toml(dir.path()),
        "ping_interval = \"50ms\"\nno_audio_timeout = \"300ms\"",
    )
    .await;
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-empty-binary", 8000).await;
    send_frames(&mut ws, 0..3).await;
    // Keep sending zero-length binary messages, faster than the timeout, until closed.
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if ws.send(Message::Binary(Default::default())).await.is_err() {
                panic!("server dropped the socket without a Close frame");
            }
            tokio::select! {
                msg = ws.next() => {
                    if let Some(Ok(Message::Close(Some(f)))) = msg {
                        assert_eq!(f.code, CloseCode::Policy);
                        assert!(f.reason.contains("no audio"), "{}", f.reason);
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "empty binary messages must not count as audio"
    );
}

#[tokio::test]
async fn no_audio_timeout_does_not_fire_while_audio_keeps_flowing() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter_toml(dir.path()),
        "ping_interval = \"50ms\"\nno_audio_timeout = \"300ms\"",
    )
    .await;
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-flowing", 8000).await;
    // 40 frames at real-time pace: 800 ms, well past two timeouts.
    for k in 0..40 {
        ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ws.close(None).await.unwrap();
    let path = dir.path().join("call-flowing.wav");
    wait_for("every frame recorded", || {
        hound::WavReader::open(&path)
            .map(|r| r.len() == 40 * 160)
            .unwrap_or(false)
    })
    .await;
}

#[tokio::test]
async fn a_session_older_than_max_session_duration_is_closed_even_while_audio_flows() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter_toml(dir.path()),
        "ping_interval = \"50ms\"\nmax_session_duration = \"400ms\"",
    )
    .await;
    let before = closed_with("max_session_duration");
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-too-long", 8000).await;
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        for k in 0.. {
            if ws.send(Message::Binary(l16_frame(k).into())).await.is_err() {
                panic!("server dropped the socket without a Close frame");
            }
            tokio::select! {
                msg = ws.next() => {
                    if let Some(Ok(Message::Close(Some(f)))) = msg {
                        assert_eq!(f.code, CloseCode::Policy);
                        assert!(f.reason.contains("max session duration"), "{}", f.reason);
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "session must be closed by max_session_duration"
    );
    // The only test in this file that ends a session this way, so exactly one.
    wait_for("close counted as max_session_duration", || {
        closed_with("max_session_duration") == before + 1
    })
    .await;
    let path = dir.path().join("call-too-long.wav");
    wait_for("WAV finalized", || hound::WavReader::open(&path).is_ok()).await;
}
