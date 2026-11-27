//! Adversarial tests: each test encodes the *correct* behavior and is expected to FAIL
//! against the current code, demonstrating a real bug. Once a bug is fixed, its test
//! becomes a regression guard.

mod common;

use std::panic::AssertUnwindSafe;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use futures_util::{SinkExt, StreamExt};
use demarc::adapter::FileAdapter;
use demarc::backoff::Backoff;
use demarc::config::{parse_duration, FileFormat, ReconnectCfg};
use demarc::protocol::SessionMeta;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// BUG 1 (config.rs::parse_duration): a huge-but-finite duration passes the
/// `is_finite() && >= 0` check and then panics inside `Duration::from_secs_f64`
/// (value overflows u64 seconds). A hostile or fat-fingered config value should be a
/// clean boot error, not a panic.
#[test]
fn parse_duration_rejects_overflow_without_panicking() {
    let result = std::panic::catch_unwind(|| parse_duration("99999999999999999999h"));
    match result {
        Ok(inner) => assert!(
            inner.is_err(),
            "absurd durations must be a parse error, got {inner:?}"
        ),
        Err(_) => panic!("parse_duration panicked instead of returning Err"),
    }
}

/// BUG 2 (backoff.rs + config.rs::validate): `[adapter.reconnect] multiplier` is never
/// validated. A negative multiplier makes `grown` negative and
/// `Duration::from_secs_f64(negative)` panics — at runtime, inside the adapter task,
/// on the first reconnect of a live call. Should be rejected at boot or clamped.
#[test]
fn negative_reconnect_multiplier_must_not_panic_at_runtime() {
    let cfg = ReconnectCfg {
        initial: Duration::from_millis(100),
        max: Duration::from_secs(2),
        multiplier: -2.0,
        jitter: 0.0,
    };
    let mut b = Backoff::new(cfg, 42);
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        b.next_delay();
        b.next_delay()
    }));
    assert!(
        result.is_ok(),
        "Backoff::next_delay panicked on a negative multiplier; \
         config validation must reject it (or the math must clamp)"
    );
}

/// BUG 3 (adapter/mod.rs::run + adapter/file.rs::open): the reconnect path calls
/// `discard()` (formerly `close()`) then `open()` on write failure. For the file adapter, `open()` re-creates
/// the same path with `File::create` / `WavWriter::create`, which TRUNCATES the
/// recording made so far. One transient write error (e.g. brief ENOSPC) silently
/// destroys the whole call recording. Reopen should append / recover, not truncate.
#[tokio::test]
async fn file_adapter_reopen_must_not_destroy_earlier_audio() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = FileAdapter::new(
        dir.path().to_str().unwrap().into(),
        FileFormat::Wav,
        "{call_id}.wav".into(),
    );
    let meta = SessionMeta::from_text(r#"{"call_id":"reopen-1","sample_rate":8000,"channels":1}"#);

    a.open(&meta).await.unwrap();
    let first: Vec<u8> = (0..160i16).flat_map(|s| s.to_le_bytes()).collect();
    a.write(&Bytes::from(first)).await.unwrap();

    // What adapter::run does on any downstream/write error: discard, then open again.
    // (close() publishes the recording, and a published recording is never reopened.)
    a.discard().await;
    a.open(&meta).await.unwrap();

    let second: Vec<u8> = (160..320i16).flat_map(|s| s.to_le_bytes()).collect();
    a.write(&Bytes::from(second)).await.unwrap();
    a.close().await.unwrap();

    let reader = hound::WavReader::open(dir.path().join("reopen-1.wav")).unwrap();
    assert_eq!(
        reader.len(),
        320,
        "reopening after a transient error truncated the recording: \
         only the post-reopen audio survived"
    );
}

/// BUG 4 (adapter/file.rs, session admission): call_id comes off the wire, and two
/// concurrent sessions with the same call_id map to the same output path. The second
/// `open()` truncates the file the first session's WavWriter is still writing — an
/// unauthenticated remote peer can destroy another call's in-progress recording just
/// by claiming its call_id. Paths must be unique per session (or collisions rejected).
#[tokio::test]
async fn concurrent_sessions_with_the_same_call_id_must_not_clobber_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SessionMeta::from_text(r#"{"call_id":"dup-1","sample_rate":8000,"channels":1}"#);

    let mut a1 = FileAdapter::new(
        dir.path().to_str().unwrap().into(),
        FileFormat::Wav,
        "{call_id}.wav".into(),
    );
    let mut a2 = FileAdapter::new(
        dir.path().to_str().unwrap().into(),
        FileFormat::Wav,
        "{call_id}.wav".into(),
    );

    a1.open(&meta).await.unwrap();
    let a1_audio: Vec<u8> = (0..160i16).flat_map(|s| s.to_le_bytes()).collect();
    a1.write(&Bytes::from(a1_audio)).await.unwrap();

    // Second session (an attacker, or a redialed call) claims the same call_id
    // while the first is still recording.
    a2.open(&meta).await.unwrap();

    a1.close().await.unwrap();
    a2.close().await.unwrap();

    // The first session's audio must still be readable somewhere.
    let reader = hound::WavReader::open(dir.path().join("dup-1.wav"))
        .expect("first session's WAV was corrupted by the colliding session");
    assert_eq!(
        reader.len(),
        160,
        "first session's audio was clobbered by a second session reusing its call_id"
    );
}

/// BUG 5 (server.rs::handle_connection): the WebSocket handshake has no timeout. A
/// client that opens TCP and sends a partial HTTP request holds a socket and a spawned
/// task forever (classic slowloris); `max_sessions` doesn't apply because admission
/// happens only after the handshake completes. The server should drop half-open
/// handshakes within a bounded time.
#[tokio::test]
async fn half_open_handshakes_must_be_dropped_within_a_bounded_time() {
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

    let mut sock = tokio::net::TcpStream::connect(g.addr).await.unwrap();
    // A valid-looking start of an upgrade request… that never finishes.
    sock.write_all(b"GET /audio HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap();

    // The server's handshake timeout is 10s; give it a comfortable margin. Before the
    // fix this waited forever (the test would hang, not just fail).
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(15), sock.read(&mut buf)).await;
    match read {
        Ok(Ok(0)) => {} // server closed the half-open handshake: correct
        Ok(Ok(_)) => panic!("server answered a half-open handshake instead of dropping it"),
        Ok(Err(_)) => {} // reset also counts as dropped
        Err(_) => panic!(
            "server kept a half-open handshake alive for 15s+ — no handshake timeout \
             (slowloris: unlimited pre-admission sockets and tasks)"
        ),
    }
}

/// BUG 6 (session.rs + buffer.rs, then `overflow = "block"`): when the downstream was
/// dead and the queue filled, the session reader parked inside `push()`. Parked there, it
/// could neither end the call nor see the shutdown signal — the session (and its
/// `max_sessions` slot) leaked until process exit.
///
/// The contract now (`overflow = "buffer"`): pushes never wait, so a dead downstream never
/// stops the reader. The session stays up for as long as the sender does, without the
/// server closing it, and once the sender hangs up the slot frees after the adapters drain
/// (or are aborted at `drain_deadline`).
#[tokio::test]
async fn a_dead_downstream_with_buffer_policy_must_not_leak_session_slots() {
    // A bound-then-dropped ephemeral port: connecting to it gets an immediate
    // "connection refused" on loopback, unlike some fixed low ports (e.g. 9) which on
    // this platform silently swallow SYNs and hang for minutes — that would make the
    // adapter's initial `connect_async` itself the slow part instead of what this test
    // targets.
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = reserved.local_addr().unwrap().port();
    drop(reserved);

    let env: std::collections::HashMap<String, String> = Default::default();
    let cfg = demarc::config::Config::from_toml(
        &format!(
            r#"
            [server]
            listen = "127.0.0.1:0"
            max_sessions = 1
            drain_deadline = "300ms"
            max_message_bytes = "1KiB"
            [buffer]
            overflow = "buffer"
            max_queue_bytes = "1KiB"
            [metrics]
            listen = ""
            [[adapter]]
            type = "websocket"
            url = "ws://127.0.0.1:{dead_port}/nowhere"
            [adapter.reconnect]
            initial = "20ms"
            max = "100ms"
            "#
        ),
        &env,
    )
    .unwrap();
    let server = demarc::server::Server::bind(cfg).await.unwrap();
    let addr = server.local_addr;
    let (_shutdown, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(server.run(rx));

    // Session A: downstream is unreachable and the queue (two frames) fills at once. The
    // sender keeps sending far past that, and the session keeps reading.
    let mut a = connect_sender(addr, "/audio").await;
    send_metadata(&mut a, "call-leak", 8000).await;
    tokio::time::timeout(Duration::from_secs(3), send_frames(&mut a, 0..500))
        .await
        .expect("the reader must keep draining the sender while the downstream is dead");
    match tokio::time::timeout(Duration::from_millis(300), a.next()).await {
        Err(_) | Ok(Some(Ok(Message::Ping(_)))) => {} // still up
        other => panic!("server ended the call over a dead downstream: {other:?}"),
    }
    a.close(None).await.unwrap();

    // Session B must be admitted once A's slot frees. The adapter's closed-queue retry
    // budget (5s) outlasts `drain_deadline` (300ms), so A only finishes by aborting its
    // adapter: retry for a while rather than sleep a fixed time.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match tokio_tungstenite::connect_async(format!("ws://{addr}/audio")).await {
            Err(WsError::Http(resp)) if resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "server still rejects new calls 3s after the dead-downstream session \
                     hung up: its slot never freed"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok((mut b, _)) => {
                send_metadata(&mut b, "call-after-leak", 8000).await;
                break;
            }
            Err(e) => panic!("unexpected error connecting session B: {e:?}"),
        }
    }
}

/// Shutdown with a sender that has stopped reading and a downstream that is down. The
/// sender's socket has a tiny receive buffer and it floods Pings it never reads the Pongs
/// for, so demarc's send path to it is full and the Close genuinely stalls (up to the
/// sender write timeout, 5 s). The Close must run concurrently with the drain under the
/// same deadline: a Close sent before the drain would push shutdown past 5 s.
#[tokio::test]
async fn shutdown_with_a_sender_that_stopped_reading_finishes_within_the_drain_deadline() {
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = reserved.local_addr().unwrap().port();
    drop(reserved);

    let drain_deadline = Duration::from_millis(300);
    let demarc = start_demarc_with_server(
        &format!(
            r#"
            [buffer]
            overflow = "buffer"
            [[adapter]]
            type = "websocket"
            url = "ws://127.0.0.1:{dead_port}/nowhere"
            [adapter.reconnect]
            initial = "20ms"
            max = "100ms"
            "#
        ),
        "drain_deadline = \"300ms\"",
    )
    .await;

    // A sender whose kernel receive buffer is as small as Linux allows, so a few KiB of
    // unread Pongs fill demarc's send path to it.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(1).unwrap();
    let tcp = socket.connect(demarc.addr).await.unwrap();
    let (mut sender, _) = tokio_tungstenite::client_async(
        format!("ws://{}/audio", demarc.addr),
        tokio_tungstenite::MaybeTlsStream::Plain(tcp),
    )
    .await
    .expect("sender connect");
    send_metadata(&mut sender, "call-no-read", 8000).await;
    send_frames(&mut sender, 0..20).await;
    // demarc answers each Ping with a 125-byte Pong. Never reading them fills the socket
    // buffers on both sides; the rest wait in tungstenite's write buffer.
    for _ in 0..20_000 {
        sender
            .send(Message::Ping(vec![0u8; 125].into()))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    demarc.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), demarc.handle)
        .await
        .expect("shutdown must not wait on the sender")
        .unwrap();
    let took = started.elapsed();
    assert!(
        took < drain_deadline + Duration::from_secs(1),
        "shutdown took {took:?} against a {drain_deadline:?} drain_deadline: the Close to a \
         sender that isn't reading held up the drain"
    );
    drop(sender);
}
