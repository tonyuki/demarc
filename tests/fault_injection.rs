//! Layer 2 deterministic fault-injection suite: proves the ARCHITECTURE.md failure
//! contract end-to-end over real loopback sockets through an in-process async TCP/WS
//! chaos proxy (stalls, throttling, mass kills, HTTP 429 rejections) and adversarial
//! ingest peers.

#[allow(dead_code)]
mod common;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use common::*;
use futures_util::{SinkExt, StreamExt};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{broadcast, Notify};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

// ---------------------------------------------------------------------------
// Shared Prometheus recorder helpers (tests in this file share one process)
// ---------------------------------------------------------------------------

fn metrics_handle() -> &'static PrometheusHandle {
    static H: OnceLock<PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install Prometheus recorder");
        handle
    })
}

/// Sum all Prometheus series matching `name` and every `(key, value)` label in `labels`
/// (order-independent). Returns 0.0 before the series exists.
fn metric_sum(name: &str, labels: &[(&str, &str)]) -> f64 {
    let rendered = metrics_handle().render();
    let mut total = 0.0;
    for line in rendered.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (series_name, parsed_labels, val_str) = if let Some(b0) = trimmed.find('{') {
            let Some(b1) = trimmed.find('}') else {
                continue;
            };
            let sname = &trimmed[..b0];
            let lraw = &trimmed[b0 + 1..b1];
            let vstr = trimmed[b1 + 1..].split_whitespace().next();
            let Some(vstr) = vstr else { continue };
            let pairs: Vec<(&str, &str)> = lraw
                .split(',')
                .filter_map(|p| p.split_once('='))
                .map(|(k, v)| (k.trim(), v.trim().trim_matches('"')))
                .collect();
            (sname, pairs, vstr)
        } else {
            let mut parts = trimmed.split_whitespace();
            let Some(sname) = parts.next() else { continue };
            let Some(vstr) = parts.next() else { continue };
            (sname, Vec::new(), vstr)
        };
        if series_name != name {
            continue;
        }
        if labels
            .iter()
            .all(|&(rk, rv)| parsed_labels.iter().any(|&(k, v)| k == rk && v == rv))
        {
            if let Ok(v) = val_str.parse::<f64>() {
                total += v;
            }
        }
    }
    total
}

fn metric_counter(name: &str, labels: &[(&str, &str)]) -> u64 {
    metric_sum(name, labels) as u64
}

// ---------------------------------------------------------------------------
// In-process async TCP/WS Chaos Proxy
// ---------------------------------------------------------------------------

struct ChaosControl {
    /// Per-chunk forwarding delay on client -> upstream (ms).
    delay_ms: AtomicU64,
    /// Pause reading from client -> upstream so TCP buffers fill and writes block.
    stall: AtomicBool,
    stall_notify: Notify,
    /// Return HTTP 429 Too Many Requests on inbound WebSocket upgrades.
    reject_429: AtomicBool,
    /// Broadcast signal to drop every active proxied connection immediately.
    kill_tx: broadcast::Sender<()>,
    /// Arrival timestamp of every inbound TCP connection accepted by the proxy.
    connect_times: Mutex<Vec<Instant>>,
    /// Count of HTTP 429 responses sent.
    rejected_429_count: AtomicUsize,
}

impl ChaosControl {
    fn set_delay_ms(&self, ms: u64) {
        self.delay_ms.store(ms, Ordering::Relaxed);
    }

    fn set_stall(&self, stalled: bool) {
        self.stall.store(stalled, Ordering::Release);
        if !stalled {
            self.stall_notify.notify_waiters();
        }
    }

    fn set_reject_429(&self, reject: bool) {
        self.reject_429.store(reject, Ordering::SeqCst);
    }

    fn kill_all(&self) {
        let _ = self.kill_tx.send(());
    }

    fn rejected_429_count(&self) -> usize {
        self.rejected_429_count.load(Ordering::SeqCst)
    }

    fn connect_times_since(&self, since: Instant) -> Vec<Instant> {
        self.connect_times
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|&t| t >= since)
            .collect()
    }
}

struct ChaosProxy {
    addr: SocketAddr,
    ctrl: Arc<ChaosControl>,
}

impl ChaosProxy {
    /// Start a TCP/WS chaos proxy forwarding to `upstream`. When `small_recv_buf` is
    /// true, sets a tiny kernel `SO_RCVBUF` on the listener so stalled connections fill
    /// TCP windows quickly on loopback.
    async fn start(upstream: SocketAddr, small_recv_buf: bool) -> Self {
        let listener = if small_recv_buf {
            let sock = TcpSocket::new_v4().expect("tcp v4 socket");
            sock.set_reuseaddr(true).expect("reuseaddr");
            let _ = sock.set_recv_buffer_size(4096);
            sock.bind("127.0.0.1:0".parse().unwrap()).expect("bind");
            sock.listen(1024).expect("listen")
        } else {
            TcpListener::bind("127.0.0.1:0").await.expect("bind proxy")
        };
        let addr = listener.local_addr().unwrap();
        let (kill_tx, _) = broadcast::channel(16);
        let ctrl = Arc::new(ChaosControl {
            delay_ms: AtomicU64::new(0),
            stall: AtomicBool::new(false),
            stall_notify: Notify::new(),
            reject_429: AtomicBool::new(false),
            kill_tx,
            connect_times: Mutex::new(Vec::new()),
            rejected_429_count: AtomicUsize::new(0),
        });

        let ctrl_bg = ctrl.clone();
        tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                ctrl_bg.connect_times.lock().unwrap().push(Instant::now());
                let ctrl = ctrl_bg.clone();
                tokio::spawn(async move {
                    proxy_connection(client, upstream, ctrl).await;
                });
            }
        });

        Self { addr, ctrl }
    }
}

async fn wait_while_stalled(ctrl: &ChaosControl) {
    while ctrl.stall.load(Ordering::Acquire) {
        let notified = ctrl.stall_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !ctrl.stall.load(Ordering::Acquire) {
            break;
        }
        notified.await;
    }
}

async fn proxy_connection(
    mut client: TcpStream,
    upstream_addr: SocketAddr,
    ctrl: Arc<ChaosControl>,
) {
    if ctrl.reject_429.load(Ordering::SeqCst) {
        ctrl.rejected_429_count.fetch_add(1, Ordering::SeqCst);
        // Drain the HTTP upgrade headers before answering so tungstenite reads the 429
        // cleanly instead of racing with a TCP reset.
        let mut buf = Vec::with_capacity(1024);
        let mut tmp = [0u8; 1024];
        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < 16_384 {
                match client.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            }
        })
        .await;
        let _ = client
            .write_all(
                b"HTTP/1.1 429 Too Many Requests\r\n\
                  Retry-After: 1\r\n\
                  Content-Length: 0\r\n\
                  Connection: close\r\n\r\n",
            )
            .await;
        let _ = client.shutdown().await;
        return;
    }

    let Ok(upstream) = TcpStream::connect(upstream_addr).await else {
        return;
    };

    let (mut cr, mut cw) = client.into_split();
    let (mut ur, mut uw) = upstream.into_split();
    let mut kill_rx = ctrl.kill_tx.subscribe();

    let ctrl_c2u = ctrl.clone();
    let c2u = async move {
        let mut buf = vec![0u8; 8192];
        loop {
            wait_while_stalled(&ctrl_c2u).await;
            let n = match cr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            let delay = ctrl_c2u.delay_ms.load(Ordering::Relaxed);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            wait_while_stalled(&ctrl_c2u).await;
            if uw.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
        let _ = uw.shutdown().await;
    };

    let u2c = async move {
        let _ = tokio::io::copy(&mut ur, &mut cw).await;
        let _ = cw.shutdown().await;
    };

    tokio::select! {
        _ = kill_rx.recv() => {
            // Abruptly drop both halves to simulate a sudden downstream socket kill.
        }
        _ = async {
            tokio::join!(c2u, u2c);
        } => {}
    }
}

/// Build a `size`-byte binary frame tagged with `seq` in the first 4 bytes (little-endian)
/// so tests can identify exact frames on the downstream side.
fn tagged_frame(seq: u32, size: usize) -> Vec<u8> {
    assert!(size >= 4);
    let mut buf = vec![(seq & 0xFF) as u8; size];
    buf[..4].copy_from_slice(&seq.to_le_bytes());
    buf
}

fn frame_tag(data: &[u8]) -> u32 {
    u32::from_le_bytes([data[0], data[1], data[2], data[3]])
}

// ---------------------------------------------------------------------------
// 1. drop_oldest under downstream stall evicts stale frames & recovers fresh audio
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_oldest_under_downstream_stall_evicts_and_recovers_fresh_audio() {
    let _ = metrics_handle();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let proxy = ChaosProxy::start(down_addr, true).await;

    let g = start_demarc_with_server(
        &format!(
            r#"
            [buffer]
            overflow = "drop_oldest"
            capacity_frames = 4
            [[adapter]]
            type = "websocket"
            url = "ws://{}/ingest"
            "#,
            proxy.addr
        ),
        "drain_deadline = \"2s\"",
    )
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-drop-oldest-stall", 8000).await;

    // Warmup: confirm downstream WS connection is up and forwarding cleanly.
    const FRAME_SIZE: usize = 16 * 1024;
    for seq in 0..4u32 {
        ws.send(Message::Binary(tagged_frame(seq, FRAME_SIZE).into()))
            .await
            .unwrap();
    }
    let mut warmup_seen = 0usize;
    let warmup_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while warmup_seen < 4 && tokio::time::Instant::now() < warmup_deadline {
        if let Ok(Some(MockEvent::Binary { .. })) =
            tokio::time::timeout(Duration::from_millis(200), events.recv()).await
        {
            warmup_seen += 1;
        }
    }
    assert_eq!(warmup_seen, 4, "warmup frames must reach downstream");

    let overflow_before = metric_counter(
        "demarc_frames_dropped_total",
        &[("reason", "overflow"), ("adapter", "websocket")],
    );

    // Stall downstream forwarding (plus small write delay once resumed) and keep
    // streaming from the sender. The reader must never block.
    proxy.ctrl.set_stall(true);
    let mut stalled_sent = 0u32;
    let burst_result = tokio::time::timeout(Duration::from_secs(3), async {
        for seq in 4..2004u32 {
            ws.send(Message::Binary(tagged_frame(seq, FRAME_SIZE).into()))
                .await
                .unwrap();
            stalled_sent += 1;
            if stalled_sent.is_multiple_of(16) {
                tokio::task::yield_now().await;
                let now_overflow = metric_counter(
                    "demarc_frames_dropped_total",
                    &[("reason", "overflow"), ("adapter", "websocket")],
                );
                // Once evictions are well underway, push a few dozen more and move on.
                if now_overflow >= overflow_before + 32 {
                    break;
                }
            }
        }
    })
    .await;
    assert!(
        burst_result.is_ok(),
        "sender must remain completely unblocked while downstream is stalled"
    );

    let overflow_after = metric_counter(
        "demarc_frames_dropped_total",
        &[("reason", "overflow"), ("adapter", "websocket")],
    );
    assert!(
        overflow_after > overflow_before,
        "drop_oldest must evict and count stale frames under stall (before={overflow_before}, after={overflow_after})"
    );

    // Clear the stall and stream fresh identifiable tail frames.
    proxy.ctrl.set_delay_ms(0);
    proxy.ctrl.set_stall(false);
    tokio::time::sleep(Duration::from_millis(80)).await;

    const FRESH_START: u32 = 10_000;
    const FRESH_COUNT: u32 = 10;
    for seq in FRESH_START..FRESH_START + FRESH_COUNT {
        ws.send(Message::Binary(tagged_frame(seq, 320).into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ws.close(None).await.unwrap();

    // Collect downstream binary tags until all fresh tail frames arrive.
    let mut tags = Vec::new();
    let collect_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < collect_deadline {
        match tokio::time::timeout(Duration::from_millis(300), events.recv()).await {
            Ok(Some(MockEvent::Binary { data, .. })) => {
                let tag = frame_tag(&data);
                tags.push(tag);
                if tag == FRESH_START + FRESH_COUNT - 1 {
                    break;
                }
            }
            Ok(Some(_)) => {}
            _ => break,
        }
    }

    let fresh_received: Vec<u32> = tags.iter().copied().filter(|&t| t >= FRESH_START).collect();
    let expected_fresh: Vec<u32> = (FRESH_START..FRESH_START + FRESH_COUNT).collect();
    assert_eq!(
        fresh_received, expected_fresh,
        "all fresh post-stall frames must arrive cleanly and in order"
    );
    let stalled_received = tags
        .iter()
        .filter(|&&t| (4..FRESH_START).contains(&t))
        .count();
    assert!(
        stalled_received < stalled_sent as usize,
        "stale frames must have been evicted during stall (sent {stalled_sent}, downstream saw {stalled_received})"
    );

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly")
        .unwrap();
}

// ---------------------------------------------------------------------------
// 2. buffer policy under non-reading downstream stays within global byte budget
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn buffer_policy_under_non_reading_downstream_stays_within_global_byte_budget() {
    let _ = metrics_handle();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let proxy = ChaosProxy::start(down_addr, true).await;

    // 6 calls * 64 KiB per queue = 384 KiB potential demand, capped globally at 128 KiB.
    const MAX_TOTAL_BYTES: usize = 128 * 1024;
    let g = start_demarc_with_server(
        &format!(
            r#"
            [buffer]
            overflow = "buffer"
            max_queue_bytes = "64KiB"
            max_total_bytes = "128KiB"
            [[adapter]]
            type = "websocket"
            url = "ws://{}/ingest"
            "#,
            proxy.addr
        ),
        "drain_deadline = \"2s\"",
    )
    .await;

    let mem_limit_before = metric_counter(
        "demarc_frames_dropped_total",
        &[("reason", "memory_limit"), ("adapter", "websocket")],
    );

    // Connect 6 calls and verify each has opened its downstream socket.
    let mut senders = Vec::new();
    for i in 0..6 {
        let mut ws = connect_sender(g.addr, "/audio").await;
        send_metadata(&mut ws, &format!("call-budget-{i}"), 8000).await;
        ws.send(Message::Binary(tagged_frame(0, 16 * 1024).into()))
            .await
            .unwrap();
        senders.push(ws);
    }
    let mut connected = 0usize;
    let conn_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while connected < 6 && tokio::time::Instant::now() < conn_deadline {
        if let Ok(Some(MockEvent::Binary { .. })) =
            tokio::time::timeout(Duration::from_millis(200), events.recv()).await
        {
            connected += 1;
        }
    }
    assert_eq!(connected, 6, "all 6 calls must connect downstream");

    // Sample demarc_buffered_bytes continuously during the stall to verify the global cap.
    let peak_buffered = Arc::new(AtomicUsize::new(0));
    let stop_sampler = Arc::new(AtomicBool::new(false));
    let sampler_peak = peak_buffered.clone();
    let sampler_stop = stop_sampler.clone();
    let sampler = tokio::spawn(async move {
        while !sampler_stop.load(Ordering::Relaxed) {
            let cur = metric_sum("demarc_buffered_bytes", &[]) as usize;
            sampler_peak.fetch_max(cur, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    // Freeze downstream reads across all 6 proxied sockets.
    proxy.ctrl.set_stall(true);

    // Stream concurrently from all 6 senders until the process-wide byte budget triggers
    // memory_limit drops. None of the 6 senders may stall.
    let mut tasks = JoinSet::new();
    for mut ws in senders {
        tasks.spawn(async move {
            for seq in 1..1500u32 {
                ws.send(Message::Binary(tagged_frame(seq, 16 * 1024).into()))
                    .await
                    .unwrap();
                if seq.is_multiple_of(16) {
                    tokio::task::yield_now().await;
                    let cur_drops = metric_counter(
                        "demarc_frames_dropped_total",
                        &[("reason", "memory_limit"), ("adapter", "websocket")],
                    );
                    if cur_drops >= mem_limit_before + 30 && seq >= 120 {
                        break;
                    }
                }
            }
            ws
        });
    }

    let mut finished_senders = Vec::new();
    let stream_res = tokio::time::timeout(Duration::from_secs(4), async {
        while let Some(res) = tasks.join_next().await {
            finished_senders.push(res.expect("sender task must not panic"));
        }
    })
    .await;
    assert!(
        stream_res.is_ok(),
        "none of the 6 senders may block while downstream is non-reading"
    );

    // Give sampler one last look before resuming.
    let cur = metric_sum("demarc_buffered_bytes", &[]) as usize;
    peak_buffered.fetch_max(cur, Ordering::Relaxed);
    stop_sampler.store(true, Ordering::Relaxed);
    let _ = sampler.await;

    let mem_limit_after = metric_counter(
        "demarc_frames_dropped_total",
        &[("reason", "memory_limit"), ("adapter", "websocket")],
    );
    assert!(
        mem_limit_after > mem_limit_before,
        "global max_total_bytes budget must engage and count memory_limit drops (before={mem_limit_before}, after={mem_limit_after})"
    );
    let peak = peak_buffered.load(Ordering::Relaxed);
    assert!(
        peak <= MAX_TOTAL_BYTES,
        "demarc_buffered_bytes peak ({peak}) exceeded max_total_bytes ({MAX_TOTAL_BYTES})"
    );

    // Resume downstream, close senders, and confirm clean drain and budget release.
    proxy.ctrl.set_stall(false);
    for mut ws in finished_senders {
        let _ = ws.close(None).await;
    }

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("sessions must drain cleanly with zero hang")
        .unwrap();

    wait_for("demarc_buffered_bytes returns to 0", || {
        metric_sum("demarc_buffered_bytes", &[]) == 0.0
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3. Mass downstream kill with 100 sessions spreads jittered reconnects
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mass_downstream_kill_with_100_sessions_spreads_jittered_reconnects() {
    const N: usize = 100;
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let proxy = ChaosProxy::start(down_addr, false).await;

    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "websocket"
            url = "ws://{}/ingest"
            [adapter.reconnect]
            initial = "200ms"
            max = "1s"
            jitter = 0.4
            "#,
            proxy.addr
        ),
        "drain_deadline = \"3s\"",
    )
    .await;

    // Drain mock downstream events continuously so the unbounded channel never grows
    // uninspected and we can track initial connects, resumed reconnects, and post-kill audio.
    let initial_connected = Arc::new(AtomicUsize::new(0));
    let resumed_calls: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let post_kill_audio: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let kill_flag = Arc::new(AtomicBool::new(false));

    let ev_initial = initial_connected.clone();
    let ev_resumed = resumed_calls.clone();
    let ev_audio = post_kill_audio.clone();
    let ev_kill = kill_flag.clone();
    let collector = tokio::spawn(async move {
        let mut conn_call_id: HashMap<usize, String> = HashMap::new();
        while let Some(ev) = events.recv().await {
            match ev {
                MockEvent::Connected { .. } => {
                    ev_initial.fetch_add(1, Ordering::SeqCst);
                }
                MockEvent::Text { conn, text } => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                        if let Some(cid) = v.get("call_id").and_then(|c| c.as_str()) {
                            conn_call_id.insert(conn, cid.to_string());
                            if v.get("resumed").and_then(|r| r.as_bool()) == Some(true) {
                                ev_resumed.lock().unwrap().insert(cid.to_string());
                            }
                        }
                    }
                }
                MockEvent::Binary { conn, data } => {
                    if ev_kill.load(Ordering::Acquire)
                        && data.len() >= 4
                        && frame_tag(&data) >= 1000
                    {
                        if let Some(cid) = conn_call_id.get(&conn) {
                            ev_audio.lock().unwrap().insert(cid.clone());
                        }
                    }
                }
                MockEvent::Disconnected { .. } => {}
            }
        }
    });

    // Launch all 100 live sessions concurrently.
    let mut open_tasks = JoinSet::new();
    for i in 0..N {
        let addr = g.addr;
        open_tasks.spawn(async move {
            let mut ws = connect_sender(addr, "/audio").await;
            send_metadata(&mut ws, &format!("call-mass-{i:03}"), 8000).await;
            ws.send(Message::Binary(tagged_frame(0, 320).into()))
                .await
                .unwrap();
            ws
        });
    }
    let mut senders = Vec::with_capacity(N);
    while let Some(res) = open_tasks.join_next().await {
        senders.push(res.unwrap());
    }

    wait_for("all 100 initial downstream connections", || {
        initial_connected.load(Ordering::SeqCst) >= N
    })
    .await;

    // Wait just past HEALTHY_AFTER (10 s) so all 100 connections settle as proven
    // healthy (matching live production calls — a single downstream restart doesn't trip
    // the 5-failure circuit breaker, so all 100 reconnect immediately via jittered backoff).
    // Send a light keep-alive frame every 2 s while waiting.
    let settle_start = Instant::now();
    let mut seq = 1u32;
    while settle_start.elapsed() < Duration::from_millis(10_200) {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let payload = bytes::Bytes::from(tagged_frame(seq, 320));
        seq += 1;
        for ws in &mut senders {
            let _ = ws.send(Message::Binary(payload.clone())).await;
        }
    }

    // Simultaneously kill all 100 downstream TCP sockets through the chaos proxy.
    let kill_at = Instant::now();
    kill_flag.store(true, Ordering::Release);
    proxy.ctrl.kill_all();

    // Keep streaming post-kill audio frames from all 100 sessions so each detects the
    // dead downstream immediately, reconnects with jitter, and delivers fresh audio.
    let stop_streaming = Arc::new(AtomicBool::new(false));
    let mut stream_tasks = JoinSet::new();
    for mut ws in senders {
        let stop = stop_streaming.clone();
        stream_tasks.spawn(async move {
            let mut post_seq = 1000u32;
            let mut tick = tokio::time::interval(Duration::from_millis(25));
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                if ws
                    .send(Message::Binary(tagged_frame(post_seq, 320).into()))
                    .await
                    .is_err()
                {
                    break;
                }
                post_seq += 1;
            }
            let _ = ws.close(None).await;
        });
    }

    // Wait for all 100 sessions to reconnect AND deliver post-kill audio.
    let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < recover_deadline {
        let resumed = resumed_calls.lock().unwrap().len();
        let delivered = post_kill_audio.lock().unwrap().len();
        if resumed >= N && delivered >= N {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    stop_streaming.store(true, Ordering::Relaxed);
    while stream_tasks.join_next().await.is_some() {}

    let resumed_count = resumed_calls.lock().unwrap().len();
    let delivered_count = post_kill_audio.lock().unwrap().len();
    assert_eq!(
        resumed_count, N,
        "all {N} sessions must reconnect with resumed=true (got {resumed_count})"
    );
    assert_eq!(
        delivered_count, N,
        "all {N} sessions must continue delivering audio after reconnect (got {delivered_count})"
    );

    // Verify jitter spread on reconnect timestamps recorded by the chaos proxy.
    let mut reconnect_times = proxy.ctrl.connect_times_since(kill_at);
    reconnect_times.sort();
    assert!(
        reconnect_times.len() >= N,
        "proxy must observe >= {N} reconnects after kill (saw {})",
        reconnect_times.len()
    );
    let first_100 = &reconnect_times[..N];
    let spread = first_100
        .last()
        .unwrap()
        .duration_since(*first_100.first().unwrap());
    assert!(
        spread >= Duration::from_millis(50),
        "jittered reconnects must spread across >= 50 ms, got {spread:?}"
    );

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly")
        .unwrap();
    collector.abort();
}

// ---------------------------------------------------------------------------
// 4. Black-hole half-open senders are reaped by ping + idle timeout
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn black_hole_half_open_senders_are_reaped_by_ping_and_idle_timeout() {
    const N: usize = 10;
    let _ = metrics_handle();
    let dir = tempfile::tempdir().unwrap();

    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "file"
            dir = "{}"
            format = "wav"
            "#,
            dir.path().display()
        ),
        "max_sessions = 10\nping_interval = \"100ms\"\nsession_idle_timeout = \"350ms\"",
    )
    .await;

    let idle_before = metric_counter(
        "demarc_sessions_closed_total",
        &[("reason", "idle_timeout")],
    );

    // Open 10 senders filling all max_sessions slots, send metadata + 1 frame, then go
    // completely silent (never read pings, never close TCP).
    let mut black_holes = Vec::with_capacity(N);
    for i in 0..N {
        let mut ws = connect_sender(g.addr, "/audio").await;
        send_metadata(&mut ws, &format!("call-bh-{i}"), 8000).await;
        send_frames(&mut ws, 0..1).await;
        black_holes.push(ws);
    }

    // All 10 must be reaped by idle_timeout and their WAVs finalized while the client
    // sockets are still held open.
    wait_for("all 10 black-hole sessions reaped by idle_timeout", || {
        metric_counter(
            "demarc_sessions_closed_total",
            &[("reason", "idle_timeout")],
        ) >= idle_before + N as u64
    })
    .await;

    for i in 0..N {
        let path = dir.path().join(format!("call-bh-{i}.wav"));
        wait_for("reaped black-hole WAV finalized", || {
            hound::WavReader::open(&path)
                .map(|r| r.len() == 160)
                .unwrap_or(false)
        })
        .await;
    }

    // Slots must be freed: a fresh normal call succeeds even before dropping black_holes.
    let mut normal = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut normal, "call-bh-after", 8000).await;
    send_frames(&mut normal, 0..5).await;
    normal.close(None).await.unwrap();

    let after_path = dir.path().join("call-bh-after.wav");
    wait_for("subsequent normal call WAV finalized", || {
        hound::WavReader::open(&after_path)
            .map(|r| r.len() == 5 * 160)
            .unwrap_or(false)
    })
    .await;

    drop(black_holes);
    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly")
        .unwrap();
}

// ---------------------------------------------------------------------------
// 5. max_sessions flood rejects excess with 503 without impacting live calls
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_sessions_flood_rejects_excess_with_503_without_impacting_live_calls() {
    const LIVE: usize = 5;
    const FLOOD: usize = 40;
    const FRAMES_PER_CALL: usize = 50;

    let _ = metrics_handle();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "websocket"
            url = "ws://{down_addr}/ingest"
            "#
        ),
        "max_sessions = 5",
    )
    .await;

    let rejected_before = metric_counter(
        "demarc_sessions_rejected_total",
        &[("reason", "at_capacity")],
    );

    // Establish 5 live calls filling every max_sessions slot.
    let mut live_senders = Vec::with_capacity(LIVE);
    for i in 0..LIVE {
        let mut ws = connect_sender(g.addr, "/audio").await;
        send_metadata(&mut ws, &format!("call-live-{i}"), 8000).await;
        send_frames(&mut ws, 0..5).await;
        live_senders.push(ws);
    }

    // Collect downstream events in background so live calls stream uninterrupted.
    let connected_live = Arc::new(AtomicUsize::new(0));
    let conn_counter = connected_live.clone();
    let received_by_call: Arc<Mutex<HashMap<String, Vec<Vec<u8>>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let recv_map = received_by_call.clone();
    let collector = tokio::spawn(async move {
        let mut conn_cid: HashMap<usize, String> = HashMap::new();
        while let Some(ev) = events.recv().await {
            match ev {
                MockEvent::Connected { .. } => {
                    conn_counter.fetch_add(1, Ordering::SeqCst);
                }
                MockEvent::Text { conn, text } => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                        if let Some(cid) = v.get("call_id").and_then(|c| c.as_str()) {
                            conn_cid.insert(conn, cid.to_string());
                        }
                    }
                }
                MockEvent::Binary { conn, data } => {
                    if let Some(cid) = conn_cid.get(&conn) {
                        recv_map
                            .lock()
                            .unwrap()
                            .entry(cid.clone())
                            .or_default()
                            .push(data);
                    }
                }
                MockEvent::Disconnected { .. } => {}
            }
        }
    });

    wait_for("all 5 live calls connected downstream", || {
        connected_live.load(Ordering::SeqCst) >= LIVE
    })
    .await;

    // Stream remaining frames on the 5 live calls while flooding 40 excess connects.
    let mut live_tasks = JoinSet::new();
    for mut ws in live_senders {
        live_tasks.spawn(async move {
            for k in 5..FRAMES_PER_CALL {
                ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            ws.close(None).await.unwrap();
        });
    }

    let mut flood_tasks = JoinSet::new();
    for _ in 0..FLOOD {
        let url = format!("ws://{}/audio", g.addr);
        flood_tasks.spawn(async move { tokio_tungstenite::connect_async(&url).await });
    }

    let mut got_503 = 0usize;
    while let Some(res) = flood_tasks.join_next().await {
        match res.unwrap() {
            Err(WsError::Http(resp)) if resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
                got_503 += 1;
            }
            other => panic!("excess connect must get HTTP 503, got {other:?}"),
        }
    }
    assert_eq!(
        got_503, FLOOD,
        "all {FLOOD} excess connects must receive 503"
    );

    while let Some(res) = live_tasks.join_next().await {
        res.unwrap();
    }

    wait_for("all 5 live calls deliver 100% of their frames", || {
        let map = received_by_call.lock().unwrap();
        (0..LIVE).all(|i| {
            map.get(&format!("call-live-{i}"))
                .is_some_and(|v| v.len() == FRAMES_PER_CALL)
        })
    })
    .await;

    {
        let map = received_by_call.lock().unwrap();
        for i in 0..LIVE {
            let cid = format!("call-live-{i}");
            let frames = &map[&cid];
            assert_eq!(frames.len(), FRAMES_PER_CALL, "{cid} lost frames");
            for (k, data) in frames.iter().enumerate() {
                assert_eq!(data, &l16_frame(k), "{cid} frame {k} corrupted");
            }
        }
    }

    let rejected_after = metric_counter(
        "demarc_sessions_rejected_total",
        &[("reason", "at_capacity")],
    );
    assert!(
        rejected_after >= rejected_before + FLOOD as u64,
        "at_capacity rejection counter must count all {FLOOD} floods"
    );

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly")
        .unwrap();
    collector.abort();
}

// ---------------------------------------------------------------------------
// 6. Shutdown mid-load drains and finalizes all WAV recordings
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_mid_load_drains_and_finalizes_all_wav_recordings() {
    const N: usize = 15;
    let dir = tempfile::tempdir().unwrap();
    let drain_deadline = Duration::from_secs(3);

    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "file"
            dir = "{}"
            format = "wav"
            "#,
            dir.path().display()
        ),
        "drain_deadline = \"3s\"",
    )
    .await;

    // Open 15 concurrent calls, send 10 initial frames on each so every recording is live.
    let mut senders = Vec::with_capacity(N);
    for i in 0..N {
        let mut ws = connect_sender(g.addr, "/audio").await;
        send_metadata(&mut ws, &format!("call-shut-{i:02}"), 8000).await;
        send_frames(&mut ws, 0..10).await;
        senders.push(ws);
    }

    // Confirm all 15 recordings have been opened on disk before firing shutdown.
    wait_for("all 15 recordings active on disk", || {
        std::fs::read_dir(dir.path())
            .map(|rd| rd.count() >= N)
            .unwrap_or(false)
    })
    .await;

    // Keep all 15 callers actively streaming when graceful shutdown hits.
    let mut stream_tasks = JoinSet::new();
    for mut ws in senders {
        stream_tasks.spawn(async move {
            for k in 10..200 {
                if ws.send(Message::Binary(l16_frame(k).into())).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }
    tokio::time::sleep(Duration::from_millis(60)).await;

    let shut_started = Instant::now();
    g.shutdown.send(true).unwrap();
    tokio::time::timeout(drain_deadline + Duration::from_secs(2), g.handle)
        .await
        .expect("Server::run must exit promptly on shutdown")
        .unwrap();
    let took = shut_started.elapsed();
    assert!(
        took < drain_deadline,
        "Server::run took {took:?}, exceeding drain_deadline {drain_deadline:?}"
    );

    stream_tasks.abort_all();
    while stream_tasks.join_next().await.is_some() {}

    // Inspect directory: 0 leftover .part files, all 15 valid WAVs with > 0 samples.
    let entries: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let part_files: Vec<&String> = entries.iter().filter(|n| n.ends_with(".part")).collect();
    assert!(
        part_files.is_empty(),
        "0 leftover .part files allowed after graceful shutdown, found: {part_files:?}"
    );

    for i in 0..N {
        let path = dir.path().join(format!("call-shut-{i:02}.wav"));
        let mut reader = hound::WavReader::open(&path)
            .unwrap_or_else(|e| panic!("WAV {} missing or invalid: {e}", path.display()));
        assert!(
            reader.len() >= 10 * 160,
            "WAV {} must contain > 0 samples (got {})",
            path.display(),
            reader.len()
        );
        assert!(
            reader.samples::<i16>().all(|s| s.is_ok()),
            "WAV {} has corrupt samples",
            path.display()
        );
    }
}

// ---------------------------------------------------------------------------
// 7. Churn + marathon + adversarial ingest keeps marathon calls lossless
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn churn_marathon_and_adversarial_ingest_keeps_marathon_lossless() {
    const MARATHON_FRAMES: usize = 80;
    const CHURN_WAVES: usize = 4;
    const CHURN_PER_WAVE: usize = 10;

    let (down_addr, mut events) = start_mock_downstream(None).await;
    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "websocket"
            url = "ws://{down_addr}/ingest"
            "#
        ),
        "max_message_bytes = \"4KiB\"\ndrain_deadline = \"2s\"",
    )
    .await;

    let received_by_call: Arc<Mutex<HashMap<String, Vec<Vec<u8>>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let recv_map = received_by_call.clone();
    let collector = tokio::spawn(async move {
        let mut conn_cid: HashMap<usize, String> = HashMap::new();
        while let Some(ev) = events.recv().await {
            match ev {
                MockEvent::Text { conn, text } => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                        if let Some(cid) = v.get("call_id").and_then(|c| c.as_str()) {
                            conn_cid.insert(conn, cid.to_string());
                        }
                    }
                }
                MockEvent::Binary { conn, data } => {
                    if let Some(cid) = conn_cid.get(&conn) {
                        recv_map
                            .lock()
                            .unwrap()
                            .entry(cid.clone())
                            .or_default()
                            .push(data);
                    }
                }
                _ => {}
            }
        }
    });

    // Launch 2 marathon calls streaming continuously across the entire churn/adversarial run.
    let mut marathons = JoinSet::new();
    for m in 0..2 {
        let addr = g.addr;
        marathons.spawn(async move {
            let mut ws = connect_sender(addr, "/audio").await;
            send_metadata(&mut ws, &format!("marathon-{m}"), 8000).await;
            for k in 0..MARATHON_FRAMES {
                ws.send(Message::Binary(l16_frame(k).into())).await.unwrap();
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            ws.close(None).await.unwrap();
        });
    }

    // Hold 4 raw TCP slowloris connections open throughout the marathon (partial HTTP
    // upgrade headers, never finished), dropped only after the marathons finish.
    let mut slowloris = Vec::new();
    for _ in 0..4 {
        let mut sock = TcpStream::connect(g.addr).await.unwrap();
        sock.write_all(b"GET /audio HTTP/1.1\r\nHost: localhost\r\n")
            .await
            .unwrap();
        slowloris.push(sock);
    }

    // Concurrently run 40 churning short calls in 4 waves + adversarial peers.
    let addr = g.addr;
    let chaos_task = tokio::spawn(async move {
        for wave in 0..CHURN_WAVES {
            let mut wave_set = JoinSet::new();

            // 10 short churning calls per wave.
            for i in 0..CHURN_PER_WAVE {
                wave_set.spawn(async move {
                    let mut ws = connect_sender(addr, "/audio").await;
                    send_metadata(&mut ws, &format!("churn-w{wave}-{i}"), 8000).await;
                    send_frames(&mut ws, 0..3).await;
                    let _ = ws.close(None).await;
                });
            }

            // Adversarial 1: invalid JSON metadata.
            wave_set.spawn(async move {
                if let Ok((mut ws, _)) =
                    tokio_tungstenite::connect_async(format!("ws://{addr}/audio")).await
                {
                    let _ = ws.send(Message::Text("{bad-json!!!".into())).await;
                    let _ = ws.send(Message::Binary(l16_frame(0).into())).await;
                    let _ = ws.close(None).await;
                }
            });

            // Adversarial 2: oversized binary frame (> 4 KiB max_message_bytes).
            wave_set.spawn(async move {
                if let Ok((mut ws, _)) =
                    tokio_tungstenite::connect_async(format!("ws://{addr}/audio")).await
                {
                    let _ = ws
                        .send(Message::Text(
                            format!(r#"{{"call_id":"adv-big-{wave}","sample_rate":8000}}"#).into(),
                        ))
                        .await;
                    let _ = ws.send(Message::Binary(vec![0xCDu8; 8192].into())).await;
                    let _ = tokio::time::timeout(Duration::from_millis(300), ws.next()).await;
                }
            });

            // Adversarial 3: immediate TCP EOF before sending anything.
            wave_set.spawn(async move {
                if let Ok(sock) = TcpStream::connect(addr).await {
                    drop(sock);
                }
            });

            while wave_set.join_next().await.is_some() {}
        }
    });

    while let Some(res) = marathons.join_next().await {
        res.unwrap();
    }
    chaos_task.await.unwrap();
    drop(slowloris);

    for m in 0..2 {
        let cid = format!("marathon-{m}");
        wait_for("marathon call frames delivered", || {
            received_by_call
                .lock()
                .unwrap()
                .get(&cid)
                .is_some_and(|v| v.len() == MARATHON_FRAMES)
        })
        .await;
        let map = received_by_call.lock().unwrap();
        let frames = &map[&cid];
        assert_eq!(frames.len(), MARATHON_FRAMES, "{cid} must be 100% lossless");
        for (k, data) in frames.iter().enumerate() {
            assert_eq!(data, &l16_frame(k), "{cid} frame {k} mismatch");
        }
    }

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly after churn + adversarial ingest")
        .unwrap();
    collector.abort();
}

// ---------------------------------------------------------------------------
// 8. HTTP 429 throttling backs off, trips breaker, and recovers without thrashing
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_429_throttling_backs_off_trips_breaker_and_recovers_without_thrashing() {
    let _ = metrics_handle();
    let (down_addr, mut events) = start_mock_downstream(None).await;
    let proxy = ChaosProxy::start(down_addr, false).await;
    proxy.ctrl.set_reject_429(true);

    let breaker_open_before = metric_counter(
        "demarc_breaker_transitions_total",
        &[("adapter", "websocket"), ("state", "open")],
    );

    let g = start_demarc_with_server(
        &format!(
            r#"
            [[adapter]]
            type = "websocket"
            url = "ws://{}/ingest"
            [adapter.reconnect]
            initial = "40ms"
            max = "200ms"
            "#,
            proxy.addr
        ),
        "drain_deadline = \"500ms\"",
    )
    .await;

    // Launch 2 live calls while the proxy rejects upgrades with HTTP 429.
    let stop_senders = Arc::new(AtomicBool::new(false));
    let mut sender_tasks = JoinSet::new();
    for i in 0..2 {
        let addr = g.addr;
        let stop = stop_senders.clone();
        sender_tasks.spawn(async move {
            let mut ws = connect_sender(addr, "/audio").await;
            send_metadata(&mut ws, &format!("call-429-{i}"), 8000).await;
            let mut seq = 0u32;
            let mut tick = tokio::time::interval(Duration::from_millis(50));
            while !stop.load(Ordering::Relaxed) {
                tick.tick().await;
                if ws
                    .send(Message::Binary(tagged_frame(seq, 320).into()))
                    .await
                    .is_err()
                {
                    break;
                }
                seq += 1;
            }
            let _ = ws.close(None).await;
        });
    }

    // 5 consecutive 429 failures must trip the shared circuit breaker quickly.
    wait_for("circuit breaker opens on 429 throttling", || {
        metric_counter(
            "demarc_breaker_transitions_total",
            &[("adapter", "websocket"), ("state", "open")],
        ) > breaker_open_before
    })
    .await;

    // Allow any single in-flight dial started before the breaker opened to settle, then
    // verify zero thrashing during a 1 s quiet window while the breaker is open.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let count_at_quiet_start = proxy.ctrl.rejected_429_count();
    assert!(
        (5..=10).contains(&count_at_quiet_start),
        "expected bounded 429 attempts before breaker opened (5..=10), got {count_at_quiet_start}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let count_at_quiet_end = proxy.ctrl.rejected_429_count();
    assert_eq!(
        count_at_quiet_end,
        count_at_quiet_start,
        "demarc must not thrash while the circuit breaker is open (saw {} extra 429s in 1 s)",
        count_at_quiet_end - count_at_quiet_start
    );

    // Clear the 429 throttle; once the 5 s breaker cooldown finishes, a probe must connect
    // and deliver audio cleanly to the mock downstream.
    proxy.ctrl.set_reject_429(false);

    let mut recovered_binary = 0usize;
    let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(7);
    while recovered_binary < 5 && tokio::time::Instant::now() < recover_deadline {
        if let Ok(Some(MockEvent::Binary { .. })) =
            tokio::time::timeout(Duration::from_millis(250), events.recv()).await
        {
            recovered_binary += 1;
        }
    }
    assert!(
        recovered_binary >= 5,
        "probe must recover audio delivery after 429 clears (received {recovered_binary} frames)"
    );

    stop_senders.store(true, Ordering::Relaxed);
    while sender_tasks.join_next().await.is_some() {}

    g.shutdown.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), g.handle)
        .await
        .expect("demarc must shut down cleanly")
        .unwrap();
}
