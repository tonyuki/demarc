//! Shared plumbing for the integration tests: a demarc instance on an ephemeral port,
//! a client that speaks the sender's wire protocol (metadata text frame, then binary
//! L16), and a mock downstream WebSocket server that records everything it sees.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use demarc::config::Config;
use demarc::server::Server;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub struct Demarc {
    pub addr: SocketAddr,
    pub shutdown: watch::Sender<bool>,
    pub handle: tokio::task::JoinHandle<()>,
}

/// Start demarc from a TOML snippet. `[server].listen` and `[metrics]` are forced to
/// test-safe values; everything else is the caller's.
pub async fn start_demarc(config_toml: &str) -> Demarc {
    start_demarc_with_server(config_toml, "").await
}

/// `start_demarc`, plus `server_toml` lines inside its `[server]` table.
pub async fn start_demarc_with_server(config_toml: &str, server_toml: &str) -> Demarc {
    let toml = format!(
        "{config_toml}\n[server]\nlisten = \"127.0.0.1:0\"\n{server_toml}\n\n[metrics]\nlisten = \"\"\n"
    );
    let env: HashMap<String, String> = HashMap::new();
    let cfg = Config::from_toml(&toml, &env).expect("test config must parse");
    let server = Server::bind(cfg).await.expect("bind ephemeral port");
    let addr = server.local_addr;
    let (shutdown, rx) = watch::channel(false);
    let handle = tokio::spawn(server.run(rx));
    Demarc {
        addr,
        shutdown,
        handle,
    }
}

pub type SenderWs = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Connect the way mod_audio_stream would: WS upgrade on the ingest path.
pub async fn connect_sender(addr: SocketAddr, path: &str) -> SenderWs {
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}{path}"))
        .await
        .expect("sender connect");
    ws
}

pub async fn send_metadata(ws: &mut SenderWs, call_id: &str, sample_rate: u32) {
    send_metadata_shaped(ws, call_id, sample_rate, 1).await;
}

/// `send_metadata` with a channel count. The frames `send_frames` sends are then read
/// as interleaved samples, so 160 samples are 80 sample-frames of stereo.
pub async fn send_metadata_shaped(
    ws: &mut SenderWs,
    call_id: &str,
    sample_rate: u32,
    channels: u16,
) {
    let meta = serde_json::json!({
        "call_id": call_id,
        "sample_rate": sample_rate,
        "channels": channels,
        "source": "integration-test",
    });
    ws.send(Message::Text(meta.to_string().into())).await.expect("send metadata");
}

/// A deterministic 20 ms L16 frame at 8 kHz (160 samples): sample n of frame k is
/// `k*160 + n` truncated to i16 — recognizable on the far side.
pub fn l16_frame(frame_index: usize) -> Vec<u8> {
    (0..160u32)
        .flat_map(|n| ((frame_index as u32 * 160 + n) as i16).to_le_bytes())
        .collect()
}

pub async fn send_frames(ws: &mut SenderWs, range: std::ops::Range<usize>) {
    for k in range {
        ws.send(Message::Binary(l16_frame(k).into())).await.expect("send frame");
    }
}

/// Poll until `check` passes or the deadline hits — file finalization and downstream
/// delivery happen on the server's schedule, not the test's.
pub async fn wait_for<F: Fn() -> bool>(what: &str, check: F) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

#[derive(Debug)]
#[allow(dead_code)] // `conn` is read on some variants only; kept on all for symmetry
pub enum MockEvent {
    Connected {
        conn: usize,
        /// Full request URI (path + query) as the downstream saw it.
        uri: String,
        headers: HashMap<String, String>,
    },
    Text {
        conn: usize,
        text: String,
    },
    Binary {
        conn: usize,
        data: Vec<u8>,
    },
    Disconnected {
        conn: usize,
    },
}

/// A mock vendor: accepts WebSocket connections forever, streams every event it sees
/// into the channel. If `drop_after_binary` is set, each connection is severed (no
/// close frame — a real network fault) after that many binary frames.
pub async fn start_mock_downstream(
    drop_after_binary: Option<usize>,
) -> (SocketAddr, mpsc::UnboundedReceiver<MockEvent>) {
    start_mock_downstream_at("127.0.0.1:0", drop_after_binary).await
}

/// Like `start_mock_downstream`, but on a chosen address: for a vendor that is down
/// first (connections refused) and comes up later on the port demarc already dials.
pub async fn start_mock_downstream_at(
    bind: &str,
    drop_after_binary: Option<usize>,
) -> (SocketAddr, mpsc::UnboundedReceiver<MockEvent>) {
    start_mock_vendor_at(bind, drop_after_binary, None, Vec::new()).await
}

/// Like `start_mock_downstream`, but severs each connection after `drop_after_text`
/// text messages instead: for vendors whose audio travels in JSON text events.
#[allow(dead_code)]
pub async fn start_mock_downstream_dropping_text(
    drop_after_text: usize,
) -> (SocketAddr, mpsc::UnboundedReceiver<MockEvent>) {
    start_mock_vendor_at("127.0.0.1:0", None, Some(drop_after_text), Vec::new()).await
}

/// A mock STT vendor: like `start_mock_downstream`, and each connection answers its
/// first incoming message with `replies` as text messages, the way a vendor sends
/// transcripts back.
#[allow(dead_code)] // only the results tests use it
pub async fn start_mock_vendor(
    replies: Vec<String>,
) -> (SocketAddr, mpsc::UnboundedReceiver<MockEvent>) {
    start_mock_vendor_at("127.0.0.1:0", None, None, replies).await
}

async fn start_mock_vendor_at(
    bind: &str,
    drop_after_binary: Option<usize>,
    drop_after_text: Option<usize>,
    replies: Vec<String>,
) -> (SocketAddr, mpsc::UnboundedReceiver<MockEvent>) {
    let listener = TcpListener::bind(bind).await.expect("mock bind");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let conn_seq = Arc::new(AtomicUsize::new(0));

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let tx = tx.clone();
            let replies = replies.clone();
            let conn = conn_seq.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let tx_hdr = tx.clone();
                #[allow(clippy::result_large_err)] // tungstenite's callback signature
                let capture = move |req: &Request, resp: Response| {
                    let headers = req
                        .headers()
                        .iter()
                        .map(|(k, v)| {
                            (k.as_str().to_lowercase(), v.to_str().unwrap_or("").to_string())
                        })
                        .collect();
                    let _ = tx_hdr.send(MockEvent::Connected {
                        conn,
                        uri: req.uri().to_string(),
                        headers,
                    });
                    Ok(resp)
                };
                let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, capture).await else {
                    return;
                };
                let mut binary_seen = 0usize;
                let mut text_seen = 0usize;
                let mut replies = Some(replies);
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Binary(_) | Message::Text(_)) {
                        for reply in replies.take().into_iter().flatten() {
                            let _ = ws.send(Message::Text(reply.into())).await;
                        }
                    }
                    match msg {
                        Message::Binary(data) => {
                            binary_seen += 1;
                            let _ = tx.send(MockEvent::Binary { conn, data: data.to_vec() });
                            if drop_after_binary == Some(binary_seen) {
                                break; // sever without a close frame
                            }
                        }
                        Message::Text(text) => {
                            text_seen += 1;
                            let _ = tx.send(MockEvent::Text { conn, text: text.to_string() });
                            if drop_after_text == Some(text_seen) {
                                break; // sever without a close frame
                            }
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
                let _ = tx.send(MockEvent::Disconnected { conn });
            });
        }
    });

    (addr, rx)
}

/// Drain everything currently pending plus whatever arrives within `grace`.
pub async fn collect_events(
    rx: &mut mpsc::UnboundedReceiver<MockEvent>,
    grace: Duration,
) -> Vec<MockEvent> {
    let mut events = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(grace, rx.recv()).await {
        events.push(ev);
    }
    events
}

/// The payloads of the next `n` binary messages the mock downstream sees, plus any extra
/// (a duplicate would show up) that arrive shortly after. Gives up after 10s.
pub async fn collect_binary(rx: &mut mpsc::UnboundedReceiver<MockEvent>, n: usize) -> Vec<Vec<u8>> {
    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while received.len() < n && tokio::time::Instant::now() < deadline {
        if let Ok(Some(MockEvent::Binary { data, .. })) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            received.push(data);
        }
    }
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await {
        if let MockEvent::Binary { data, .. } = ev {
            received.push(data);
        }
    }
    received
}

/// One request the mock HTTP endpoint saw, and the status it answered with.
#[derive(Debug)]
#[allow(dead_code)] // only the segment tests use the HTTP mock
pub struct HttpRequest {
    pub status: u16,
    /// Lowercased names.
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

/// A mock upload endpoint: HTTP/1.1 with keep-alive, answering each request with the
/// status `respond` picks (given the request and how many came before it) and an empty
/// body. Every request is streamed into the channel, whatever it was answered.
#[allow(dead_code)] // only the segment tests use the HTTP mock
pub async fn start_mock_http<F>(respond: F) -> (SocketAddr, mpsc::UnboundedReceiver<HttpRequest>)
where
    F: Fn(&HashMap<String, String>, usize) -> u16 + Send + Sync + 'static,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("mock bind");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let respond = Arc::new(respond);
    let seen = Arc::new(AtomicUsize::new(0));

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (tx, respond, seen) = (tx.clone(), respond.clone(), seen.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                loop {
                    // Headers: read until the blank line.
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        let mut chunk = [0u8; 4096];
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let headers: HashMap<String, String> = head
                        .lines()
                        .skip(1)
                        .filter_map(|l| l.split_once(':'))
                        .map(|(k, v)| (k.trim().to_lowercase(), v.trim().to_string()))
                        .collect();
                    let len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    while buf.len() < head_end + len {
                        let mut chunk = [0u8; 65536];
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let body = buf[head_end..head_end + len].to_vec();
                    buf.drain(..head_end + len);

                    let status = respond(&headers, seen.fetch_add(1, Ordering::SeqCst));
                    let reply = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n");
                    if stream.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = tx.send(HttpRequest {
                        status,
                        headers,
                        body,
                    });
                }
            });
        }
    });

    (addr, rx)
}
