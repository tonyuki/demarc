//! Generic live WebSocket results sink (`url = "ws(s)://..."`).
//!
//! Opens one outbound WebSocket per call lazily on the first record (`session.start` for
//! normalized sinks, or the first vendor message for raw sinks), attaches routing headers
//! (`X-Demarc-Call-Id`, `X-Demarc-Adapter`) and optional `auth_header` on the upgrade
//! handshake, and streams each JSON record as a UTF-8 text frame.
//!
//! A background reader task drains incoming peer frames (keeping WS Ping/Pong liveness
//! working and detecting peer closes/errors) without blocking writes. On connect or send
//! failure, records are dropped as `ws_failed` and reconnects are gated by bounded
//! exponential backoff (`INITIAL_RECONNECT_BACKOFF` doubling up to `MAX_RECONNECT_BACKOFF`)
//! without sleeping inside `write`, so a downed consumer never stalls the writer queue or
//! `finish()`. When the call ends cleanly, `close()` sends RFC 6455 Close `1000` (Normal)
//! under a short grace timeout and reaps the reader task; dropping `WsWriter` on abort
//! aborts the reader task immediately so nothing leaks.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::stream::{SplitSink, StreamExt};
use futures_util::SinkExt;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};

use super::super::websocket::parse_auth_header;
use super::Failure;
use crate::protocol::SessionMeta;

/// Initial delay before retrying after a failed connect or send.
const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
/// Cap on exponential reconnect backoff so a recovering consumer picks up live transcripts
/// within two seconds without hammering a downed endpoint on every event.
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(2);
/// Upper bound for sending Close `1000`, flushing, and waiting for the peer's Close echo.
/// Fits comfortably inside `results::FINISH_TIMEOUT` (2 s).
const CLOSE_GRACE: Duration = Duration::from_millis(500);

const HEADER_CALL_ID: HeaderName = HeaderName::from_static("x-demarc-call-id");
const HEADER_ADAPTER: HeaderName = HeaderName::from_static("x-demarc-adapter");

type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

pub(super) struct WsConfig {
    pub(super) url: String,
    pub(super) auth: Option<(HeaderName, HeaderValue)>,
    pub(super) timeout: Duration,
}

impl WsConfig {
    pub(super) fn new(url: String, auth_header: Option<&str>, timeout: Duration) -> Result<Self> {
        let auth = auth_header
            .map(|h| -> Result<_> {
                let (name, value) = parse_auth_header(h)?;
                Ok((
                    HeaderName::try_from(name.as_str()).context("results auth_header name")?,
                    HeaderValue::try_from(value.as_str()).context("results auth_header value")?,
                ))
            })
            .transpose()?;
        Ok(Self { url, auth, timeout })
    }
}

/// Active outbound WebSocket connection and its background reader task.
///
/// Dropping `LiveConn` (on error, reconnect, or `WsWriter` drop when a writer task is
/// aborted at `FINISH_TIMEOUT` / `drain_deadline`) always aborts the background reader so
/// no task or socket outlives the session.
struct LiveConn {
    sink: WsSink,
    closed: Arc<AtomicBool>,
    reader: JoinHandle<()>,
}

impl LiveConn {
    async fn close(mut self) {
        let deadline = Instant::now() + CLOSE_GRACE;
        let close_frame = Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: Utf8Bytes::from_static(""),
        }));
        let _ = tokio::time::timeout_at(deadline, async {
            if self.sink.send(close_frame).await.is_ok() {
                let _ = self.sink.flush().await;
            }
        })
        .await;
        // Let the peer echo Close within the same short grace budget; otherwise abort and
        // reap the reader so `close()` returns with zero background tasks running.
        if !self.reader.is_finished() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                let _ = tokio::time::timeout(remaining, &mut self.reader).await;
            }
        }
        if !self.reader.is_finished() {
            self.reader.abort();
            let _ = (&mut self.reader).await;
        }
    }
}

impl Drop for LiveConn {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

pub(super) struct WsWriter {
    cfg: Arc<WsConfig>,
    call_id: Arc<str>,
    call_id_header: HeaderValue,
    adapter: &'static str,
    conn: Option<LiveConn>,
    backoff: Duration,
    next_connect_at: Option<Instant>,
}

impl WsWriter {
    pub(super) fn new(cfg: Arc<WsConfig>, meta: &SessionMeta, adapter: &'static str) -> Self {
        Self {
            cfg,
            call_id: meta.call_id.as_str().into(),
            call_id_header: sanitize_header_value(&meta.call_id, meta.safe_call_id()),
            adapter,
            conn: None,
            backoff: INITIAL_RECONNECT_BACKOFF,
            next_connect_at: None,
        }
    }

    pub(super) async fn write(
        &mut self,
        line: &Bytes,
        _event: &'static str,
    ) -> Result<(), Failure> {
        // Drop a connection the background reader already saw close or error.
        if self
            .conn
            .as_ref()
            .is_some_and(|c| c.closed.load(Ordering::Acquire))
        {
            self.conn = None;
        }

        if self.conn.is_none() {
            // Never sleep inside `write`: fail fast during reconnect backoff so the queue
            // keeps draining and `finish()` never stalls on a downed consumer.
            if let Some(until) = self.next_connect_at {
                if Instant::now() < until {
                    return Err((
                        "ws_failed",
                        anyhow::anyhow!("results ws consumer unavailable (reconnect backoff)"),
                    ));
                }
            }
            match self.connect().await {
                Ok(conn) => self.conn = Some(conn),
                Err(err) => {
                    self.record_failure();
                    return Err(("ws_failed", err));
                }
            }
        }

        let text = match Utf8Bytes::try_from(line.clone()) {
            Ok(t) => t,
            Err(e) => {
                return Err((
                    "encode_error",
                    anyhow::Error::new(e).context("results ws record is not valid utf-8"),
                ));
            }
        };

        let timeout = self.cfg.timeout;
        let conn = self.conn.as_mut().expect("connected above");
        match tokio::time::timeout(timeout, conn.sink.send(Message::Text(text))).await {
            Ok(Ok(())) => {
                self.backoff = INITIAL_RECONNECT_BACKOFF;
                self.next_connect_at = None;
                Ok(())
            }
            Ok(Err(e)) => {
                self.conn = None;
                self.record_failure();
                Err((
                    "ws_failed",
                    anyhow::Error::new(e).context("sending result to ws consumer"),
                ))
            }
            Err(_) => {
                self.conn = None;
                self.record_failure();
                Err((
                    "ws_failed",
                    anyhow::anyhow!("sending result to ws consumer timed out after {timeout:?}"),
                ))
            }
        }
    }

    pub(super) async fn close(&mut self) {
        if let Some(conn) = self.conn.take() {
            conn.close().await;
        }
    }

    fn record_failure(&mut self) {
        let delay = self.backoff;
        self.next_connect_at = Some(Instant::now() + delay);
        self.backoff = (self.backoff * 2).min(MAX_RECONNECT_BACKOFF);
    }

    async fn connect(&self) -> Result<LiveConn> {
        let mut request = self
            .cfg
            .url
            .as_str()
            .into_client_request()
            .with_context(|| format!("bad results ws url {:?}", self.cfg.url))?;
        let headers = request.headers_mut();
        headers.insert(HEADER_CALL_ID, self.call_id_header.clone());
        headers.insert(HEADER_ADAPTER, HeaderValue::from_static(self.adapter));
        if let Some((name, value)) = &self.cfg.auth {
            headers.insert(name.clone(), value.clone());
        }

        // Consumer messages (pongs/close/control) are tiny; match the crate's 4 KiB
        // initial read buffer instead of tungstenite's 128 KiB default.
        let config =
            WebSocketConfig::default().read_buffer_size(crate::server::WS_READ_BUFFER_BYTES);
        let timeout = self.cfg.timeout;
        let (ws, _resp) = tokio::time::timeout(
            timeout,
            connect_async_with_config(request, Some(config), false),
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!("connecting to results ws consumer timed out after {timeout:?}")
        })?
        .context("connecting to results ws consumer")?;

        let (sink, mut stream) = ws.split();
        let closed = Arc::new(AtomicBool::new(false));
        let closed_flag = closed.clone();
        let call_id = self.call_id.clone();
        let adapter = self.adapter;
        let reader = tokio::spawn(async move {
            while let Some(msg) = stream.next().await {
                match msg {
                    Ok(Message::Close(frame)) => {
                        tracing::debug!(
                            call_id = %call_id,
                            adapter,
                            ?frame,
                            "results ws consumer closed"
                        );
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!(
                            call_id = %call_id,
                            adapter,
                            error = %e,
                            "results ws consumer read ended"
                        );
                        break;
                    }
                }
            }
            closed_flag.store(true, Ordering::Release);
        });

        Ok(LiveConn {
            sink,
            closed,
            reader,
        })
    }
}

impl Drop for WsWriter {
    fn drop(&mut self) {
        // Explicit drop triggers `LiveConn::drop`, aborting any live reader task.
        self.conn = None;
    }
}

/// Build a valid ASCII HTTP header value for `X-Demarc-Call-Id`: preserve the raw
/// `call_id` when it is non-empty printable ASCII (`0x20..=0x7e`), otherwise fall back to
/// `meta.safe_call_id()`.
fn sanitize_header_value(raw: &str, fallback: &str) -> HeaderValue {
    if !raw.is_empty() && raw.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        if let Ok(v) = HeaderValue::from_str(raw) {
            return v;
        }
    }
    HeaderValue::from_str(fallback).unwrap_or_else(|_| HeaderValue::from_static("unknown"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn meta(call_id: &str) -> SessionMeta {
        SessionMeta::from_text(&format!(r#"{{"call_id":"{call_id}"}}"#))
    }

    #[test]
    fn auth_header_validation_accepts_valid_and_rejects_bad_headers() {
        let cfg = WsConfig::new(
            "ws://127.0.0.1:9000/events".into(),
            Some("Authorization: Bearer tok-123"),
            Duration::from_secs(5),
        )
        .unwrap();
        let (name, value) = cfg.auth.unwrap();
        assert_eq!(name.as_str(), "authorization");
        assert_eq!(value.to_str().unwrap(), "Bearer tok-123");

        assert!(WsConfig::new(
            "ws://127.0.0.1:9000/events".into(),
            Some("missing-colon"),
            Duration::from_secs(5),
        )
        .is_err());
        assert!(WsConfig::new(
            "ws://127.0.0.1:9000/events".into(),
            Some("Bad Header: val"),
            Duration::from_secs(5),
        )
        .is_err());
        assert!(WsConfig::new(
            "ws://127.0.0.1:9000/events".into(),
            Some("Authorization: bad\r\nvalue"),
            Duration::from_secs(5),
        )
        .is_err());
    }

    #[test]
    fn sanitize_header_value_keeps_valid_ascii_and_falls_back_on_invalid_bytes() {
        assert_eq!(
            sanitize_header_value("call-123@sip.local", "call-123_sip.local"),
            "call-123@sip.local"
        );
        assert_eq!(sanitize_header_value("bad\r\nid", "bad__id"), "bad__id");
        assert_eq!(
            sanitize_header_value("привет", "anon-fallback"),
            "anon-fallback"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reconnect_backoff_fails_fast_doubles_to_cap_and_resets_on_success() {
        // Reserve an unbound port so connections are refused immediately.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let cfg = Arc::new(
            WsConfig::new(format!("ws://{addr}/events"), None, Duration::from_secs(1)).unwrap(),
        );
        let mut writer = WsWriter::new(cfg, &meta("c-backoff"), "deepgram");
        let payload = Bytes::from_static(br#"{"event":"transcript.final"}"#);

        // First failure schedules 100 ms backoff and advances next step to 200 ms.
        let (reason, _) = writer
            .write(&payload, "transcript.final")
            .await
            .unwrap_err();
        assert_eq!(reason, "ws_failed");
        assert_eq!(writer.backoff, Duration::from_millis(200));
        let first_until = writer.next_connect_at.unwrap();

        // While within the backoff window, writes fail immediately without advancing backoff.
        tokio::time::advance(Duration::from_millis(50)).await;
        let (reason, err) = writer
            .write(&payload, "transcript.final")
            .await
            .unwrap_err();
        assert_eq!(reason, "ws_failed");
        assert!(err.to_string().contains("backoff"), "got: {err}");
        assert_eq!(writer.backoff, Duration::from_millis(200));
        assert_eq!(writer.next_connect_at.unwrap(), first_until);

        // Advance past each backoff step and verify exponential doubling up to 2 s cap.
        for expected_next in [
            Duration::from_millis(400),
            Duration::from_millis(800),
            Duration::from_millis(1600),
            Duration::from_secs(2),
            Duration::from_secs(2),
        ] {
            let until = writer.next_connect_at.unwrap();
            let now = Instant::now();
            if until > now {
                tokio::time::advance(until - now).await;
            }
            let (reason, _) = writer
                .write(&payload, "transcript.final")
                .await
                .unwrap_err();
            assert_eq!(reason, "ws_failed");
            assert_eq!(writer.backoff, expected_next);
        }

        // Advance past the 2 s backoff, then resume real time before performing a live
        // TCP/WS handshake (paused time auto-advances past timeouts during real I/O).
        let until = writer.next_connect_at.unwrap();
        tokio::time::advance(until - Instant::now()).await;
        tokio::time::resume();

        // Start a real WS consumer on the same port and verify backoff resets on success.
        let server_listener = TcpListener::bind(addr).await.unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = server_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let msg = ws.next().await.unwrap().unwrap();
            let close = ws.next().await.unwrap().unwrap();
            (msg, close)
        });

        writer.write(&payload, "transcript.final").await.unwrap();
        assert_eq!(writer.backoff, INITIAL_RECONNECT_BACKOFF);
        assert!(writer.next_connect_at.is_none());

        writer.close().await;
        let (msg, close) = server.await.unwrap();
        assert_eq!(msg, Message::Text(r#"{"event":"transcript.final"}"#.into()));
        assert!(
            matches!(
                close,
                Message::Close(Some(CloseFrame {
                    code: CloseCode::Normal,
                    ..
                }))
            ),
            "expected Close 1000, got: {close:?}"
        );
    }

    #[tokio::test]
    async fn dropping_writer_aborts_reader_and_closes_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let first = ws.next().await.unwrap().unwrap();
            assert!(matches!(first, Message::Text(_)));
            // Once the client drops without calling close(), the server sees EOF/error.
            ws.next().await
        });

        let cfg = Arc::new(
            WsConfig::new(format!("ws://{addr}/events"), None, Duration::from_secs(2)).unwrap(),
        );
        let mut writer = WsWriter::new(cfg, &meta("c-drop"), "deepgram");
        writer
            .write(
                &Bytes::from_static(br#"{"event":"session.start"}"#),
                "session.start",
            )
            .await
            .unwrap();
        assert!(writer.conn.is_some());

        // Drop without calling `close()` (simulates abort at FINISH_TIMEOUT / drain_deadline).
        drop(writer);

        let after_drop = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("peer should see socket close promptly after WsWriter drop")
            .unwrap();
        assert!(
            after_drop.is_none() || matches!(after_drop, Some(Err(_))),
            "expected EOF or reset after abrupt drop, got: {after_drop:?}"
        );
    }

    #[tokio::test]
    async fn background_reader_answers_peer_pings_while_idle() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let first = ws.next().await.unwrap().unwrap();
            assert!(matches!(first, Message::Text(_)));
            ws.send(Message::Ping(Bytes::from_static(b"alive")))
                .await
                .unwrap();
            let pong = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .expect("expected pong within 2s")
                .unwrap()
                .unwrap();
            pong
        });

        let cfg = Arc::new(
            WsConfig::new(format!("ws://{addr}/events"), None, Duration::from_secs(2)).unwrap(),
        );
        let mut writer = WsWriter::new(cfg, &meta("c-ping"), "deepgram");
        writer
            .write(
                &Bytes::from_static(br#"{"event":"session.start"}"#),
                "session.start",
            )
            .await
            .unwrap();

        let pong = server.await.unwrap();
        assert_eq!(pong, Message::Pong(Bytes::from_static(b"alive")));
        writer.close().await;
    }
}
