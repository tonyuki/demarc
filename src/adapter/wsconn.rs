//! Shared WebSocket-client plumbing for the websocket/deepgram/openai adapters: connect
//! with headers, then split — the adapter writes on the sink half while a background
//! task drains the vendor's responses so the connection never clogs. Text messages go to
//! the adapter's results sink when it has one (see `results`), and to a debug log.

use std::future::Future;
use std::time::Duration;

use super::results::ResultsSink;
use super::Resume;
use crate::protocol::SessionMeta;
use anyhow::{Context, Result};
use futures_util::stream::{SplitSink, StreamExt};
use futures_util::SinkExt;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};

/// A blackholed host can otherwise take minutes to fail at the TCP level, and a TLS
/// handshake can stall indefinitely.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A vendor that stops reading leaves a send stuck forever once the TCP window fills.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
/// After the final message (Deepgram's CloseStream) the vendor flushes its last results
/// and closes; wait this long for that before sending our own Close.
const FINAL_RESULTS_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the reader gets to log the vendor's last words after our Close.
const CLOSE_GRACE: Duration = Duration::from_secs(2);

type Sink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

pub struct WsConn {
    sink: Sink,
    reader: JoinHandle<()>,
}

impl WsConn {
    /// `headers` are (name, value) pairs added to the handshake request.
    ///
    /// `results`, when `Some`, is started only after the WebSocket handshake succeeds so
    /// a refused initial open never emits a phantom `session.start`.
    pub async fn connect(
        url: &str,
        headers: &[(&str, String)],
        label: &'static str,
        call_id: String,
        results: Option<(&mut ResultsSink, &SessionMeta, Resume)>,
    ) -> Result<Self> {
        Self::connect_with_error_detector(url, headers, label, call_id, results, None).await
    }

    /// Like `connect`, with a vendor-specific check run on every text message: if it
    /// returns a description, the message is an API error and is logged at `warn` through
    /// `warn_throttled!` (class `vendor-error`, throttled per adapter process-wide, every
    /// one counted in `demarc_downstream_errors_total`) instead of at `debug`.
    pub async fn connect_with_error_detector(
        url: &str,
        headers: &[(&str, String)],
        label: &'static str,
        call_id: String,
        results: Option<(&mut ResultsSink, &SessionMeta, Resume)>,
        detect_error: Option<fn(&str) -> Option<String>>,
    ) -> Result<Self> {
        let mut request = url
            .into_client_request()
            .with_context(|| format!("bad downstream url {url:?}"))?;
        for (name, value) in headers {
            request.headers_mut().insert(
                name.parse::<HeaderName>()
                    .with_context(|| format!("bad header name {name:?}"))?,
                HeaderValue::from_str(value).context("header value is not valid ASCII")?,
            );
        }

        // Vendor responses are small JSON; see `WS_READ_BUFFER_BYTES` for why not 128 KiB.
        let config =
            WebSocketConfig::default().read_buffer_size(crate::server::WS_READ_BUFFER_BYTES);
        let (ws, _resp) = bounded(
            CONNECT_TIMEOUT,
            &format!("connecting to {label} downstream"),
            connect_async_with_config(request, Some(config), false),
        )
        .await?;
        let (sink, mut stream) = ws.split();
        // Start the results sink only after the vendor handshake has succeeded so a
        // refused initial open never emits a phantom `session.start`.
        let mut results = results.map(|(sink, meta, resume)| sink.start(meta, resume));

        // The vendor talks back (transcripts, events, errors). Someone must read it or
        // the socket's flow control eventually stalls our writes; relay it as logs.
        let reader = tokio::spawn(async move {
            while let Some(msg) = stream.next().await {
                match msg {
                    Ok(Message::Text(text)) => {
                        // Results first: the sink records every vendor text message,
                        // error events included, so a consumer sees the error in sequence
                        // with the transcripts. Never waits: a slow sink drops here instead
                        // of stalling this reader, which would stall the vendor socket and
                        // audio writes.
                        if let Some(results) = &mut results {
                            results.offer(&text);
                        }
                        // Then the error check, which replaces the debug line below. Also
                        // non-blocking: the throttle is a short in-memory lookup.
                        if let Some(detail) = detect_error.and_then(|f| f(&text)) {
                            let err = anyhow::Error::new(crate::errclass::VendorApiError(detail));
                            crate::warn_throttled!(
                                label,
                                &err,
                                "downstream reported an error",
                                call_id
                            );
                            continue;
                        }
                        // Transcripts are personal data and high-volume: debug, not info.
                        tracing::debug!(call_id, downstream = label, response = %truncate(&text, 512), "downstream message");
                    }
                    Ok(Message::Close(frame)) => {
                        tracing::info!(call_id, downstream = label, ?frame, "downstream closed");
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!(call_id, downstream = label, error = %e, "downstream read ended");
                        break;
                    }
                }
            }
        });

        Ok(Self { sink, reader })
    }

    pub async fn send(&mut self, msg: Message) -> Result<()> {
        bounded(SEND_TIMEOUT, "downstream send", self.sink.send(msg)).await
    }

    pub async fn flush(&mut self) -> Result<()> {
        bounded(SEND_TIMEOUT, "downstream flush", self.sink.flush()).await
    }

    /// Optionally send one last protocol message (e.g. Deepgram's CloseStream), then
    /// close the socket and give the reader a moment to log the vendor's final words.
    pub async fn close(mut self, final_msg: Option<Message>) -> Result<()> {
        if let Some(msg) = final_msg {
            // The vendor answers the final message by flushing its last results and
            // closing. Closing first can cut those results off, so wait for it.
            if self.send(msg).await.is_ok() {
                let _ = tokio::time::timeout(FINAL_RESULTS_TIMEOUT, &mut self.reader).await;
            }
        }
        let _ = self.send(Message::Close(None)).await;
        let _ = self.flush().await;
        // A finished JoinHandle must not be polled again.
        if !self.reader.is_finished() {
            let _ = tokio::time::timeout(CLOSE_GRACE, &mut self.reader).await;
        }
        if !self.reader.is_finished() {
            self.reader.abort();
            // Reaped so its `ResultsTx` handle is dropped before `ResultsSink::finish`.
            let _ = (&mut self.reader).await;
        }
        Ok(())
    }
}

/// Run a downstream I/O future under `limit`; a timeout is an `Err` like any other I/O
/// failure, so the adapter's reconnect path handles it.
async fn bounded<T, E>(
    limit: Duration,
    what: &str,
    fut: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    match tokio::time::timeout(limit, fut).await {
        Ok(res) => res.with_context(|| what.to_string()),
        Err(_) => {
            Err(crate::errclass::TimedOutError(format!("{what} timed out after {limit:?}")).into())
        }
    }
}

impl Drop for WsConn {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::SinkExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn bounded_turns_a_stall_into_an_error() {
        let stalled = std::future::pending::<std::result::Result<(), std::io::Error>>();
        let err = bounded(Duration::from_millis(50), "downstream send", stalled)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "got: {err}");
    }

    #[tokio::test]
    async fn bounded_passes_through_results_and_errors() {
        let ok = bounded(Duration::from_secs(1), "x", async {
            Ok::<_, std::io::Error>(7)
        });
        assert_eq!(ok.await.unwrap(), 7);
        let failed = bounded(Duration::from_secs(1), "writing", async {
            Err::<(), _>(std::io::Error::other("boom"))
        });
        let err = failed.await.unwrap_err();
        assert!(format!("{err:#}").contains("writing: boom"), "got: {err:#}");
    }

    /// The vendor flushes its final results after the final message and then closes. We
    /// must not send our own Close before that, or the results can be cut off.
    #[tokio::test]
    async fn final_message_is_followed_by_waiting_for_the_vendor_to_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let vendor = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let msg = ws.next().await.unwrap().unwrap();
            assert_eq!(msg, Message::Text("fin".into()));
            // "Flushing results" for a while: the client must stay quiet meanwhile.
            let client_spoke = tokio::time::timeout(Duration::from_millis(300), ws.next())
                .await
                .is_ok();
            ws.send(Message::Text("last-words".into())).await.unwrap();
            ws.send(Message::Close(None)).await.unwrap();
            client_spoke
        });

        let conn = WsConn::connect(&format!("ws://{addr}"), &[], "test", "c1".into(), None)
            .await
            .unwrap();
        conn.close(Some(Message::Text("fin".into()))).await.unwrap();
        assert!(
            !vendor.await.unwrap(),
            "client sent a frame before the vendor closed"
        );
    }
}
