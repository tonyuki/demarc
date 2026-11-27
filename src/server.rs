//! The accept loop: accepts sender connections, enforces `max_sessions` at admission
//! (never on live calls), spawns one Session per connection, and drains cleanly on
//! shutdown. It is never blocked by any one call.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Error as WsError;

use crate::access::{self, Cidr};
use crate::buffer::MemoryBudget;
use crate::config::Config;
use crate::health::Health;
use crate::session;

/// How long a client gets to complete the WS upgrade handshake once TCP accepts it.
/// Without this, a client that opens a socket and never finishes the HTTP request
/// (deliberately or not) holds a task and a file descriptor forever — that happens
/// before admission, so `max_sessions` doesn't bound it (slowloris).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Floor for the cap on connections that are TCP-accepted but not yet admitted (still
/// handshaking); see `pending_handshake_cap`.
const MIN_PENDING_HANDSHAKES: usize = 1024;

/// Pause after a failed `accept()` (e.g. out of file descriptors) so the loop doesn't
/// spin at 100% CPU retrying.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Read buffer per WebSocket connection, sender side and downstream side. tungstenite 0.25
/// raised its default from 4 KiB to 128 KiB, allocated up front, which at `max_sessions`
/// senders plus their downstream sockets is a large fixed cost for 20 ms frames. 4 KiB is
/// what 0.24 used; a bigger message still grows the buffer to fit. Received frames are
/// slices of this buffer, so a queued frame keeps the block it was read into alive.
pub(crate) const WS_READ_BUFFER_BYTES: usize = 4 * 1024;

/// The sender-side socket config. tungstenite's default (64 MiB per message) would
/// multiply by the queue depth, so both caps come from `[server].max_message_bytes`.
fn sender_ws_config(max_message_bytes: usize) -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(WS_READ_BUFFER_BYTES)
        .max_message_size(Some(max_message_bytes))
        .max_frame_size(Some(max_message_bytes))
}

pub struct Server {
    listener: TcpListener,
    cfg: Arc<Config>,
    health: Arc<Health>,
    active: Arc<AtomicUsize>,
    allow: Arc<Vec<Cidr>>,
    pub local_addr: std::net::SocketAddr,
}

impl Server {
    pub async fn bind(cfg: Config) -> Result<Self> {
        let allow = access::parse_cidrs(&cfg.server.allow_cidrs).context("[server].allow_cidrs")?;
        let listener = TcpListener::bind(&cfg.server.listen)
            .await
            .with_context(|| format!("binding {}", cfg.server.listen))?;
        let local_addr = listener.local_addr()?;
        sweep_orphan_dirs(&cfg.adapters);
        let active = Arc::new(AtomicUsize::new(0));
        let health = Arc::new(Health::new(active.clone(), cfg.server.max_sessions));
        Ok(Self {
            listener,
            cfg: Arc::new(cfg),
            health,
            active,
            allow: Arc::new(allow),
            local_addr,
        })
    }

    /// What `/readyz` reads: bound and accepting, not shutting down, a slot free.
    pub fn health(&self) -> Arc<Health> {
        self.health.clone()
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let active = self.active.clone();
        let pending_handshakes = Arc::new(Semaphore::new(pending_handshake_cap(
            self.cfg.server.max_sessions,
        )));
        let budget = Arc::new(MemoryBudget::new(self.cfg.buffer.max_total_bytes));
        let results_budget = Arc::new(MemoryBudget::with_gauge(
            self.cfg.buffer.max_results_bytes,
            "demarc_results_buffered_bytes",
        ));
        let mut sessions: JoinSet<()> = JoinSet::new();

        // 0 means unlimited; the gauge is the static ceiling that `sessions_active` is
        // divided by.
        metrics::gauge!("demarc_max_sessions").set(self.cfg.server.max_sessions as f64);

        tracing::info!(
            addr = %self.local_addr,
            path = %self.cfg.server.path,
            token_required = self.cfg.server.auth_token.is_some(),
            allow_cidrs = self.allow.len(),
            "demarc listening"
        );
        if !self.local_addr.ip().is_loopback()
            && self.cfg.server.auth_token.is_none()
            && self.allow.is_empty()
        {
            tracing::warn!(
                addr = %self.local_addr,
                "ingest listener is reachable beyond loopback with no auth_token and no allow_cidrs; \
                 anyone who can reach it can open sessions"
            );
        }

        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(pair) => pair,
                        Err(e) => {
                            tracing::warn!(error = %e, "accept failed");
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                            continue;
                        }
                    };
                    // Source allowlist first: a peer outside it costs one accept and a close,
                    // no handshake task and no pending-handshake permit.
                    if !access::ip_allowed(&self.allow, peer.ip()) {
                        tracing::debug!(%peer, "connection from outside allow_cidrs; dropping");
                        count_rejected("not_allowed");
                        continue;
                    }
                    // Never wait for a permit: the accept loop must not block.
                    let Ok(handshake_permit) = pending_handshakes.clone().try_acquire_owned() else {
                        tracing::warn!(%peer, "too many pending handshakes; dropping connection");
                        count_rejected("handshake_cap");
                        continue;
                    };
                    let cfg = self.cfg.clone();
                    let active = active.clone();
                    let budget = budget.clone();
                    let results_budget = results_budget.clone();
                    let shutdown = shutdown.clone();
                    sessions.spawn(async move {
                        handle_connection(stream, peer, cfg, handshake_permit, active, budget, results_budget, shutdown).await;
                    });
                    // Opportunistically reap finished sessions so the set doesn't grow
                    // for the process lifetime.
                    while let Some(res) = sessions.try_join_next() {
                        log_if_panicked(res);
                    }
                },
                _ = crate::session::shutdown_requested(&mut shutdown) => break,
            }
        }

        // Stop accepting; sessions see the same shutdown signal and drain their buffers.
        // Readiness flips first so a balancer stops routing here during the drain.
        self.health.stop_accepting();
        drop(self.listener);
        // A session notices shutdown at once, unless its reader is inside a Ping write
        // to a sender that stopped reading (bounded by SENDER_WRITE_TIMEOUT); from then
        // on its drain and Close share one `drain_deadline`. The 2 s on top covers its
        // final bookkeeping, so the server never gives up on a session still inside its
        // own bound.
        let deadline = self.cfg.server.drain_deadline
            + crate::session::SENDER_WRITE_TIMEOUT
            + std::time::Duration::from_secs(2);
        tracing::info!(
            sessions = sessions.len(),
            drain_deadline_s = deadline.as_secs(),
            "shutdown: draining sessions"
        );
        let drain = async {
            while let Some(res) = sessions.join_next().await {
                log_if_panicked(res);
            }
        };
        if tokio::time::timeout(deadline, drain).await.is_err() {
            tracing::warn!("drain deadline exceeded; abandoning remaining sessions");
        }
        tracing::info!("demarc stopped");
    }
}

/// Sweep every configured file-adapter and results `dir` for orphaned `*.part` files at
/// startup, deduplicating directories shared across multiple adapters or results sinks.
fn sweep_orphan_dirs(adapters: &[crate::config::AdapterCfg]) -> usize {
    let mut swept: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut found = 0;
    for a in adapters {
        match a {
            crate::config::AdapterCfg::File { dir, .. } => {
                if swept.insert(dir.as_str()) {
                    found += crate::adapter::file::sweep_orphans(dir);
                }
            }
            crate::config::AdapterCfg::Deepgram { results, .. }
            | crate::config::AdapterCfg::OpenaiRealtime { results, .. } => {
                for r in results {
                    if let Some(dir) = r.dir.as_deref() {
                        if swept.insert(dir) {
                            found += crate::adapter::file::sweep_orphans(dir);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// Past this many connections still handshaking, new TCP streams are dropped at once, so a
/// connection flood can't pile up tasks and file descriptors ahead of `max_sessions`. It
/// is never below `max_sessions`: a legitimate burst that fills every slot at once must
/// not be refused before admission even looks at it. Unlimited sessions mean unlimited
/// handshakes too (still each bounded by `HANDSHAKE_TIMEOUT`).
fn pending_handshake_cap(max_sessions: usize) -> usize {
    if max_sessions == 0 {
        Semaphore::MAX_PERMITS
    } else {
        max_sessions.clamp(MIN_PENDING_HANDSHAKES, Semaphore::MAX_PERMITS)
    }
}

fn log_if_panicked(res: std::result::Result<(), JoinError>) {
    if let Err(e) = res {
        if e.is_panic() {
            tracing::error!(error = %e, "session task panicked");
        }
    }
}

// Each argument is a distinct piece of per-connection or process-wide state; bundling
// them into a struct only to satisfy the lint would hide which is which.
#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    cfg: Arc<Config>,
    handshake_permit: OwnedSemaphorePermit,
    active: Arc<AtomicUsize>,
    budget: Arc<MemoryBudget>,
    results_budget: Arc<MemoryBudget>,
    shutdown: watch::Receiver<bool>,
) {
    let expected_path = cfg.server.path.clone();
    let expected_token = cfg.server.auth_token.clone();
    let max_sessions = cfg.server.max_sessions;
    // Owned outside the handshake future so a slot admitted in the callback is still
    // dropped immediately if writing the 101 response fails, times out, or is aborted.
    let mut slot: Option<SlotGuard> = None;
    let mut rejected_reason: Option<&'static str> = None;
    let handshake = {
        let slot_out = &mut slot;
        let rejected_out = &mut rejected_reason;
        let active_for_cb = active.clone();
        // The Err size is tungstenite's callback signature, not ours to shrink.
        #[allow(clippy::result_large_err)]
        let check_handshake =
            move |req: &Request, resp: Response| -> std::result::Result<Response, ErrorResponse> {
                if req.uri().path() != expected_path {
                    let mut not_found = ErrorResponse::new(Some("not found".into()));
                    *not_found.status_mut() = StatusCode::NOT_FOUND;
                    return Err(not_found);
                }
                if let Some(expected) = &expected_token {
                    let header = |name: &str| req.headers().get(name).and_then(|v| v.to_str().ok());
                    if !access::token_matches(
                        expected,
                        req.uri().query(),
                        header("authorization"),
                        header("x-demarc-token"),
                    ) {
                        *rejected_out = Some("unauthorized");
                        let mut denied = ErrorResponse::new(Some("unauthorized".into()));
                        *denied.status_mut() = StatusCode::UNAUTHORIZED;
                        return Err(denied);
                    }
                }
                // Admission control, atomically: never over-admit under a connection burst.
                // Runs inside the upgrade callback so over-capacity senders get HTTP 503
                // rather than a 101 upgrade followed by a WS Close frame.
                match admit(&active_for_cb, max_sessions) {
                    Some(guard) => {
                        *slot_out = Some(guard);
                        Ok(resp)
                    }
                    None => {
                        *rejected_out = Some("at_capacity");
                        let mut full = ErrorResponse::new(Some("server at capacity".into()));
                        *full.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                        Err(full)
                    }
                }
            };

        let ws_config = sender_ws_config(cfg.server.max_message_bytes);
        tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            tokio_tungstenite::accept_hdr_async_with_config(
                stream,
                check_handshake,
                Some(ws_config),
            ),
        )
        .await
    };
    // The permit only bounds pre-admission handshakes; admitted sessions are bounded by
    // `max_sessions`.
    drop(handshake_permit);
    let ws = match handshake {
        Ok(Ok(ws)) => ws,
        Ok(Err(e)) => {
            // `check_handshake`'s 401 and 503 come back as the responses it built (and
            // `rejected_reason` still preserves the cause if the peer closed before the
            // HTTP response finished writing); anything else (bad path, not an upgrade,
            // post-admission write failure) is a failed handshake.
            let reason = rejected_reason.unwrap_or_else(|| match &e {
                WsError::Http(resp) if resp.status() == StatusCode::UNAUTHORIZED => "unauthorized",
                WsError::Http(resp) if resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
                    "at_capacity"
                }
                _ => "handshake_failed",
            });
            if reason == "at_capacity" {
                tracing::warn!(%peer, max_sessions, "at capacity; rejecting new session");
            } else {
                // `e` for a rejected upgrade is just the status line; the request URI (which can
                // carry `?token=`) is never logged.
                tracing::debug!(%peer, error = %e, "handshake rejected");
            }
            count_rejected(reason);
            return;
        }
        Err(_) => {
            match rejected_reason {
                Some("at_capacity") => {
                    tracing::warn!(%peer, max_sessions, "at capacity; rejecting new session");
                    count_rejected("at_capacity");
                }
                Some(reason) => {
                    tracing::debug!(%peer, reason, "handshake rejected; response write timed out");
                    count_rejected(reason);
                }
                None => {
                    tracing::debug!(%peer, "handshake timed out; dropping half-open connection");
                    count_rejected("handshake_timeout");
                }
            }
            return;
        }
    };

    // `slot` releases the admission slot even if `run_session` panics or is aborted.
    debug_assert!(slot.is_some(), "admitted handshake must hold a slot");
    session::run_session(ws, cfg, budget, results_budget, shutdown).await;
    drop(slot);
}

/// `demarc_sessions_rejected_total{reason}`: a connection that never became a session.
/// Reasons: `at_capacity` (`max_sessions` reached: HTTP 503), `handshake_cap` (too many
/// pending handshakes), `handshake_failed` (bad path or not a WebSocket upgrade),
/// `handshake_timeout`, `unauthorized` (`auth_token` set and the request lacked it: the
/// 401), `not_allowed` (peer outside `allow_cidrs`, dropped at accept).
fn count_rejected(reason: &'static str) {
    metrics::counter!("demarc_sessions_rejected_total", "reason" => reason).increment(1);
}

/// An admitted session's claim on one `max_sessions` slot; released on drop.
struct SlotGuard(Arc<AtomicUsize>);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn admit(active: &Arc<AtomicUsize>, max: usize) -> Option<SlotGuard> {
    if max == 0 {
        active.fetch_add(1, Ordering::AcqRel);
        return Some(SlotGuard(active.clone()));
    }
    active
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
            (cur < max).then_some(cur + 1)
        })
        .ok()
        .map(|_| SlotGuard(active.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    #[test]
    fn admit_enforces_the_cap_and_zero_means_unlimited() {
        let active = Arc::new(AtomicUsize::new(0));
        let first = admit(&active, 2).expect("first admission");
        let _second = admit(&active, 2).expect("second admission");
        assert!(
            admit(&active, 2).is_none(),
            "third admission must be rejected"
        );
        drop(first);
        assert!(
            admit(&active, 2).is_some(),
            "capacity frees up when a session ends"
        );

        let unlimited = Arc::new(AtomicUsize::new(0));
        let guards: Vec<_> = (0..10_000)
            .map(|_| admit(&unlimited, 0).expect("unlimited admits everyone"))
            .collect();
        assert_eq!(unlimited.load(Ordering::Acquire), 10_000);
        drop(guards);
        assert_eq!(unlimited.load(Ordering::Acquire), 0);
    }

    #[test]
    fn the_handshake_cap_never_refuses_a_burst_admission_would_accept() {
        assert_eq!(pending_handshake_cap(10), MIN_PENDING_HANDSHAKES);
        assert_eq!(pending_handshake_cap(2000), 2000);
        assert_eq!(pending_handshake_cap(0), Semaphore::MAX_PERMITS);
        assert_eq!(pending_handshake_cap(usize::MAX), Semaphore::MAX_PERMITS);
    }

    #[test]
    fn the_sender_socket_caps_messages_and_frames_and_keeps_a_small_read_buffer() {
        let c = sender_ws_config(65_536);
        assert_eq!(c.max_message_size, Some(65_536));
        assert_eq!(c.max_frame_size, Some(65_536));
        assert_eq!(c.read_buffer_size, WS_READ_BUFFER_BYTES);
    }

    /// Start a server with `extra` under `[server]`, send one `len`-byte message, and
    /// report whether the connection is still up a moment later.
    async fn survives_a_message_of(len: usize, extra: &str) -> bool {
        let dir = tempfile::tempdir().unwrap();
        let toml = format!(
            "[server]\nlisten = \"127.0.0.1:0\"\n{extra}\n[metrics]\nlisten = \"\"\n[[adapter]]\ntype = \"file\"\ndir = {:?}\nformat = \"raw\"\n",
            dir.path()
        );
        let cfg = Config::from_toml(&toml, &Default::default()).unwrap();
        let server = Server::bind(cfg).await.unwrap();
        let addr = server.local_addr;
        let (shutdown, rx) = watch::channel(false);
        let server_task = tokio::spawn(server.run(rx));

        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/audio"))
            .await
            .unwrap();
        // A big enough message can be cut off mid-write by the server hanging up.
        let survived = ws.send(Message::Binary(vec![0; len].into())).await.is_ok() && {
            let next = tokio::time::timeout(
                Duration::from_millis(500),
                futures_util::StreamExt::next(&mut ws),
            )
            .await;
            if let Ok(next) = &next {
                assert!(
                    matches!(next, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
                    "{next:?}"
                );
            }
            next.is_err() // nothing came back: still connected
        };

        shutdown.send(true).unwrap();
        server_task.await.unwrap();
        survived
    }

    #[tokio::test]
    async fn oversized_inbound_message_ends_the_connection() {
        // With tungstenite's 64 MiB default this message would be accepted and the
        // connection would stay open until the idle timeout.
        let max = Config::from_toml(
            "[[adapter]]\ntype = \"file\"\ndir = \"/tmp\"",
            &Default::default(),
        )
        .unwrap()
        .server
        .max_message_bytes;
        assert!(
            survives_a_message_of(max, "").await,
            "a message at the limit is accepted"
        );
        assert!(
            !survives_a_message_of(max + 1, "").await,
            "server must drop an oversized message"
        );
    }

    #[tokio::test]
    async fn max_message_bytes_admits_mod_audio_fork_batches() {
        // mod_audio_fork after a stall: its whole 2s buffer of 16 kHz stereo in one message.
        let batch = 2 * 16_000 * 2 * 2;
        assert!(
            !survives_a_message_of(batch, "").await,
            "over the 64 KiB default"
        );
        assert!(survives_a_message_of(batch, "max_message_bytes = \"2MiB\"").await);
    }

    #[tokio::test]
    async fn slot_is_released_when_the_session_task_panics() {
        let active = Arc::new(AtomicUsize::new(0));
        let slot = admit(&active, 1).unwrap();
        let task = tokio::spawn(async move {
            let _slot = slot;
            panic!("boom");
        });
        assert!(task.await.unwrap_err().is_panic());
        assert_eq!(
            active.load(Ordering::Acquire),
            0,
            "a panic must not leak the slot"
        );
        assert!(admit(&active, 1).is_some());
    }

    #[tokio::test]
    async fn slot_is_released_when_peer_drops_during_admitted_handshake() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let toml = format!(
            "[server]\nlisten = \"127.0.0.1:0\"\nmax_sessions = 1\n[metrics]\nlisten = \"\"\n\
             [[adapter]]\ntype = \"file\"\ndir = {:?}\nformat = \"raw\"\n",
            dir.path()
        );
        let cfg = Config::from_toml(&toml, &Default::default()).unwrap();
        let server = Server::bind(cfg).await.unwrap();
        let addr = server.local_addr;
        let active = server.active.clone();
        let (shutdown, rx) = watch::channel(false);
        let server_task = tokio::spawn(server.run(rx));

        // Send a valid WebSocket upgrade request and immediately reset/drop the TCP
        // socket so the callback admits the slot while writing the 101 response races
        // with peer disconnect. Repeat several times to cover both mid-write failure and
        // immediate post-handshake close.
        for _ in 0..10 {
            let mut raw = TcpStream::connect(addr).await.unwrap();
            let _ = raw
                .write_all(
                    b"GET /audio HTTP/1.1\r\n\
                      Host: localhost\r\n\
                      Upgrade: websocket\r\n\
                      Connection: Upgrade\r\n\
                      Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                      Sec-WebSocket-Version: 13\r\n\r\n",
                )
                .await;
            drop(raw);
        }

        // The single slot must return to 0 and admit a real client. Retry briefly on 503
        // in case loopback `connect` + `drop` left queued connections still being accepted.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while active.load(Ordering::Acquire) != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "active slot leaked after aborted handshakes"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut ws = loop {
            match tokio_tungstenite::connect_async(format!("ws://{addr}/audio")).await {
                Ok((ws, _)) => break ws,
                Err(WsError::Http(resp)) if resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "slot must be free for a real session"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("unexpected connect error after aborted handshakes: {e}"),
            }
        };
        assert_eq!(active.load(Ordering::Acquire), 1);
        let _ = ws.close(None).await;
        drop(ws);

        shutdown.send(true).unwrap();
        server_task.await.unwrap();
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn startup_orphan_sweep_covers_file_and_results_dirs_without_double_counting() {
        let file_dir = tempfile::tempdir().unwrap();
        let results_dir = tempfile::tempdir().unwrap();
        std::fs::write(file_dir.path().join("a.wav.part"), b"RIFF").unwrap();
        std::fs::write(results_dir.path().join("c1.ndjson.part"), b"{}\n").unwrap();
        std::fs::write(results_dir.path().join("c2.ndjson.part"), b"{}\n").unwrap();

        let toml = format!(
            r#"
            [[adapter]]
            type = "file"
            dir = {:?}

            [[adapter]]
            type = "deepgram"
            api_key = "k"
            [[adapter.results]]
            name = "dg-a"
            dir = {:?}
            [[adapter.results]]
            name = "dg-b"
            dir = {:?}

            [[adapter]]
            type = "openai-realtime"
            api_key = "k"
            [adapter.results]
            dir = {:?}
            "#,
            file_dir.path(),
            results_dir.path(),
            results_dir.path(),
            results_dir.path(),
        );
        let cfg = Config::from_toml(&toml, &Default::default()).unwrap();
        assert_eq!(
            sweep_orphan_dirs(&cfg.adapters),
            3,
            "shared results_dir is swept once across deepgram and openai-realtime sinks"
        );
        // Orphan `.part` files are logged and left untouched.
        assert!(file_dir.path().join("a.wav.part").exists());
        assert!(results_dir.path().join("c1.ndjson.part").exists());
        assert!(results_dir.path().join("c2.ndjson.part").exists());
    }
}
