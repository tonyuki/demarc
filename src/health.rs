//! Liveness and readiness endpoints for load balancers, Kubernetes probes and the Docker
//! `HEALTHCHECK`.
//!
//! This is its own tiny listener rather than a route on the metrics port (the Prometheus
//! exporter serves every path as metrics and can't be given extra routes) or on the ingest
//! port (that one speaks WebSocket to senders; probe traffic doesn't belong there).
//! It is a hand-rolled HTTP/1.1 responder because it answers exactly two fixed paths and
//! pulling in an HTTP server crate for that isn't worth the dependency.
//!
//! - `GET /healthz`: liveness. 200 whenever the process can answer at all. It deliberately
//!   checks nothing else: a restart cannot fix a vendor outage, so downstream state must
//!   never fail it.
//! - `GET /readyz`: 200 while the ingest listener is accepting, the server is not shutting
//!   down and a session slot is free; otherwise 503 with the reason in the body.
//!
//! Why at `max_sessions` is not ready: at capacity the accept loop already turns new calls
//! away with HTTP 503, so a balancer with another instance should send them there
//! instead. It costs nothing for live calls, which readiness never touches.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// A probe that can't send its request and read the answer in this long is dropped.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
/// Probe connections served at once; extra ones are dropped, so the endpoint can't pile
/// up tasks.
const MAX_CONNECTIONS: usize = 64;
/// Request bytes read. Only the request line matters, but the headers are read too (up to
/// this cap) so the socket isn't closed with unread input, which makes the kernel send RST.
const MAX_REQUEST_BYTES: usize = 4096;

/// What the server publishes for the probes. Written by `Server`, read by the listener.
pub struct Health {
    accepting: AtomicBool,
    /// Admitted sessions; the same counter the accept loop enforces `max_sessions` on.
    active: Arc<AtomicUsize>,
    max_sessions: usize,
}

impl Health {
    pub(crate) fn new(active: Arc<AtomicUsize>, max_sessions: usize) -> Self {
        Self {
            accepting: AtomicBool::new(true),
            active,
            max_sessions,
        }
    }

    pub(crate) fn stop_accepting(&self) {
        self.accepting.store(false, Ordering::Release);
    }

    /// `Ok` when ready, otherwise the reason it is not.
    pub fn readiness(&self) -> std::result::Result<(), &'static str> {
        if !self.accepting.load(Ordering::Acquire) {
            return Err("not accepting: shutting down");
        }
        if self.max_sessions != 0 && self.active.load(Ordering::Acquire) >= self.max_sessions {
            return Err("at max_sessions");
        }
        Ok(())
    }
}

/// Serve `/healthz` and `/readyz` on `listener` for the life of the process. It keeps
/// answering through the shutdown drain, so `/readyz` can say 503 while sessions finish;
/// the process exiting is what ends it.
pub async fn serve(listener: TcpListener, health: Arc<Health>) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                tracing::warn!(error = %e, "health accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        // Full: close it at once rather than queue. Anyone who can reach this port can hold
        // every slot for REQUEST_TIMEOUT at a time and so fail liveness, which is why the
        // default bind is loopback (ARCHITECTURE.md, "Health and readiness").
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            continue;
        };
        let health = health.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(REQUEST_TIMEOUT, respond(stream, &health)).await;
            drop(permit);
        });
    }
}

async fn respond(mut stream: TcpStream, health: &Health) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(256);
    let mut chunk = [0u8; 512];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < MAX_REQUEST_BYTES {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let line =
        String::from_utf8_lossy(buf.split(|b| *b == b'\r').next().unwrap_or(&[])).into_owned();
    let mut parts = line.split_ascii_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");

    let (status, body) = match (method, path) {
        ("GET" | "HEAD", "/healthz") => ("200 OK", "ok\n".to_string()),
        ("GET" | "HEAD", "/readyz") => match health.readiness() {
            Ok(()) => ("200 OK", "ready\n".to_string()),
            Err(why) => ("503 Service Unavailable", format!("{why}\n")),
        },
        ("GET" | "HEAD", _) => ("404 Not Found", "not found\n".to_string()),
        _ => ("405 Method Not Allowed", "method not allowed\n".to_string()),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    if method != "HEAD" {
        stream.write_all(body.as_bytes()).await?;
    }
    stream.shutdown().await
}

/// GET `path` on `addr` and return the status line's code and the body. Used by
/// `demarc --healthcheck` (the runtime image has no curl, so the binary probes itself)
/// and by the tests.
pub async fn get(addr: SocketAddr, path: &str) -> Result<(u16, String)> {
    let attempt = async {
        let mut stream = TcpStream::connect(addr).await?;
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).await?;
        Ok::<_, std::io::Error>(resp)
    };
    let resp = tokio::time::timeout(Duration::from_secs(3), attempt)
        .await
        .context("health request timed out")?
        .with_context(|| format!("health request to {addr} failed"))?;
    let text = String::from_utf8_lossy(&resp);
    let code = text
        .lines()
        .next()
        .and_then(|l| l.split_ascii_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .with_context(|| format!("malformed response from {addr}"))?;
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or("")
        .to_string();
    Ok((code, body))
}

/// Succeeds only if `path` answers 200.
pub async fn probe(addr: SocketAddr, path: &str) -> Result<()> {
    let (code, body) = get(addr, path).await?;
    if code != 200 {
        bail!("{path} on {addr} answered {code}: {}", body.trim());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_sessions_zero_means_unlimited_for_readiness_as_for_admission_and_the_gauge() {
        let active = Arc::new(AtomicUsize::new(0));
        let health = Health::new(active.clone(), 0);
        assert!(health.readiness().is_ok());
        active.store(100_000, Ordering::Release);
        assert!(
            health.readiness().is_ok(),
            "0 is unlimited, never 'at max_sessions'"
        );
    }
}
