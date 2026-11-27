//! `/healthz` and `/readyz`: what a load balancer, a Kubernetes probe and the Docker
//! HEALTHCHECK see.

#[allow(dead_code)]
mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::{connect_sender, send_frames, send_metadata};
use demarc::config::Config;
use demarc::health;
use demarc::server::Server;
use tokio::net::TcpListener;
use tokio::sync::watch;

struct Rig {
    ingest: SocketAddr,
    health: SocketAddr,
    shutdown: watch::Sender<bool>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn start(server_toml: &str) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let toml = format!(
        "[server]\nlisten = \"127.0.0.1:0\"\n{server_toml}\n[metrics]\nlisten = \"\"\n\
         [[adapter]]\ntype = \"file\"\ndir = {:?}\nformat = \"raw\"\n",
        dir.path()
    );
    let cfg = Config::from_toml(&toml, &Default::default()).unwrap();
    let server = Server::bind(cfg).await.unwrap();
    let ingest = server.local_addr;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health_addr = listener.local_addr().unwrap();
    tokio::spawn(health::serve(listener, server.health()));
    let (shutdown, rx) = watch::channel(false);
    let server = tokio::spawn(server.run(rx));
    Rig {
        ingest,
        health: health_addr,
        shutdown,
        server,
        _dir: dir,
    }
}

async fn wait_for_status(addr: SocketAddr, path: &str, want: u16) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (code, body) = health::get(addr, path).await.unwrap();
        if code == want {
            return body;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{path} stayed at {code}, wanted {want}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn healthz_and_readyz_are_200_on_a_running_server() {
    let rig = start("").await;
    assert_eq!(health::get(rig.health, "/healthz").await.unwrap().0, 200);
    assert_eq!(
        health::get(rig.health, "/readyz").await.unwrap(),
        (200, "ready\n".into())
    );
    health::probe(rig.health, "/healthz")
        .await
        .expect("the --healthcheck probe passes");
    assert_eq!(health::get(rig.health, "/nope").await.unwrap().0, 404);
    rig.shutdown.send(true).unwrap();
    rig.server.await.unwrap();
}

#[tokio::test]
async fn readyz_turns_503_on_shutdown_while_healthz_stays_200() {
    let rig = start("drain_deadline = \"2s\"").await;
    // A live call keeps the drain open, so this checks readiness *during* shutdown.
    let mut ws = connect_sender(rig.ingest, "/audio").await;
    send_metadata(&mut ws, "health-0001", 8000).await;
    send_frames(&mut ws, 0..5).await;
    assert_eq!(health::get(rig.health, "/readyz").await.unwrap().0, 200);

    rig.shutdown.send(true).unwrap();
    let body = wait_for_status(rig.health, "/readyz", 503).await;
    assert!(body.contains("shutting down"), "{body:?}");
    assert_eq!(
        health::get(rig.health, "/healthz").await.unwrap().0,
        200,
        "liveness must not fail during a drain, or the orchestrator kills it mid-flush"
    );
    drop(ws);
    rig.server.await.unwrap();
}

#[tokio::test]
async fn readyz_is_503_at_max_sessions_and_recovers_when_a_call_ends() {
    let rig = start("max_sessions = 1").await;
    let mut ws = connect_sender(rig.ingest, "/audio").await;
    send_metadata(&mut ws, "health-0002", 8000).await;
    send_frames(&mut ws, 0..2).await;
    let body = wait_for_status(rig.health, "/readyz", 503).await;
    assert!(body.contains("max_sessions"), "{body:?}");
    assert_eq!(health::get(rig.health, "/healthz").await.unwrap().0, 200);

    // While /readyz reports 503 at max_sessions, an over-capacity upgrade also gets HTTP 503.
    let err = tokio_tungstenite::connect_async(format!("ws://{}/audio", rig.ingest))
        .await
        .expect_err("over-capacity connection must be refused");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(
                resp.status(),
                tokio_tungstenite::tungstenite::http::StatusCode::SERVICE_UNAVAILABLE
            );
        }
        other => panic!("expected HTTP 503, got {other:?}"),
    }

    drop(ws);
    wait_for_status(rig.health, "/readyz", 200).await;
    rig.shutdown.send(true).unwrap();
    rig.server.await.unwrap();
}

/// Read until the server closes; `None` if it hasn't within `within`.
async fn read_until_closed(
    stream: &mut tokio::net::TcpStream,
    within: Duration,
) -> Option<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut out = Vec::new();
    match tokio::time::timeout(within, stream.read_to_end(&mut out)).await {
        Ok(Ok(_)) => Some(out),
        Ok(Err(_)) => Some(out), // a reset is a close too
        Err(_) => None,
    }
}

#[tokio::test]
async fn a_probe_that_never_finishes_its_request_is_disconnected() {
    use tokio::io::AsyncWriteExt;
    let rig = start("").await;
    let mut slow = tokio::net::TcpStream::connect(rig.health).await.unwrap();
    slow.write_all(b"GET /hea").await.unwrap();
    let got = read_until_closed(&mut slow, Duration::from_secs(5))
        .await
        .expect("the listener must drop a client that stalls mid-request");
    assert!(got.is_empty(), "no answer to half a request: {got:?}");
    rig.shutdown.send(true).unwrap();
    rig.server.await.unwrap();
}

#[tokio::test]
async fn oversized_and_garbage_requests_get_an_answer_and_a_close_not_a_hang() {
    use tokio::io::AsyncWriteExt;
    let rig = start("").await;
    for request in [vec![b'A'; 64 * 1024], b"\xff\xfe\x00 \x80\r\n\r\n".to_vec()] {
        let mut s = tokio::net::TcpStream::connect(rig.health).await.unwrap();
        // The server stops reading at its cap, so a big write may hit a closed socket.
        let _ = s.write_all(&request).await;
        let got = read_until_closed(&mut s, Duration::from_secs(1))
            .await
            .expect("answered and closed well inside the request timeout");
        assert!(
            got.starts_with(b"HTTP/1.1 405 "),
            "{:?}",
            String::from_utf8_lossy(&got)
        );
    }
    // And it still serves real probes afterwards.
    assert_eq!(health::get(rig.health, "/healthz").await.unwrap().0, 200);
    rig.shutdown.send(true).unwrap();
    rig.server.await.unwrap();
}
