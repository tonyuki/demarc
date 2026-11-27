//! Who gets in: the shared secret (query and header forms) and the source allowlist,
//! against a real demarc on an ephemeral port.

#[allow(dead_code)] // each test file uses a different slice of the helpers
mod common;

use std::sync::OnceLock;

use common::*;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Error as WsError;

const SECRET: &str = "s3cr3t-t0ken";

fn file_adapter(dir: &std::path::Path) -> String {
    format!(
        "[[adapter]]\ntype = \"file\"\ndir = {:?}\nformat = \"raw\"\n",
        dir
    )
}

/// One process-wide recorder, shared by the tests in this file, which run in parallel: each
/// asserts on a lower bound or on a `reason` only it produces.
fn metrics_handle() -> &'static PrometheusHandle {
    static H: OnceLock<PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::set_global_recorder(recorder).expect("install recorder");
        handle
    })
}

/// Current value of `demarc_sessions_rejected_total{reason}`; 0 before the series exists.
fn rejected(reason: &str) -> u64 {
    let prefix = format!("demarc_sessions_rejected_total{{reason=\"{reason}\"}} ");
    metrics_handle()
        .render()
        .lines()
        .find_map(|l| l.strip_prefix(&prefix).map(|v| v.trim().parse().unwrap()))
        .unwrap_or(0)
}

/// The HTTP status of a refused upgrade, panicking if it was accepted or failed otherwise.
fn refused_status<T>(res: Result<T, WsError>) -> u16 {
    match res {
        Err(WsError::Http(resp)) => resp.status().as_u16(),
        Err(e) => panic!("expected an HTTP refusal, got {e}"),
        Ok(_) => panic!("handshake was accepted"),
    }
}

/// An accepted sender's call must reach the adapter, not just the handshake.
async fn assert_call_recorded(mut ws: SenderWs, dir: &std::path::Path, call_id: &str) {
    send_metadata(&mut ws, call_id, 8000).await;
    send_frames(&mut ws, 0..5).await;
    ws.close(None).await.ok();
    wait_for("the call's recording", || {
        std::fs::read_dir(dir)
            .map(|d| {
                d.flatten()
                    .any(|e| e.file_name().to_string_lossy().contains(call_id))
            })
            .unwrap_or(false)
    })
    .await;
}

#[tokio::test]
async fn right_query_token_is_accepted_and_the_call_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter(dir.path()),
        &format!("auth_token = {SECRET:?}"),
    )
    .await;
    let ws = connect_sender(g.addr, &format!("/audio?token={SECRET}")).await;
    assert_call_recorded(ws, dir.path(), "tok-ok").await;
}

#[tokio::test]
async fn wrong_or_missing_token_is_refused_with_401_and_counted_as_unauthorized() {
    let before = rejected("unauthorized");
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter(dir.path()),
        &format!("auth_token = {SECRET:?}"),
    )
    .await;
    for path in [
        "/audio",
        "/audio?token=",
        "/audio?token=wrong",
        "/audio?token=s3cr3t-t0ke",
        "/audio?other=s3cr3t-t0ken",
    ] {
        let res = tokio_tungstenite::connect_async(format!("ws://{}{path}", g.addr)).await;
        assert_eq!(refused_status(res), 401, "{path}");
    }
    // Other tests here also refuse tokens, so this is a lower bound.
    wait_for("five unauthorized rejections", || {
        rejected("unauthorized") >= before + 5
    })
    .await;
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "nothing reached an adapter"
    );
}

#[tokio::test]
async fn a_valid_token_does_not_open_a_wrong_path() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter(dir.path()),
        &format!("auth_token = {SECRET:?}"),
    )
    .await;
    let res =
        tokio_tungstenite::connect_async(format!("ws://{}/nope?token={SECRET}", g.addr)).await;
    assert_eq!(refused_status(res), 404);
}

#[tokio::test]
async fn token_in_a_header_is_accepted_and_a_wrong_one_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter(dir.path()),
        &format!("auth_token = {SECRET:?}"),
    )
    .await;
    let url = format!("ws://{}/audio", g.addr);

    for (name, value, call) in [
        ("Authorization", format!("Bearer {SECRET}"), "hdr-bearer"),
        ("X-Demarc-Token", SECRET.to_string(), "hdr-x"),
    ] {
        let mut req = url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(name, value.parse().unwrap());
        let (ws, _) = tokio_tungstenite::connect_async(req).await.expect(name);
        assert_call_recorded(ws, dir.path(), call).await;

        let mut bad = url.as_str().into_client_request().unwrap();
        bad.headers_mut().insert(name, "wrong".parse().unwrap());
        assert_eq!(
            refused_status(tokio_tungstenite::connect_async(bad).await),
            401,
            "{name}"
        );
    }
}

#[tokio::test]
async fn no_auth_token_configured_means_no_token_is_needed() {
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc(&file_adapter(dir.path())).await;
    let ws = connect_sender(g.addr, "/audio").await;
    assert_call_recorded(ws, dir.path(), "open").await;
}

#[tokio::test]
async fn a_peer_outside_allow_cidrs_is_dropped_before_the_handshake_and_counted() {
    let before = rejected("not_allowed");
    let dir = tempfile::tempdir().unwrap();
    let g = start_demarc_with_server(
        &file_adapter(dir.path()),
        "allow_cidrs = [\"10.0.0.0/8\", \"192.0.2.1\"]",
    )
    .await;
    let res = tokio_tungstenite::connect_async(format!("ws://{}/audio", g.addr)).await;
    assert!(res.is_err(), "127.0.0.1 is not on the allowlist");
    assert!(
        !matches!(res, Err(WsError::Http(_))),
        "dropped at TCP, no HTTP answer"
    );
    // The only test here whose peer is outside the allowlist.
    wait_for("one not_allowed rejection", || {
        rejected("not_allowed") == before + 1
    })
    .await;
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn a_peer_inside_allow_cidrs_still_needs_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let server = format!("allow_cidrs = [\"127.0.0.0/8\"]\nauth_token = {SECRET:?}");
    let g = start_demarc_with_server(&file_adapter(dir.path()), &server).await;
    let res = tokio_tungstenite::connect_async(format!("ws://{}/audio", g.addr)).await;
    assert_eq!(refused_status(res), 401);
    let ws = connect_sender(g.addr, &format!("/audio?token={SECRET}")).await;
    assert_call_recorded(ws, dir.path(), "cidr-ok").await;
}

#[tokio::test]
async fn at_capacity_runs_after_path_and_auth_and_rejects_with_503_without_leaking_slots() {
    let cap_before = rejected("at_capacity");
    let unauth_before = rejected("unauthorized");
    let failed_before = rejected("handshake_failed");

    let dir = tempfile::tempdir().unwrap();
    let server = format!("max_sessions = 1\nauth_token = {SECRET:?}");
    let g = start_demarc_with_server(&file_adapter(dir.path()), &server).await;

    // Occupy the only slot.
    let mut first = connect_sender(g.addr, &format!("/audio?token={SECRET}")).await;
    send_metadata(&mut first, "cap-1", 8000).await;
    send_frames(&mut first, 0..2).await;

    // Wrong path still gets 404 (handshake_failed), not 503.
    let bad_path =
        tokio_tungstenite::connect_async(format!("ws://{}/nope?token={SECRET}", g.addr)).await;
    assert_eq!(refused_status(bad_path), 404);

    // Wrong/missing token still gets 401 (unauthorized), not 503.
    let bad_tok =
        tokio_tungstenite::connect_async(format!("ws://{}/audio?token=wrong", g.addr)).await;
    assert_eq!(refused_status(bad_tok), 401);

    // Valid path + token at capacity gets 503 (at_capacity), NOT handshake_failed.
    let at_cap =
        tokio_tungstenite::connect_async(format!("ws://{}/audio?token={SECRET}", g.addr)).await;
    assert_eq!(refused_status(at_cap), 503);

    wait_for("at_capacity rejection counted", || {
        rejected("at_capacity") == cap_before + 1
    })
    .await;
    wait_for("unauthorized rejection counted", || {
        rejected("unauthorized") > unauth_before
    })
    .await;
    // Other tests in this file can also trigger 404s, so check as a lower bound that the
    // 404 counted as handshake_failed (`tests/metrics.rs` verifies in isolation that 503
    // does not).
    wait_for("handshake_failed rejection counted", || {
        rejected("handshake_failed") > failed_before
    })
    .await;

    // Finish the first call and confirm capacity recovers with no leaked slot.
    first.close(None).await.ok();
    drop(first);
    wait_for("first call finalized", || {
        std::fs::read_dir(dir.path())
            .map(|d| {
                d.flatten().any(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    name.contains("cap-1") && !name.ends_with(".part")
                })
            })
            .unwrap_or(false)
    })
    .await;

    // Wait briefly for `run_session` to return and drop its SlotGuard after finalize.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    let second = loop {
        match tokio_tungstenite::connect_async(format!("ws://{}/audio?token={SECRET}", g.addr))
            .await
        {
            Ok((ws, _)) => break ws,
            Err(WsError::Http(resp)) if resp.status().as_u16() == 503 => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "slot never freed after first call ended"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Err(e) => panic!("unexpected connect error after capacity freed: {e}"),
        }
    };
    assert_call_recorded(second, dir.path(), "cap-2").await;
}
