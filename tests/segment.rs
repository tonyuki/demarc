//! The segment adapter end to end: a real demarc server, a sender speaking the wire
//! protocol, and a mock upload endpoint standing in for a transcription pipeline.

#[allow(dead_code)] // each test file uses a different slice of the helpers
mod common;

use std::collections::BTreeSet;
use std::io::Cursor;
use std::time::Duration;

use common::*;
use futures_util::SinkExt;
use tokio::sync::mpsc;

/// Requests until one answered 2xx with `X-Demarc-Last: true`, plus any stragglers (a
/// duplicate would show up). Gives up after 10s.
async fn collect_until_last(rx: &mut mpsc::UnboundedReceiver<HttpRequest>) -> Vec<HttpRequest> {
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let Ok(Some(req)) = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        else {
            continue;
        };
        let done = req.status == 200 && req.headers["x-demarc-last"] == "true";
        seen.push(req);
        if done {
            break;
        }
    }
    while let Ok(Some(req)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
        seen.push(req);
    }
    seen
}

fn accepted(requests: &[HttpRequest]) -> Vec<&HttpRequest> {
    requests.iter().filter(|r| r.status == 200).collect()
}

fn header<'a>(req: &'a HttpRequest, name: &str) -> &'a str {
    &req.headers[name]
}

/// The headers that say what the audio is, on every format. Every test sends 8 kHz mono.
fn assert_shape_headers(req: &HttpRequest, encoding: &str) {
    assert_eq!(header(req, "x-demarc-encoding"), encoding);
    assert_eq!(header(req, "x-demarc-sample-rate"), "8000");
    assert_eq!(header(req, "x-demarc-channels"), "1");
}

fn wav_samples(body: &[u8]) -> Vec<i16> {
    let mut reader = hound::WavReader::new(Cursor::new(body)).expect("valid WAV");
    assert_eq!(reader.spec().sample_rate, 8000);
    assert_eq!(reader.spec().channels, 1);
    reader.samples::<i16>().map(Result::unwrap).collect()
}

fn flac_samples(body: &[u8]) -> Vec<i16> {
    let mut reader = claxon::FlacReader::new(Cursor::new(body)).expect("valid FLAC");
    assert_eq!(reader.streaminfo().sample_rate, 8000);
    assert_eq!(reader.streaminfo().channels, 1);
    reader.samples().map(|s| s.unwrap() as i16).collect()
}

/// Signed 16-bit little-endian PCM, as samples.
fn pcm_samples(body: &[u8]) -> Vec<i16> {
    assert_eq!(body.len() % 2, 0, "whole samples only");
    body.chunks_exact(2)
        .map(|b| i16::from_le_bytes([b[0], b[1]]))
        .collect()
}

/// What `send_frames(0..n)` puts on the wire, as samples.
fn sent_samples(frames: usize) -> Vec<i16> {
    (0..frames * 160).map(|n| n as i16).collect()
}

fn config(url: &str, extra: &str) -> String {
    format!(
        r#"
        [buffer]
        overflow = "buffer"
        [[adapter]]
        type = "segment"
        url = "{url}"
        length = "1s"
        {extra}
        [adapter.reconnect]
        initial = "20ms"
        max = "100ms"
        "#
    )
}

#[tokio::test]
async fn cuts_the_call_into_fixed_length_segments_and_marks_the_last() {
    let (http, mut requests) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "wav"
        auth_header = "Authorization: Bearer t0k""#,
    ))
    .await;

    // 125 frames of 20 ms at 8 kHz = 2.5 s: two full 1 s segments and a 0.5 s tail.
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-seg-1", 8000).await;
    send_frames(&mut ws, 0..125).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert_eq!(
        seen.len(),
        3,
        "one request per segment, no duplicates: {seen:?}"
    );
    let shape: Vec<_> = seen
        .iter()
        .map(|r| {
            (
                header(r, "x-demarc-segment"),
                header(r, "x-demarc-start-ms"),
                header(r, "x-demarc-duration-ms"),
                header(r, "x-demarc-last"),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            ("0", "0", "1000", "false"),
            ("1", "1000", "1000", "false"),
            ("2", "2000", "500", "true"),
        ]
    );
    for r in &seen {
        assert_eq!(header(r, "x-demarc-call-id"), "call-seg-1");
        assert_eq!(header(r, "content-type"), "audio/wav");
        assert_eq!(header(r, "authorization"), "Bearer t0k");
        assert_shape_headers(r, "wav");
    }
    let samples: Vec<i16> = seen.iter().flat_map(|r| wav_samples(&r.body)).collect();
    assert_eq!(
        samples,
        sent_samples(125),
        "segments must join back bit-exact"
    );
}

#[tokio::test]
async fn flac_decodes_bit_exact() {
    let (http, mut requests) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "flac""#,
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-flac-1", 8000).await;
    send_frames(&mut ws, 0..75).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert_eq!(seen.len(), 2);
    for r in &seen {
        assert_eq!(header(r, "content-type"), "audio/flac");
        assert_shape_headers(r, "flac");
    }
    let samples: Vec<i16> = seen.iter().flat_map(|r| flac_samples(&r.body)).collect();
    assert_eq!(samples, sent_samples(75));
}

#[tokio::test]
async fn pcm_base64_is_the_default_and_decodes_bit_exact() {
    use base64::Engine as _;

    let (http, mut requests) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&config(&format!("http://{http}/segments"), "")).await;

    // 75 frames of 20 ms at 8 kHz = 1.5 s: one full segment and a 0.5 s tail.
    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-b64-1", 8000).await;
    send_frames(&mut ws, 0..75).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert_eq!(
        seen.len(),
        2,
        "one request per segment, no duplicates: {seen:?}"
    );
    let fields = [
        "call_id",
        "segment",
        "start_ms",
        "duration_ms",
        "last",
        "encoding",
        "sample_rate",
        "channels",
        "audio",
    ];
    let expected = [(0, 0, 1000, false), (1, 1000, 500, true)];
    let mut samples = Vec::new();
    for (r, (segment, start_ms, duration_ms, last)) in seen.iter().zip(expected) {
        assert_eq!(header(r, "content-type"), "application/json");
        assert_eq!(header(r, "x-demarc-call-id"), "call-b64-1");
        assert_eq!(header(r, "x-demarc-segment"), segment.to_string());
        assert_eq!(header(r, "x-demarc-last"), last.to_string());
        assert_shape_headers(r, "pcm_s16le");

        let json: serde_json::Value = serde_json::from_slice(&r.body).expect("valid JSON");
        let object = json.as_object().expect("a JSON object");
        let keys: BTreeSet<_> = object.keys().map(String::as_str).collect();
        assert_eq!(keys, BTreeSet::from(fields), "exactly these fields");
        assert_eq!(json["call_id"], "call-b64-1");
        assert_eq!(json["segment"], segment);
        assert_eq!(json["start_ms"], start_ms);
        assert_eq!(json["duration_ms"], duration_ms);
        assert_eq!(json["last"], last);
        assert_eq!(json["encoding"], "pcm_s16le");
        assert_eq!(json["sample_rate"], 8000);
        assert_eq!(json["channels"], 1);

        let audio = base64::engine::general_purpose::STANDARD
            .decode(json["audio"].as_str().expect("audio is a string"))
            .expect("standard padded base64");
        samples.extend(pcm_samples(&audio));
    }
    assert_eq!(
        samples,
        sent_samples(75),
        "segments must join back bit-exact"
    );
}

#[tokio::test]
async fn raw_pcm_is_sent_as_octet_stream_bit_exact() {
    let (http, mut requests) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "pcm""#,
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-pcm-1", 8000).await;
    send_frames(&mut ws, 0..75).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert_eq!(seen.len(), 2);
    for r in &seen {
        assert_eq!(header(r, "content-type"), "application/octet-stream");
        assert_shape_headers(r, "pcm_s16le");
    }
    let samples: Vec<i16> = seen.iter().flat_map(|r| pcm_samples(&r.body)).collect();
    assert_eq!(samples, sent_samples(75));
}

/// A stereo call: the channel count reaches the headers and the envelope, segments are
/// cut on 4-byte sample-frames (so their durations are those of stereo audio), and the
/// interleaved samples join back bit-exact.
#[tokio::test]
async fn stereo_is_sent_interleaved_with_its_channel_count() {
    use base64::Engine as _;

    for format in ["pcm_base64", "pcm"] {
        let (http, mut requests) = start_mock_http(|_, _| 200).await;
        let g = start_demarc(&config(
            &format!("http://{http}/segments"),
            &format!("format = \"{format}\""),
        ))
        .await;

        // 150 frames of 160 samples, read as stereo, are 12 000 sample-frames: 1.5 s at
        // 8 kHz, so one full 1 s segment and a 0.5 s tail.
        let mut ws = connect_sender(g.addr, "/audio").await;
        send_metadata_shaped(&mut ws, "call-stereo-1", 8000, 2).await;
        send_frames(&mut ws, 0..150).await;
        ws.close(None).await.unwrap();

        let seen = collect_until_last(&mut requests).await;
        assert_eq!(seen.len(), 2, "{format}: {seen:?}");
        let mut samples = Vec::new();
        for (r, (start_ms, duration_ms)) in seen.iter().zip([("0", "1000"), ("1000", "500")]) {
            assert_eq!(header(r, "x-demarc-channels"), "2", "{format}");
            assert_eq!(header(r, "x-demarc-sample-rate"), "8000", "{format}");
            assert_eq!(header(r, "x-demarc-start-ms"), start_ms, "{format}");
            assert_eq!(header(r, "x-demarc-duration-ms"), duration_ms, "{format}");
            let pcm = if format == "pcm" {
                r.body.clone()
            } else {
                let json: serde_json::Value = serde_json::from_slice(&r.body).expect("valid JSON");
                assert_eq!(json["channels"], 2);
                assert_eq!(json["start_ms"].to_string(), start_ms);
                assert_eq!(json["duration_ms"].to_string(), duration_ms);
                base64::engine::general_purpose::STANDARD
                    .decode(json["audio"].as_str().expect("audio is a string"))
                    .expect("standard padded base64")
            };
            assert_eq!(
                pcm.len() % 4,
                0,
                "{format}: whole stereo sample-frames only"
            );
            samples.extend(pcm_samples(&pcm));
        }
        assert_eq!(
            samples,
            sent_samples(150),
            "{format}: interleaved samples must join back bit-exact"
        );
    }
}

/// 5xx is retried with backoff until the endpoint recovers. Nothing is lost and nothing
/// is sent twice: the frame that triggers a failed upload is retried, not re-appended.
#[tokio::test]
async fn a_failing_endpoint_is_retried_without_losing_or_duplicating_audio() {
    let (http, mut requests) = start_mock_http(|_, n| if n < 4 { 503 } else { 200 }).await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "wav""#,
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-retry-1", 8000).await;
    send_frames(&mut ws, 0..125).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert!(seen.iter().filter(|r| r.status == 503).count() == 4);
    let ok = accepted(&seen);
    let indices: Vec<_> = ok.iter().map(|r| header(r, "x-demarc-segment")).collect();
    assert_eq!(
        indices,
        ["0", "1", "2"],
        "each segment accepted exactly once, in order"
    );
    let samples: Vec<i16> = ok.iter().flat_map(|r| wav_samples(&r.body)).collect();
    assert_eq!(samples, sent_samples(125));
}

/// A 4xx (other than 408/429) won't succeed on retry. That segment is dropped and the
/// rest of the call carries on rather than stalling behind it.
#[tokio::test]
async fn a_rejected_segment_is_dropped_and_the_call_carries_on() {
    let (http, mut requests) = start_mock_http(|headers, _| {
        if headers["x-demarc-segment"] == "1" {
            400
        } else {
            200
        }
    })
    .await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "wav""#,
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-reject-1", 8000).await;
    send_frames(&mut ws, 0..125).await;
    ws.close(None).await.unwrap();

    let seen = collect_until_last(&mut requests).await;
    let attempts: Vec<_> = seen
        .iter()
        .map(|r| (header(r, "x-demarc-segment"), r.status))
        .collect();
    assert_eq!(
        attempts,
        [("0", 200), ("1", 400), ("2", 200)],
        "a 4xx is not retried"
    );
}

/// A call that ends before filling one segment still delivers its audio, as a single
/// segment marked last.
#[tokio::test]
async fn a_short_call_is_one_last_segment() {
    let (http, mut requests) = start_mock_http(|_, _| 200).await;
    let g = start_demarc(&config(
        &format!("http://{http}/segments"),
        r#"format = "wav""#,
    ))
    .await;

    let mut ws = connect_sender(g.addr, "/audio").await;
    send_metadata(&mut ws, "call-short-1", 8000).await;
    send_frames(&mut ws, 0..10).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Close(None))
        .await
        .unwrap();

    let seen = collect_until_last(&mut requests).await;
    assert_eq!(seen.len(), 1);
    assert_eq!(header(&seen[0], "x-demarc-segment"), "0");
    assert_eq!(header(&seen[0], "x-demarc-duration-ms"), "200");
    assert_eq!(header(&seen[0], "x-demarc-last"), "true");
    assert_eq!(wav_samples(&seen[0].body), sent_samples(10));
}
