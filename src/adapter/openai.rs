//! OpenAI Realtime adapter, transcription-only. The API doesn't take binary audio
//! frames: audio must be base64-encoded and wrapped in `input_audio_buffer.append`
//! JSON events, and `audio/pcm` input must be 24 kHz mono where FreeSWITCH sends 8/16 kHz,
//! possibly stereo. This adapter exists precisely because that translation has to live
//! somewhere, and the sender can't do it.
//!
//! The connection is opened as a transcription session (`?intent=transcription`, no
//! `model` in the URL) and the first message on every connection, including after a
//! reconnect, is a `session.update` declaring `type: transcription`, the input format
//! and the transcription model. Without it the connection would be a default
//! conversation session that answers the call audio. Verified live against OpenAI's
//! Realtime API in November 2026 (`gpt-transcribe` and `gpt-4o-transcribe` with
//! `server_vad`).

use std::borrow::Cow;
use std::sync::Arc;

use anyhow::{Context, Result};
use base64::Engine;
use bytes::Bytes;
use tokio_tungstenite::tungstenite::Message;

use super::results::ResultsSink;
use super::wsconn::WsConn;
use super::Resume;
use crate::buffer::MemoryBudget;
use crate::config::{ResultsCfg, ResultsDefaultsCfg};
use crate::protocol::SessionMeta;

/// The Realtime API's `audio/pcm` input rate (mono, little-endian); the API reference
/// says only 24 kHz is supported for PCM.
const TARGET_RATE: u32 = 24_000;

/// Used when `transcription_model` is not configured. This adapter relies on `server_vad`
/// to cut turns (it never sends `input_audio_buffer.commit`). Verified live against OpenAI
/// in November 2026: `gpt-transcribe` accepts `turn_detection = server_vad` and returns
/// streamed `.delta` and `.completed` transcripts, whereas `gpt-live-transcribe` rejects
/// `turn_detection` with `invalid_value` (and `gpt-realtime-whisper` per docs). See
/// ARCHITECTURE.md.
pub const DEFAULT_TRANSCRIPTION_MODEL: &str = "gpt-transcribe";

pub struct OpenAiRealtimeAdapter {
    api_key: String,
    base_url: String,
    transcription_model: String,
    conn: Option<WsConn>,
    /// Where the next connection starts in the call; set by the adapter task before `open`.
    resume: Resume,
    results: Option<ResultsSink>,
    /// Replaced on every `open` from the session's metadata; a fresh connection starts
    /// a fresh audio stream, so conversion state must not leak across reconnects.
    pcm: Pcm24kMono,
}

impl OpenAiRealtimeAdapter {
    pub fn new(api_key: String, base_url: String, transcription_model: Option<String>) -> Self {
        Self {
            api_key,
            base_url,
            transcription_model: transcription_model
                .unwrap_or_else(|| DEFAULT_TRANSCRIPTION_MODEL.to_string()),
            conn: None,
            resume: Resume::default(),
            results: None,
            pcm: Pcm24kMono::new(TARGET_RATE, 1),
        }
    }

    /// Route the vendor's text messages to the configured results sink(s), if any.
    pub fn with_results(
        mut self,
        cfgs: &[ResultsCfg],
        defaults: &ResultsDefaultsCfg,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if cfgs.is_empty() {
            self.results = None;
            return Ok(self);
        }
        self.results = Some(ResultsSink::new(
            cfgs,
            defaults,
            "openai-realtime",
            budget.clone(),
        )?);
        Ok(self)
    }

    /// The endpoint for a transcription session: `intent=transcription`, no `model`.
    pub fn url(&self) -> String {
        if self.base_url.contains("intent=") {
            return self.base_url.clone();
        }
        format!(
            "{}{}intent=transcription",
            self.base_url,
            if self.base_url.contains('?') {
                "&"
            } else {
                "?"
            },
        )
    }

    /// The first message on every connection: a transcription-only session with an
    /// explicit input format.
    pub fn session_update_event(&self) -> String {
        serde_json::json!({
            "type": "session.update",
            "session": {
                "type": "transcription",
                "audio": {
                    "input": {
                        "format": { "type": "audio/pcm", "rate": TARGET_RATE },
                        "transcription": { "model": self.transcription_model },
                        "turn_detection": { "type": "server_vad" },
                    }
                }
            }
        })
        .to_string()
    }

    /// One audio frame as the JSON event the Realtime API expects.
    pub fn append_event(frame: &[u8]) -> String {
        serde_json::json!({
            "type": "input_audio_buffer.append",
            "audio": base64::engine::general_purpose::STANDARD.encode(frame),
        })
        .to_string()
    }

    /// The endpoint this adapter dials; keys the circuit breaker so that two vendors of
    /// the same kind do not share one.
    pub fn target(&self) -> &str {
        &self.base_url
    }

    pub fn set_resume(&mut self, resume: Resume) {
        self.resume = resume;
    }

    pub fn resume(&self) -> Resume {
        self.resume
    }

    pub async fn open(&mut self, meta: &SessionMeta) -> Result<()> {
        let url = self.url();
        // No `OpenAI-Beta: realtime=v1`: OpenAI's deprecations page lists that header (the
        // beta API) as shut down on 2026-05-12, and the GA guides' examples don't send it.
        let headers = [("Authorization", format!("Bearer {}", self.api_key))];
        // This connection's results carry the `Resume` the adapter task set before `open`.
        let resume = self.resume;
        let results = self.results.as_mut().map(|r| (r, meta, resume));
        let mut conn = WsConn::connect_with_error_detector(
            &url,
            &headers,
            "openai-realtime",
            meta.call_id.clone(),
            results,
            Some(api_error),
        )
        .await?;
        // Before any audio. If this fails the connection is dropped (not stored) and
        // `open` fails, so the adapter task reconnects and sends it again.
        conn.send(Message::Text(self.session_update_event().into()))
            .await
            .context("sending session.update")?;
        self.pcm = Pcm24kMono::new(meta.sample_rate, meta.channels);
        self.conn = Some(conn);
        Ok(())
    }

    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        let conn = self.conn.as_mut().context("openai adapter not open")?;
        let pcm = self.pcm.convert(frame);
        if pcm.is_empty() {
            // Nothing complete to send yet (e.g. a lone stray byte); an empty append
            // event would be rejected by the API.
            return Ok(());
        }
        conn.send(Message::Text(Self::append_event(&pcm).into()))
            .await
    }

    pub async fn flush(&mut self) -> Result<()> {
        match self.conn.as_mut() {
            Some(conn) => conn.flush().await,
            None => Ok(()),
        }
    }

    pub async fn close(&mut self) -> Result<()> {
        let mut closed = Ok(());
        if let Some(conn) = self.conn.take() {
            closed = conn.close(None).await;
        }
        // After the connection: its last results are still arriving until it closes.
        if let Some(results) = self.results.as_mut() {
            results.finish().await;
        }
        closed
    }

    /// Abandon the connection without a goodbye (it is already dead).
    pub fn discard(&mut self) {
        self.conn = None;
    }
}

/// If `text` is a vendor error event, a one-line description of it. OpenAI sends
/// session/protocol errors as `type = "error"` and per-turn transcription failures (e.g.
/// quota exhaustion, rate limits) as
/// `type = "conversation.item.input_audio_transcription.failed"`; both carry an `error`
/// object with `type`, `code`, `param` and `message`.
fn api_error(text: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    let event_type = v["type"].as_str()?;
    if !matches!(
        event_type,
        "error" | "conversation.item.input_audio_transcription.failed"
    ) {
        return None;
    }
    let e = &v["error"];
    let field = |k: &str| e[k].as_str().unwrap_or("-");
    Some(format!(
        "event={event_type} type={} code={} param={} message={}",
        field("type"),
        field("code"),
        field("param"),
        field("message")
    ))
}

/// Streaming downmix-to-mono plus linear-interpolation resampler to 24 kHz. State is
/// kept across frames (previous sample, fractional position, a partial trailing sample
/// frame) so frame boundaries neither click nor drift. Position arithmetic is integer,
/// so there is no cumulative error however long the call runs. Plain linear
/// interpolation is enough for speech; there is no anti-alias filter when downsampling.
struct Pcm24kMono {
    in_rate: u64,
    channels: usize,
    /// Already 24 kHz mono: frames go through byte-for-byte.
    passthrough: bool,
    /// Bytes of an incomplete sample frame (odd byte / partial channel set) left over
    /// from the previous input frame.
    carry: Vec<u8>,
    /// Last mono input sample consumed, if any.
    last: Option<i32>,
    /// Position of the next output sample, measured forward from `last`, in units of
    /// 1/`TARGET_RATE` of an input sample interval. One output step is `in_rate` units.
    pos: u64,
}

impl Pcm24kMono {
    fn new(in_rate: u32, channels: u16) -> Self {
        let channels = channels.max(1) as usize;
        Self {
            in_rate: in_rate.max(1) as u64,
            channels,
            passthrough: in_rate == TARGET_RATE && channels == 1,
            carry: Vec::new(),
            last: None,
            pos: 0,
        }
    }

    /// Convert one frame of interleaved little-endian i16 to 24 kHz mono. Output is
    /// delayed by one input sample (interpolation needs the next one) and a stray
    /// trailing byte is held until the next frame completes it.
    fn convert<'a>(&mut self, frame: &'a [u8]) -> Cow<'a, [u8]> {
        if self.passthrough {
            return Cow::Borrowed(frame);
        }
        self.carry.extend_from_slice(frame);
        let frame_bytes = 2 * self.channels;
        let usable = self.carry.len() / frame_bytes * frame_bytes;

        let mut out = Vec::new();
        for chunk in self.carry[..usable].chunks_exact(frame_bytes) {
            let sum: i32 = chunk
                .chunks_exact(2)
                .map(|b| i16::from_le_bytes([b[0], b[1]]) as i32)
                .sum();
            let mono = sum / self.channels as i32;
            if let Some(last) = self.last {
                while self.pos < TARGET_RATE as u64 {
                    let step = (mono - last) as i64 * self.pos as i64 / TARGET_RATE as i64;
                    out.extend_from_slice(&((last + step as i32) as i16).to_le_bytes());
                    self.pos += self.in_rate;
                }
                self.pos -= TARGET_RATE as u64;
            }
            self.last = Some(mono);
        }
        self.carry.drain(..usable);
        Cow::Owned(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn le(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn samples(bytes: &[u8]) -> Vec<i16> {
        bytes
            .chunks_exact(2)
            .map(|b| i16::from_le_bytes([b[0], b[1]]))
            .collect()
    }

    #[test]
    fn append_event_round_trips_the_audio() {
        let pcm: Vec<u8> = (0u8..100).collect();
        let event = OpenAiRealtimeAdapter::append_event(&pcm);
        let parsed: serde_json::Value = serde_json::from_str(&event).unwrap();
        assert_eq!(parsed["type"], "input_audio_buffer.append");
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(parsed["audio"].as_str().unwrap())
            .unwrap();
        assert_eq!(decoded, pcm);
    }

    #[test]
    fn url_asks_for_a_transcription_session_without_a_model() {
        let a =
            OpenAiRealtimeAdapter::new("k".into(), "wss://api.openai.com/v1/realtime".into(), None);
        assert_eq!(
            a.url(),
            "wss://api.openai.com/v1/realtime?intent=transcription"
        );
        let b = OpenAiRealtimeAdapter::new("k".into(), "ws://127.0.0.1:9/rt?x=1".into(), None);
        assert_eq!(b.url(), "ws://127.0.0.1:9/rt?x=1&intent=transcription");
    }

    #[test]
    fn session_update_declares_transcription_and_the_input_format() {
        let a = OpenAiRealtimeAdapter::new("k".into(), "ws://x".into(), Some("whisper-1".into()));
        let v: serde_json::Value = serde_json::from_str(&a.session_update_event()).unwrap();
        assert_eq!(v["type"], "session.update");
        assert_eq!(v["session"]["type"], "transcription");
        let input = &v["session"]["audio"]["input"];
        assert_eq!(input["format"]["type"], "audio/pcm");
        assert_eq!(input["format"]["rate"], 24000);
        assert_eq!(input["transcription"]["model"], "whisper-1");

        let default_a = OpenAiRealtimeAdapter::new("k".into(), "ws://x".into(), None);
        let dv: serde_json::Value =
            serde_json::from_str(&default_a.session_update_event()).unwrap();
        assert_eq!(
            dv["session"]["audio"]["input"]["transcription"]["model"],
            "gpt-transcribe"
        );
    }

    #[test]
    fn api_error_events_are_recognised_and_other_messages_are_not() {
        let e = r#"{"type":"error","event_id":"e1","error":{"type":"invalid_request_error","code":"bad","message":"nope","param":null}}"#;
        let d = api_error(e).unwrap();
        assert!(
            d.contains("event=error") && d.contains("invalid_request_error") && d.contains("nope"),
            "{d}"
        );
        let failed = r#"{"type":"conversation.item.input_audio_transcription.failed","event_id":"e2","item_id":"item_1","content_index":0,"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"You have no credits remaining.","param":null}}"#;
        let df = api_error(failed).unwrap();
        assert!(
            df.contains("event=conversation.item.input_audio_transcription.failed")
                && df.contains("insufficient_quota")
                && df.contains("credit_balance_exhausted")
                && df.contains("You have no credits remaining."),
            "{df}"
        );
        assert!(api_error(r#"{"type":"session.updated"}"#).is_none());
        assert!(api_error("not json").is_none());
    }

    #[test]
    fn already_24k_mono_passes_through_byte_identical() {
        let mut c = Pcm24kMono::new(24_000, 1);
        let odd: Vec<u8> = (0u8..101).collect(); // odd length is not touched either
        for frame in [&odd[..], &[][..], &odd[..50]] {
            let out = c.convert(frame);
            assert!(matches!(out, Cow::Borrowed(_)), "passthrough must not copy");
            assert_eq!(&*out, frame);
        }
    }

    #[test]
    fn upsampling_8k_yields_3x_samples_without_cumulative_drift() {
        let mut c = Pcm24kMono::new(8_000, 1);
        let frames = 1_000;
        let mut total = 0usize;
        for k in 0..frames {
            // 20 ms frames of a rising ramp so interpolation is checkable
            let frame: Vec<i16> = (0..160).map(|n| (k * 160 + n) as i16).collect();
            total += c.convert(&le(&frame)).len() / 2;
        }
        // Output lags by one input sample; beyond that it must be exactly 3x.
        assert_eq!(total, 3 * (frames * 160 - 1));
    }

    #[test]
    fn interpolates_linearly_across_frame_boundaries() {
        let mut c = Pcm24kMono::new(8_000, 1);
        let mut out = samples(&c.convert(&le(&[0, 300])));
        out.extend(samples(&c.convert(&le(&[600, 900]))));
        // Outputs sit every 1/3 input sample, including across the frame boundary.
        assert_eq!(out, vec![0, 100, 200, 300, 400, 500, 600, 700, 800]);
    }

    #[test]
    fn downsampling_48k_keeps_every_other_sample() {
        let mut c = Pcm24kMono::new(48_000, 1);
        let input: Vec<i16> = (0..10).map(|n| n * 10).collect();
        let out = samples(&c.convert(&le(&input)));
        assert_eq!(out, vec![0, 20, 40, 60, 80]);
    }

    #[test]
    fn stereo_is_averaged_to_mono() {
        let mut c = Pcm24kMono::new(24_000, 2);
        // L/R pairs: (100, 300) -> 200, (-100, 100) -> 0, (i16::MAX, i16::MAX) stays put
        let input = le(&[100, 300, -100, 100, i16::MAX, i16::MAX, 0, 0]);
        let out = c.convert(&input);
        // Output lags by one sample, so the last mono sample (0) is still pending.
        assert_eq!(samples(&out), vec![200, 0, i16::MAX]);
    }

    #[test]
    fn odd_and_partial_frames_are_carried_not_dropped_or_misaligned() {
        let mut whole = Pcm24kMono::new(8_000, 2);
        let mut split = Pcm24kMono::new(8_000, 2);
        let input = le(&[10, 30, 20, 40, 30, 50, 40, 60, 50, 70]);

        let expected = whole.convert(&input).into_owned();

        // Same bytes, delivered in awkward pieces (odd lengths, mid-sample-frame).
        let mut got = Vec::new();
        for piece in [&input[..3], &input[3..4], &input[4..11], &input[11..]] {
            got.extend_from_slice(&split.convert(piece));
        }
        assert_eq!(got, expected);
        assert!(!got.is_empty());
    }

    #[test]
    fn degenerate_metadata_does_not_hang_or_panic() {
        // sample_rate 0 would otherwise never advance the output position
        let mut c = Pcm24kMono::new(0, 0);
        let _ = c.convert(&le(&[1, 2, 3, 4]));
    }
}
