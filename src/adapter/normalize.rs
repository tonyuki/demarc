//! Vendor response normalizer: turns raw text messages from streaming transcription
//! vendors (`deepgram`, `openai-realtime`) into a uniform `NormalizedEvent` schema on
//! the call's timeline.
//!
//! One `Normalizer` lives for the duration of one vendor WebSocket connection. Reconnects
//! start a fresh vendor stream whose timestamps reset to zero, so each `Normalizer` is
//! created with that connection's [`Resume`] and adds `resume.offset_ms` to every vendor
//! audio timestamp before emitting an event.
//!
//! Memory is bounded per connection: OpenAI Realtime reports turn boundaries
//! (`audio_start_ms` / `audio_end_ms`) on separate VAD events from the transcription
//! events, so we retain at most [`MAX_TRACKED_TURNS`] in-flight turn spans (~4 KiB) in a
//! `VecDeque`, evicting the oldest entry if a connection ever falls behind.

use std::collections::VecDeque;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use super::Resume;
use crate::protocol::SessionMeta;

/// Maximum number of OpenAI Realtime in-flight turns whose VAD timestamps are retained
/// per vendor connection (~4 KiB). Oldest turns are evicted when the cap is reached.
pub const MAX_TRACKED_TURNS: usize = 64;

/// Uniform event emitted by the normalizer and session lifecycle hooks.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "event")]
pub enum NormalizedEvent {
    #[serde(rename = "session.start")]
    SessionStart {
        call_id: String,
        adapter: &'static str,
        received_at_ms: u64,
        sample_rate: u32,
        channels: u16,
        metadata: Value,
    },
    #[serde(rename = "transcript.delta")]
    TranscriptDelta {
        call_id: String,
        adapter: &'static str,
        received_at_ms: u64,
        seq: u64,
        offset_ms: u64,
        resumed: bool,
        text: String,
        channel: u16,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        start_ms: Option<u64>,
    },
    #[serde(rename = "transcript.final")]
    TranscriptFinal {
        call_id: String,
        adapter: &'static str,
        received_at_ms: u64,
        seq: u64,
        offset_ms: u64,
        resumed: bool,
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        start_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        end_ms: Option<u64>,
        channel: u16,
        #[serde(skip_serializing_if = "Option::is_none")]
        speech_final: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        confidence: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        language: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    #[serde(rename = "vendor.error")]
    VendorError {
        call_id: String,
        adapter: &'static str,
        received_at_ms: u64,
        seq: u64,
        offset_ms: u64,
        resumed: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        error_type: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        message: String,
    },
    #[serde(rename = "session.end")]
    SessionEnd {
        call_id: String,
        adapter: &'static str,
        received_at_ms: u64,
        duration_ms: u64,
        dropped_results: u64,
    },
}

impl NormalizedEvent {
    /// Wire tag of this event (`"session.start"`, `"transcript.delta"`,
    /// `"transcript.final"`, `"vendor.error"`, or `"session.end"`).
    pub fn event_name(&self) -> &'static str {
        match self {
            Self::SessionStart { .. } => "session.start",
            Self::TranscriptDelta { .. } => "transcript.delta",
            Self::TranscriptFinal { .. } => "transcript.final",
            Self::VendorError { .. } => "vendor.error",
            Self::SessionEnd { .. } => "session.end",
        }
    }

    /// True only for incremental (`transcript.delta`) events.
    pub fn is_partial(&self) -> bool {
        matches!(self, Self::TranscriptDelta { .. })
    }

    /// Build the `session.start` lifecycle event from the sender's metadata.
    pub fn session_start(meta: &SessionMeta, adapter: &'static str, received_at_ms: u64) -> Self {
        Self::SessionStart {
            call_id: meta.call_id.clone(),
            adapter,
            received_at_ms,
            sample_rate: meta.sample_rate,
            channels: meta.channels,
            metadata: meta.raw.clone(),
        }
    }

    /// Build the `session.end` lifecycle event.
    pub fn session_end(
        call_id: &str,
        adapter: &'static str,
        received_at_ms: u64,
        duration_ms: u64,
        dropped_results: u64,
    ) -> Self {
        Self::SessionEnd {
            call_id: call_id.to_owned(),
            adapter,
            received_at_ms,
            duration_ms,
            dropped_results,
        }
    }
}

/// VAD audio timestamps recorded for one OpenAI Realtime turn (`item_id`), before
/// `resume.offset_ms` shifting.
struct TurnSpan {
    item_id: String,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
}

/// Per-connection normalizer for vendor WebSocket text messages. Create a fresh one on
/// every open or reconnect so vendor-relative timestamps and turn tracking never leak
/// across connections.
pub struct Normalizer {
    adapter: &'static str,
    call_id: Arc<str>,
    resume: Resume,
    /// OpenAI Realtime in-flight turns, bounded by [`MAX_TRACKED_TURNS`].
    turns: VecDeque<TurnSpan>,
}

impl Normalizer {
    pub fn new(adapter: &'static str, call_id: impl Into<Arc<str>>, resume: Resume) -> Self {
        Self {
            adapter,
            call_id: call_id.into(),
            resume,
            turns: VecDeque::new(),
        }
    }

    /// Parse one raw vendor text message and emit a [`NormalizedEvent`] when it carries a
    /// transcript delta, final transcript, or vendor error. Lifecycle chatter, VAD markers
    /// (after updating internal turn tracking), empty transcripts, and non-JSON frames
    /// return `None`.
    pub fn normalize(&mut self, text: &str, received_at_ms: u64) -> Option<NormalizedEvent> {
        let v: Value = serde_json::from_str(text).ok()?;
        match self.adapter {
            "deepgram" => self.normalize_deepgram(&v, received_at_ms),
            "openai-realtime" => self.normalize_openai(&v, received_at_ms),
            _ => None,
        }
    }

    fn normalize_deepgram(&self, v: &Value, received_at_ms: u64) -> Option<NormalizedEvent> {
        let msg_type = v.get("type").and_then(Value::as_str);

        if msg_type == Some("Error")
            || v.get("err_msg").is_some_and(|x| !x.is_null())
            || v.get("err_code").is_some_and(|x| !x.is_null())
        {
            let error_type = v
                .get("variant")
                .or_else(|| v.get("category"))
                .or_else(|| v.get("type"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let code = v
                .get("err_code")
                .or_else(|| v.get("code"))
                .and_then(json_scalar_to_string);
            let message = v
                .get("err_msg")
                .or_else(|| v.get("message"))
                .or_else(|| v.get("description"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| code.clone())
                .unwrap_or_else(|| "deepgram error".to_owned());

            return Some(NormalizedEvent::VendorError {
                call_id: self.call_id.to_string(),
                adapter: self.adapter,
                received_at_ms,
                seq: self.resume.seq,
                offset_ms: self.resume.offset_ms,
                resumed: self.resume.resumed(),
                error_type,
                code,
                message,
            });
        }

        if msg_type != Some("Results") {
            return None;
        }

        let alt = v.get("channel")?.get("alternatives")?.as_array()?.first()?;
        let transcript = alt.get("transcript").and_then(Value::as_str)?;
        if transcript.trim().is_empty() {
            return None;
        }

        let channel = v
            .get("channel_index")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(Value::as_u64)
            .and_then(|c| u16::try_from(c).ok())
            .unwrap_or(0);

        let start_secs = v
            .get("start")
            .and_then(Value::as_f64)
            .filter(|s| s.is_finite() && *s >= 0.0);
        let duration_secs = v
            .get("duration")
            .and_then(Value::as_f64)
            .filter(|d| d.is_finite() && *d >= 0.0);

        let start_ms = start_secs.map(|s| {
            self.resume
                .offset_ms
                .saturating_add((s * 1000.0).round() as u64)
        });
        let end_ms = match (start_secs, duration_secs) {
            (Some(s), Some(d)) if (s + d).is_finite() => Some(
                self.resume
                    .offset_ms
                    .saturating_add(((s + d) * 1000.0).round() as u64),
            ),
            _ => None,
        };

        let is_final = v.get("is_final").and_then(Value::as_bool).unwrap_or(false);
        if !is_final {
            return Some(NormalizedEvent::TranscriptDelta {
                call_id: self.call_id.to_string(),
                adapter: self.adapter,
                received_at_ms,
                seq: self.resume.seq,
                offset_ms: self.resume.offset_ms,
                resumed: self.resume.resumed(),
                text: transcript.to_owned(),
                channel,
                turn_id: None,
                start_ms,
            });
        }

        let speech_final = v.get("speech_final").and_then(Value::as_bool);
        let confidence = alt
            .get("confidence")
            .and_then(Value::as_f64)
            .filter(|c| c.is_finite());

        Some(NormalizedEvent::TranscriptFinal {
            call_id: self.call_id.to_string(),
            adapter: self.adapter,
            received_at_ms,
            seq: self.resume.seq,
            offset_ms: self.resume.offset_ms,
            resumed: self.resume.resumed(),
            text: transcript.to_owned(),
            start_ms,
            end_ms,
            channel,
            speech_final,
            confidence,
            language: None,
            turn_id: None,
        })
    }

    fn normalize_openai(&mut self, v: &Value, received_at_ms: u64) -> Option<NormalizedEvent> {
        let event_type = v.get("type").and_then(Value::as_str)?;
        match event_type {
            "input_audio_buffer.speech_started" => {
                if let Some(item_id) = v.get("item_id").and_then(Value::as_str) {
                    let start_ms = v.get("audio_start_ms").and_then(Value::as_u64);
                    self.record_speech_started(item_id, start_ms);
                }
                None
            }
            "input_audio_buffer.speech_stopped" => {
                if let Some(item_id) = v.get("item_id").and_then(Value::as_str) {
                    let end_ms = v.get("audio_end_ms").and_then(Value::as_u64);
                    self.record_speech_stopped(item_id, end_ms);
                }
                None
            }
            "conversation.item.input_audio_transcription.delta" => {
                let delta = v.get("delta").and_then(Value::as_str)?;
                // Preserve leading/trailing whitespace: OpenAI streams token pieces such
                // as `" fellow"` whose leading space separates words.
                if delta.is_empty() {
                    return None;
                }
                let turn_id = v.get("item_id").and_then(Value::as_str).map(str::to_owned);
                let start_ms = turn_id
                    .as_deref()
                    .and_then(|id| self.lookup_start_ms(id))
                    .map(|ms| self.resume.offset_ms.saturating_add(ms));

                Some(NormalizedEvent::TranscriptDelta {
                    call_id: self.call_id.to_string(),
                    adapter: self.adapter,
                    received_at_ms,
                    seq: self.resume.seq,
                    offset_ms: self.resume.offset_ms,
                    resumed: self.resume.resumed(),
                    text: delta.to_owned(),
                    channel: 0,
                    turn_id,
                    start_ms,
                })
            }
            "conversation.item.input_audio_transcription.completed" => {
                let turn_id = v.get("item_id").and_then(Value::as_str).map(str::to_owned);
                // Always remove the completed turn from the tracker, even if its
                // transcript turns out to be empty.
                let (raw_start, raw_end) = turn_id
                    .as_deref()
                    .and_then(|id| self.take_turn_span(id))
                    .unwrap_or((None, None));

                let transcript = v.get("transcript").and_then(Value::as_str)?;
                if transcript.trim().is_empty() {
                    return None;
                }

                let start_ms = raw_start.map(|ms| self.resume.offset_ms.saturating_add(ms));
                let end_ms = raw_end.map(|ms| self.resume.offset_ms.saturating_add(ms));
                let language = v
                    .get("languages")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|lang| lang.get("code"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);

                Some(NormalizedEvent::TranscriptFinal {
                    call_id: self.call_id.to_string(),
                    adapter: self.adapter,
                    received_at_ms,
                    seq: self.resume.seq,
                    offset_ms: self.resume.offset_ms,
                    resumed: self.resume.resumed(),
                    text: transcript.to_owned(),
                    start_ms,
                    end_ms,
                    channel: 0,
                    speech_final: Some(true),
                    confidence: None,
                    language,
                    turn_id,
                })
            }
            "error" | "conversation.item.input_audio_transcription.failed" => {
                if let Some(item_id) = v.get("item_id").and_then(Value::as_str) {
                    self.take_turn_span(item_id);
                }
                let err = v.get("error");
                let error_type = err
                    .and_then(|e| e.get("type"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let code = err
                    .and_then(|e| e.get("code"))
                    .and_then(json_scalar_to_string);
                let message = err
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| code.clone())
                    .unwrap_or_else(|| "openai realtime error".to_owned());

                Some(NormalizedEvent::VendorError {
                    call_id: self.call_id.to_string(),
                    adapter: self.adapter,
                    received_at_ms,
                    seq: self.resume.seq,
                    offset_ms: self.resume.offset_ms,
                    resumed: self.resume.resumed(),
                    error_type,
                    code,
                    message,
                })
            }
            _ => None,
        }
    }

    fn record_speech_started(&mut self, item_id: &str, start_ms: Option<u64>) {
        if let Some(span) = self.turns.iter_mut().find(|t| t.item_id == item_id) {
            span.start_ms = start_ms.or(span.start_ms);
            return;
        }
        if self.turns.len() >= MAX_TRACKED_TURNS {
            self.turns.pop_front();
        }
        self.turns.push_back(TurnSpan {
            item_id: item_id.to_owned(),
            start_ms,
            end_ms: None,
        });
    }

    fn record_speech_stopped(&mut self, item_id: &str, end_ms: Option<u64>) {
        if let Some(span) = self.turns.iter_mut().find(|t| t.item_id == item_id) {
            span.end_ms = end_ms.or(span.end_ms);
            return;
        }
        if self.turns.len() >= MAX_TRACKED_TURNS {
            self.turns.pop_front();
        }
        self.turns.push_back(TurnSpan {
            item_id: item_id.to_owned(),
            start_ms: None,
            end_ms,
        });
    }

    fn lookup_start_ms(&self, item_id: &str) -> Option<u64> {
        self.turns
            .iter()
            .find(|t| t.item_id == item_id)
            .and_then(|t| t.start_ms)
    }

    fn take_turn_span(&mut self, item_id: &str) -> Option<(Option<u64>, Option<u64>)> {
        let pos = self.turns.iter().position(|t| t.item_id == item_id)?;
        let span = self.turns.remove(pos)?;
        Some((span.start_ms, span.end_ms))
    }
}

fn json_scalar_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // -------------------------------------------------------------------------
    // Deepgram fixtures & tests (captured live in Layer 3)
    // -------------------------------------------------------------------------

    #[test]
    fn deepgram_live_capture_emits_finals_and_skips_empty_results_and_metadata() {
        // Real messages captured from Deepgram Nova-2 (l3-dg-basic-16k).
        let messages: &[(u64, &str)] = &[
            (
                1795765523416,
                r#"{"type":"Results","channel_index":[0,1],"duration":3.83,"start":0.0,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"and so my fellow america","confidence":0.8027344,"words":[{"word":"and","start":0.79999995,"end":1.12,"confidence":0.5800781},{"word":"so","start":1.12,"end":1.5999999,"confidence":0.9951172},{"word":"my","start":1.5999999,"end":1.8399999,"confidence":0.8027344},{"word":"fellow","start":1.8399999,"end":2.24,"confidence":0.99902344},{"word":"america","start":2.24,"end":2.74,"confidence":0.4255371}]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c","model_info":{"name":"2-phonecall-nova","version":"2024-02-07.20824","arch":"nova-2"},"model_uuid":"7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b"},"from_finalize":false}"#,
            ),
            (
                1795765524804,
                r#"{"type":"Results","channel_index":[0,1],"duration":1.3699999,"start":3.83,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"ask not","confidence":0.99902344,"words":[{"word":"ask","start":4.87,"end":5.19,"confidence":0.98828125},{"word":"not","start":5.19,"end":5.2,"confidence":0.99902344}]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c","model_info":{"name":"2-phonecall-nova","version":"2024-02-07.20824","arch":"nova-2"},"model_uuid":"7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b"},"from_finalize":false}"#,
            ),
            (
                1795765527902,
                r#"{"type":"Results","channel_index":[0,1],"duration":3.08,"start":5.2,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"what your country can do for you","confidence":1.0,"words":[{"word":"what","start":6.08,"end":6.24,"confidence":1.0}]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c","model_info":{"name":"2-phonecall-nova","version":"2024-02-07.20824","arch":"nova-2"},"model_uuid":"7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b"},"from_finalize":false}"#,
            ),
            (
                1795765530870,
                r#"{"type":"Results","channel_index":[0,1],"duration":3.0100002,"start":8.28,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"ask what you can do for your country","confidence":0.99902344,"words":[{"word":"ask","start":8.92,"end":9.24,"confidence":0.99902344}]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c","model_info":{"name":"2-phonecall-nova","version":"2024-02-07.20824","arch":"nova-2"},"model_uuid":"7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b"},"from_finalize":false}"#,
            ),
            // Empty transcript Results (filtered out)
            (
                1795765531344,
                r#"{"type":"Results","channel_index":[0,1],"duration":0.46000004,"start":11.29,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"","confidence":0.0,"words":[]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c"},"from_finalize":false}"#,
            ),
            (
                1795765531819,
                r#"{"type":"Results","channel_index":[0,1],"duration":0.40999985,"start":11.75,"is_final":true,"speech_final":false,"channel":{"alternatives":[{"transcript":"","confidence":0.0,"words":[]}]},"metadata":{"request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c"},"from_finalize":false}"#,
            ),
            // Metadata (ignored)
            (
                1795765531861,
                r#"{"type":"Metadata","transaction_key":"deprecated","request_id":"01a21bf7-44f5-73b4-beb3-709e21d0c43c","sha256":"5bc09828793503ebf89ac6aeb8f9bde156a56f5eb31a4d7cdd12b961e7006e91","created":"2026-11-27T07:45:19.620Z","duration":12.16,"channels":1,"models":["7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b"],"model_info":{"7e3b5bdf-85ed-4fd2-9f7a-7721bbcad97b":{"name":"2-phonecall-nova","version":"2024-02-07.20824","arch":"nova-2"}}}"#,
            ),
        ];

        let mut norm = Normalizer::new("deepgram", "l3-dg-basic-16k", Resume::default());
        let events: Vec<NormalizedEvent> = messages
            .iter()
            .filter_map(|(ts, raw)| norm.normalize(raw, *ts))
            .collect();

        assert_eq!(events.len(), 4);
        assert_eq!(
            events[0],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-dg-basic-16k".into(),
                adapter: "deepgram",
                received_at_ms: 1795765523416,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "and so my fellow america".into(),
                start_ms: Some(0),
                end_ms: Some(3830),
                channel: 0,
                speech_final: Some(true),
                confidence: Some(0.8027344),
                language: None,
                turn_id: None,
            }
        );
        assert_eq!(
            events[1],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-dg-basic-16k".into(),
                adapter: "deepgram",
                received_at_ms: 1795765524804,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "ask not".into(),
                start_ms: Some(3830),
                end_ms: Some(5200),
                channel: 0,
                speech_final: Some(true),
                confidence: Some(0.99902344),
                language: None,
                turn_id: None,
            }
        );
        assert_eq!(
            events[2],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-dg-basic-16k".into(),
                adapter: "deepgram",
                received_at_ms: 1795765527902,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "what your country can do for you".into(),
                start_ms: Some(5200),
                end_ms: Some(8280),
                channel: 0,
                speech_final: Some(true),
                confidence: Some(1.0),
                language: None,
                turn_id: None,
            }
        );
        assert_eq!(
            events[3],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-dg-basic-16k".into(),
                adapter: "deepgram",
                received_at_ms: 1795765530870,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "ask what you can do for your country".into(),
                start_ms: Some(8280),
                end_ms: Some(11290),
                channel: 0,
                speech_final: Some(true),
                confidence: Some(0.99902344),
                language: None,
                turn_id: None,
            }
        );
    }

    #[test]
    fn deepgram_interim_and_multichannel_results_normalize_properly() {
        let mut norm = Normalizer::new("deepgram", "call-stereo", Resume::default());

        let interim = r#"{"type":"Results","channel_index":[1,2],"duration":1.25,"start":2.5,"is_final":false,"speech_final":false,"channel":{"alternatives":[{"transcript":"hello there","confidence":0.72}]}}"#;
        let ev = norm.normalize(interim, 1_000).unwrap();
        assert!(ev.is_partial());
        assert_eq!(ev.event_name(), "transcript.delta");
        assert_eq!(
            ev,
            NormalizedEvent::TranscriptDelta {
                call_id: "call-stereo".into(),
                adapter: "deepgram",
                received_at_ms: 1_000,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "hello there".into(),
                channel: 1,
                turn_id: None,
                start_ms: Some(2_500),
            }
        );

        let final_ch1 = r#"{"type":"Results","channel_index":[1,2],"duration":1.25,"start":2.5,"is_final":true,"speech_final":false,"channel":{"alternatives":[{"transcript":"hello there","confidence":0.95}]}}"#;
        let ev = norm.normalize(final_ch1, 1_500).unwrap();
        assert!(!ev.is_partial());
        assert_eq!(
            ev,
            NormalizedEvent::TranscriptFinal {
                call_id: "call-stereo".into(),
                adapter: "deepgram",
                received_at_ms: 1_500,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "hello there".into(),
                start_ms: Some(2_500),
                end_ms: Some(3_750),
                channel: 1,
                speech_final: Some(false),
                confidence: Some(0.95),
                language: None,
                turn_id: None,
            }
        );
    }

    #[test]
    fn deepgram_errors_and_non_transcript_events_are_handled() {
        let mut norm = Normalizer::new("deepgram", "call-err", Resume::default());

        // type == "Error" shape
        let err_typed = r#"{"type":"Error","description":"Something broke","message":"Internal error","variant":"server_error"}"#;
        assert_eq!(
            norm.normalize(err_typed, 2_000),
            Some(NormalizedEvent::VendorError {
                call_id: "call-err".into(),
                adapter: "deepgram",
                received_at_ms: 2_000,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                error_type: Some("server_error".into()),
                code: None,
                message: "Internal error".into(),
            })
        );

        // err_code / err_msg shape (without type == "Error")
        let err_legacy =
            r#"{"err_code":"INVALID_AUTH","err_msg":"Invalid credentials.","request_id":"req-1"}"#;
        assert_eq!(
            norm.normalize(err_legacy, 2_100),
            Some(NormalizedEvent::VendorError {
                call_id: "call-err".into(),
                adapter: "deepgram",
                received_at_ms: 2_100,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                error_type: None,
                code: Some("INVALID_AUTH".into()),
                message: "Invalid credentials.".into(),
            })
        );

        // Non-transcript events and invalid payloads return None
        assert_eq!(
            norm.normalize(
                r#"{"type":"UtteranceEnd","channel":[0,1],"last_word_end":3.2}"#,
                2_200
            ),
            None
        );
        assert_eq!(
            norm.normalize(
                r#"{"type":"SpeechStarted","channel":[0,1],"timestamp":0.5}"#,
                2_300
            ),
            None
        );
        assert_eq!(norm.normalize("not json at all", 2_400), None);
        assert_eq!(
            norm.normalize(
                r#"{"type":"Results","is_final":true,"channel":{"alternatives":[{"transcript":"   "}]}}"#,
                2_500,
            ),
            None
        );
    }

    // -------------------------------------------------------------------------
    // OpenAI Realtime fixtures & tests (captured live in Layer 3)
    // -------------------------------------------------------------------------

    #[test]
    fn openai_gpt_transcribe_live_capture_correlates_timestamps_deltas_and_language() {
        // Real messages captured from OpenAI Realtime with `gpt-transcribe`.
        let messages: &[(u64, &str)] = &[
            (
                1795768261588,
                r#"{"type":"session.created","event_id":"event_Eole9AfNvvcyGvfSOu4WI","session":{"type":"transcription","object":"realtime.transcription_session","id":"sess_Eole9rNtLXlxq2eTw5hsH","expires_at":1795771861,"audio":{"input":{"format":{"type":"audio/pcm","rate":24000},"transcription":null,"noise_reduction":null,"turn_detection":{"type":"server_vad","threshold":0.5,"prefix_padding_ms":300,"silence_duration_ms":200}}},"include":null}}"#,
            ),
            (
                1795768261718,
                r#"{"type":"session.updated","event_id":"event_Eole9hiYmHa2KpDU7PiPM","session":{"type":"transcription","object":"realtime.transcription_session","id":"sess_Eole9rNtLXlxq2eTw5hsH","expires_at":1795771861,"audio":{"input":{"format":{"type":"audio/pcm","rate":24000},"transcription":{"model":"gpt-transcribe","language":null,"languages":null,"prompt":null},"noise_reduction":null,"turn_detection":{"type":"server_vad","threshold":0.5,"prefix_padding_ms":300,"silence_duration_ms":200}}},"include":null}}"#,
            ),
            (
                1795768262199,
                r#"{"type":"input_audio_buffer.speech_started","event_id":"event_Eole9yMothcmrzb9XyIHp","audio_start_ms":724,"item_id":"item_Eole9KyTmgHmjeyarffrF"}"#,
            ),
            (
                1795768264328,
                r#"{"type":"input_audio_buffer.speech_stopped","event_id":"event_EoleBWhG2rmit1hUMRQq4","audio_end_ms":3168,"item_id":"item_Eole9KyTmgHmjeyarffrF"}"#,
            ),
            (
                1795768264329,
                r#"{"type":"input_audio_buffer.committed","event_id":"event_EoleBkiw6PUgsuyg4jDFt","previous_item_id":null,"item_id":"item_Eole9KyTmgHmjeyarffrF"}"#,
            ),
            (
                1795768264329,
                r#"{"type":"conversation.item.added","event_id":"event_EoleBM9kLzbJkssHfHe8E","previous_item_id":null,"item":{"id":"item_Eole9KyTmgHmjeyarffrF","type":"message","status":"completed","role":"user","content":[{"type":"input_audio","transcript":null}]}}"#,
            ),
            (
                1795768264329,
                r#"{"type":"conversation.item.done","event_id":"event_EoleBuHkXOxa8h5fSdX5h","previous_item_id":null,"item":{"id":"item_Eole9KyTmgHmjeyarffrF","type":"message","status":"completed","role":"user","content":[{"type":"input_audio","transcript":null}]}}"#,
            ),
            (
                1795768264587,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleC0wYIqSSNAlCZNorJ","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":"And","obfuscation":"neLiy9VrVvvkg"}"#,
            ),
            (
                1795768264595,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleChJEqyjD8YuaV5bUl","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":" so","obfuscation":"snxhb6qo1fJSh"}"#,
            ),
            (
                1795768264599,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleCl8SzVKwVC2A8zhRy","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":",","obfuscation":"wUUjEAt38Gto6wt"}"#,
            ),
            (
                1795768264602,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleCrOHYdY2AmQoCBVp1","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":" my","obfuscation":"TNNv89YFNWvsY"}"#,
            ),
            (
                1795768264606,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleCoUfnPZNsyQeALsbU","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":" fellow","obfuscation":"sXg3ULXg6"}"#,
            ),
            (
                1795768264611,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleCm68tGdlj08f0alD2","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":" Americans","obfuscation":"EwCBPI"}"#,
            ),
            (
                1795768264618,
                r#"{"type":"conversation.item.input_audio_transcription.delta","event_id":"event_EoleChreOAEnNgOZ9AUHy","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"delta":".","obfuscation":"Gxp2sBj07sXm86s"}"#,
            ),
            (
                1795768264849,
                r#"{"type":"conversation.item.input_audio_transcription.completed","event_id":"event_EoleCw0kOOtgA58X6CnvR","item_id":"item_Eole9KyTmgHmjeyarffrF","content_index":0,"transcript":"And so, my fellow Americans.","languages":[{"code":"en"}],"usage":{"type":"duration","seconds":3}}"#,
            ),
            // Second turn completes with an empty transcript and must be filtered out + evicted.
            (
                1795768265163,
                r#"{"type":"input_audio_buffer.speech_started","event_id":"event_EoleCBEADCSLIQJ6cllCI","audio_start_ms":3668,"item_id":"item_EoleCnPiBjK0avykbVG2o"}"#,
            ),
            (
                1795768266501,
                r#"{"type":"input_audio_buffer.speech_stopped","event_id":"event_EoleERUrkepfFohDfGr2t","audio_end_ms":5344,"item_id":"item_EoleCnPiBjK0avykbVG2o"}"#,
            ),
            (
                1795768266501,
                r#"{"type":"input_audio_buffer.committed","event_id":"event_EoleEcTy6vGoecUovvUUp","previous_item_id":"item_Eole9KyTmgHmjeyarffrF","item_id":"item_EoleCnPiBjK0avykbVG2o"}"#,
            ),
            (
                1795768266502,
                r#"{"type":"conversation.item.added","event_id":"event_EoleETRPJ2xqP5SpRsSlw","previous_item_id":"item_Eole9KyTmgHmjeyarffrF","item":{"id":"item_EoleCnPiBjK0avykbVG2o","type":"message","status":"completed","role":"user","content":[{"type":"input_audio","transcript":null}]}}"#,
            ),
            (
                1795768266504,
                r#"{"type":"conversation.item.done","event_id":"event_EoleE27oSL3nNbYbWQdue","previous_item_id":"item_Eole9KyTmgHmjeyarffrF","item":{"id":"item_EoleCnPiBjK0avykbVG2o","type":"message","status":"completed","role":"user","content":[{"type":"input_audio","transcript":null}]}}"#,
            ),
            (
                1795768266867,
                r#"{"type":"conversation.item.input_audio_transcription.completed","event_id":"event_EoleEe3zrbymLD2MAua0m","item_id":"item_EoleCnPiBjK0avykbVG2o","content_index":0,"transcript":"","languages":[],"usage":{"type":"duration","seconds":2}}"#,
            ),
        ];

        let mut norm = Normalizer::new(
            "openai-realtime",
            "l3-oai-probe-gpt-transcribe",
            Resume::default(),
        );
        let events: Vec<NormalizedEvent> = messages
            .iter()
            .filter_map(|(ts, raw)| norm.normalize(raw, *ts))
            .collect();

        // 7 deltas + 1 final (second empty final suppressed)
        assert_eq!(events.len(), 8);

        // Leading spaces in token deltas must be preserved byte-for-byte.
        let concatenated: String = events[..7]
            .iter()
            .map(|e| match e {
                NormalizedEvent::TranscriptDelta { text, .. } => text.as_str(),
                other => panic!("expected delta, got {other:?}"),
            })
            .collect();
        assert_eq!(concatenated, "And so, my fellow Americans.");

        assert_eq!(
            events[4],
            NormalizedEvent::TranscriptDelta {
                call_id: "l3-oai-probe-gpt-transcribe".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768264606,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: " fellow".into(),
                channel: 0,
                turn_id: Some("item_Eole9KyTmgHmjeyarffrF".into()),
                start_ms: Some(724),
            }
        );

        assert_eq!(
            events[7],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-oai-probe-gpt-transcribe".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768264849,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "And so, my fellow Americans.".into(),
                start_ms: Some(724),
                end_ms: Some(3168),
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: Some("en".into()),
                turn_id: Some("item_Eole9KyTmgHmjeyarffrF".into()),
            }
        );

        assert_eq!(
            norm.turns.len(),
            0,
            "completed turns (including empty ones) must be removed from the tracker"
        );
    }

    #[test]
    fn openai_gpt_4o_transcribe_overlapping_turns_correlate_independently() {
        // Real overlapping sequence from l3-oai-8k-default (`gpt-4o-transcribe`):
        // turn B starts speaking before turn A's transcription completes, and turn C
        // starts and stops before turn B completes.
        let messages: &[(u64, &str)] = &[
            (
                1795768234748,
                r#"{"type":"input_audio_buffer.speech_started","event_id":"event_EoldimCRn5GBQ0oI45XRf","audio_start_ms":5780,"item_id":"item_EoldiFw7Qn1rUfLPlagyR"}"#,
            ),
            (
                1795768237185,
                r#"{"type":"input_audio_buffer.speech_stopped","event_id":"event_EoldkYMs2DQ5DlPb2d7XX","audio_end_ms":8544,"item_id":"item_EoldiFw7Qn1rUfLPlagyR"}"#,
            ),
            (
                1795768237510,
                r#"{"type":"input_audio_buffer.speech_started","event_id":"event_EoldlCND7gqrVhGRL7Jil","audio_start_ms":8564,"item_id":"item_Eoldlf4e1MoJBg4FMRKru"}"#,
            ),
            (
                1795768237704,
                r#"{"type":"conversation.item.input_audio_transcription.completed","event_id":"event_EoldlHLsB6HHRphnBd9G5","item_id":"item_EoldiFw7Qn1rUfLPlagyR","content_index":0,"transcript":"what your country can do for you","usage":{"type":"tokens","total_tokens":36,"input_tokens":27,"input_token_details":{"text_tokens":0,"audio_tokens":27},"output_tokens":9}}"#,
            ),
            (
                1795768240201,
                r#"{"type":"input_audio_buffer.speech_stopped","event_id":"event_EoldnHqk85ZV5yQGPUy9Y","audio_end_ms":11488,"item_id":"item_Eoldlf4e1MoJBg4FMRKru"}"#,
            ),
            (
                1795768240249,
                r#"{"type":"input_audio_buffer.speech_started","event_id":"event_EoldnW2pggudk68OG0OeB","audio_start_ms":11284,"item_id":"item_EoldnJcLxjKbLY4iey2s1"}"#,
            ),
            (
                1795768240553,
                r#"{"type":"input_audio_buffer.speech_stopped","event_id":"event_EoldoFGpu9LpPS46jdi2A","audio_end_ms":11936,"item_id":"item_EoldnJcLxjKbLY4iey2s1"}"#,
            ),
            (
                1795768240666,
                r#"{"type":"conversation.item.input_audio_transcription.completed","event_id":"event_Eoldow1dxiOeVfunmxdha","item_id":"item_Eoldlf4e1MoJBg4FMRKru","content_index":0,"transcript":"Ask what you can do for your country.","usage":{"type":"tokens","total_tokens":39,"input_tokens":28,"input_token_details":{"text_tokens":0,"audio_tokens":28},"output_tokens":11}}"#,
            ),
            (
                1795768240994,
                r#"{"type":"conversation.item.input_audio_transcription.completed","event_id":"event_EoldozT95ttu0bXgJsRW8","item_id":"item_EoldnJcLxjKbLY4iey2s1","content_index":0,"transcript":"hallo","usage":{"type":"tokens","total_tokens":10,"input_tokens":6,"input_token_details":{"text_tokens":0,"audio_tokens":6},"output_tokens":4}}"#,
            ),
        ];

        let mut norm = Normalizer::new("openai-realtime", "l3-oai-8k-default", Resume::default());
        let events: Vec<NormalizedEvent> = messages
            .iter()
            .filter_map(|(ts, raw)| norm.normalize(raw, *ts))
            .collect();

        assert_eq!(events.len(), 3);
        assert_eq!(
            events[0],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-oai-8k-default".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768237704,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "what your country can do for you".into(),
                start_ms: Some(5780),
                end_ms: Some(8544),
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: None,
                turn_id: Some("item_EoldiFw7Qn1rUfLPlagyR".into()),
            }
        );
        assert_eq!(
            events[1],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-oai-8k-default".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768240666,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "Ask what you can do for your country.".into(),
                start_ms: Some(8564),
                end_ms: Some(11488),
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: None,
                turn_id: Some("item_Eoldlf4e1MoJBg4FMRKru".into()),
            }
        );
        assert_eq!(
            events[2],
            NormalizedEvent::TranscriptFinal {
                call_id: "l3-oai-8k-default".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768240994,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "hallo".into(),
                start_ms: Some(11284),
                end_ms: Some(11936),
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: None,
                turn_id: Some("item_EoldnJcLxjKbLY4iey2s1".into()),
            }
        );
        assert_eq!(norm.turns.len(), 0);
    }

    #[test]
    fn openai_error_and_transcription_failed_emit_vendor_error() {
        let mut norm = Normalizer::new(
            "openai-realtime",
            "l3-oai-probe-gpt-live-transcribe",
            Resume::default(),
        );

        // Real error captured from `gpt-live-transcribe` rejecting server_vad.
        let err_event = r#"{"type":"error","event_id":"event_EoleIJyuu70SJyerHJ4MH","error":{"type":"invalid_request_error","code":"invalid_value","message":"Turn detection is not supported for this transcription model.","param":"session.audio.input.turn_detection","event_id":null}}"#;
        assert_eq!(
            norm.normalize(err_event, 1795768271168),
            Some(NormalizedEvent::VendorError {
                call_id: "l3-oai-probe-gpt-live-transcribe".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768271168,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                error_type: Some("invalid_request_error".into()),
                code: Some("invalid_value".into()),
                message: "Turn detection is not supported for this transcription model.".into(),
            })
        );

        // Track a turn then fail it with credit_balance_exhausted.
        assert_eq!(
            norm.normalize(
                r#"{"type":"input_audio_buffer.speech_started","audio_start_ms":500,"item_id":"item_quota"}"#,
                1795768272000,
            ),
            None
        );
        assert_eq!(norm.turns.len(), 1);

        let failed_event = r#"{"type":"conversation.item.input_audio_transcription.failed","event_id":"e2","item_id":"item_quota","content_index":0,"error":{"type":"insufficient_quota","code":"credit_balance_exhausted","message":"You have no credits remaining.","param":null}}"#;
        assert_eq!(
            norm.normalize(failed_event, 1795768272500),
            Some(NormalizedEvent::VendorError {
                call_id: "l3-oai-probe-gpt-live-transcribe".into(),
                adapter: "openai-realtime",
                received_at_ms: 1795768272500,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                error_type: Some("insufficient_quota".into()),
                code: Some("credit_balance_exhausted".into()),
                message: "You have no credits remaining.".into(),
            })
        );
        assert_eq!(
            norm.turns.len(),
            0,
            "failed turn must be cleared from the tracker"
        );
    }

    #[test]
    fn openai_delta_filters_empty_string_but_preserves_whitespace() {
        let mut norm = Normalizer::new("openai-realtime", "call-ws", Resume::default());

        let empty_delta = r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"item_1","content_index":0,"delta":""}"#;
        assert_eq!(norm.normalize(empty_delta, 100), None);

        let space_delta = r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"item_1","content_index":0,"delta":" fellow"}"#;
        assert_eq!(
            norm.normalize(space_delta, 101),
            Some(NormalizedEvent::TranscriptDelta {
                call_id: "call-ws".into(),
                adapter: "openai-realtime",
                received_at_ms: 101,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: " fellow".into(),
                channel: 0,
                turn_id: Some("item_1".into()),
                start_ms: None,
            })
        );
    }

    // -------------------------------------------------------------------------
    // Reconnect offset_ms shifting
    // -------------------------------------------------------------------------

    #[test]
    fn reconnect_offset_ms_shifts_timestamps_for_deepgram_and_openai() {
        let resume = Resume {
            seq: 2,
            offset_ms: 15_000,
        };

        // Deepgram delta & final
        let mut dg = Normalizer::new("deepgram", "call-resumed", resume);
        let dg_delta = r#"{"type":"Results","channel_index":[0,1],"duration":1.5,"start":2.25,"is_final":false,"speech_final":false,"channel":{"alternatives":[{"transcript":"hello","confidence":0.8}]}}"#;
        assert_eq!(
            dg.normalize(dg_delta, 50_000),
            Some(NormalizedEvent::TranscriptDelta {
                call_id: "call-resumed".into(),
                adapter: "deepgram",
                received_at_ms: 50_000,
                seq: 2,
                offset_ms: 15_000,
                resumed: true,
                text: "hello".into(),
                channel: 0,
                turn_id: None,
                start_ms: Some(17_250),
            })
        );

        let dg_final = r#"{"type":"Results","channel_index":[0,1],"duration":1.5,"start":2.25,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hello world","confidence":0.99}]}}"#;
        assert_eq!(
            dg.normalize(dg_final, 50_500),
            Some(NormalizedEvent::TranscriptFinal {
                call_id: "call-resumed".into(),
                adapter: "deepgram",
                received_at_ms: 50_500,
                seq: 2,
                offset_ms: 15_000,
                resumed: true,
                text: "hello world".into(),
                start_ms: Some(17_250),
                end_ms: Some(18_750),
                channel: 0,
                speech_final: Some(true),
                confidence: Some(0.99),
                language: None,
                turn_id: None,
            })
        );

        // OpenAI Realtime delta & final
        let mut oai = Normalizer::new("openai-realtime", "call-resumed", resume);
        assert_eq!(
            oai.normalize(
                r#"{"type":"input_audio_buffer.speech_started","audio_start_ms":724,"item_id":"item_r1"}"#,
                51_000,
            ),
            None
        );
        assert_eq!(
            oai.normalize(
                r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":3168,"item_id":"item_r1"}"#,
                53_000,
            ),
            None
        );
        assert_eq!(
            oai.normalize(
                r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"item_r1","content_index":0,"delta":" world"}"#,
                53_200,
            ),
            Some(NormalizedEvent::TranscriptDelta {
                call_id: "call-resumed".into(),
                adapter: "openai-realtime",
                received_at_ms: 53_200,
                seq: 2,
                offset_ms: 15_000,
                resumed: true,
                text: " world".into(),
                channel: 0,
                turn_id: Some("item_r1".into()),
                start_ms: Some(15_724),
            })
        );
        assert_eq!(
            oai.normalize(
                r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_r1","content_index":0,"transcript":"hello world","languages":[{"code":"en"}]}"#,
                53_400,
            ),
            Some(NormalizedEvent::TranscriptFinal {
                call_id: "call-resumed".into(),
                adapter: "openai-realtime",
                received_at_ms: 53_400,
                seq: 2,
                offset_ms: 15_000,
                resumed: true,
                text: "hello world".into(),
                start_ms: Some(15_724),
                end_ms: Some(18_168),
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: Some("en".into()),
                turn_id: Some("item_r1".into()),
            })
        );
    }

    // -------------------------------------------------------------------------
    // Bounded turn tracker eviction
    // -------------------------------------------------------------------------

    #[test]
    fn openai_turn_tracker_evicts_oldest_beyond_64_entries() {
        let mut norm = Normalizer::new("openai-realtime", "call-cap", Resume::default());

        for i in 0..100u64 {
            let started = format!(
                r#"{{"type":"input_audio_buffer.speech_started","audio_start_ms":{},"item_id":"item_{i}"}}"#,
                i * 1000
            );
            assert_eq!(norm.normalize(&started, i), None);
            assert!(norm.turns.len() <= MAX_TRACKED_TURNS);
        }
        assert_eq!(norm.turns.len(), MAX_TRACKED_TURNS);

        // Oldest turn (0) was evicted: its completion has no correlated timestamps.
        let old_completed = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_0","transcript":"old turn"}"#;
        let old_ev = norm.normalize(old_completed, 200).unwrap();
        assert_eq!(
            old_ev,
            NormalizedEvent::TranscriptFinal {
                call_id: "call-cap".into(),
                adapter: "openai-realtime",
                received_at_ms: 200,
                seq: 0,
                offset_ms: 0,
                resumed: false,
                text: "old turn".into(),
                start_ms: None,
                end_ms: None,
                channel: 0,
                speech_final: Some(true),
                confidence: None,
                language: None,
                turn_id: Some("item_0".into()),
            }
        );

        // Turn 35 was also evicted (100 - 64 = 36 turns evicted: 0..36).
        let evicted_boundary = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_35","transcript":"evicted"}"#;
        match norm.normalize(evicted_boundary, 201).unwrap() {
            NormalizedEvent::TranscriptFinal { start_ms, .. } => assert_eq!(start_ms, None),
            other => panic!("expected final, got {other:?}"),
        }

        // Turn 36 (oldest retained) and turn 99 (newest) are still correlated.
        let stop_36 = r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":36500,"item_id":"item_36"}"#;
        assert_eq!(norm.normalize(stop_36, 202), None);
        let done_36 = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_36","transcript":"retained oldest"}"#;
        match norm.normalize(done_36, 203).unwrap() {
            NormalizedEvent::TranscriptFinal {
                start_ms, end_ms, ..
            } => {
                assert_eq!(start_ms, Some(36_000));
                assert_eq!(end_ms, Some(36_500));
            }
            other => panic!("expected final, got {other:?}"),
        }

        let stop_99 = r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":99800,"item_id":"item_99"}"#;
        assert_eq!(norm.normalize(stop_99, 204), None);
        let done_99 = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_99","transcript":"newest"}"#;
        match norm.normalize(done_99, 205).unwrap() {
            NormalizedEvent::TranscriptFinal {
                start_ms, end_ms, ..
            } => {
                assert_eq!(start_ms, Some(99_000));
                assert_eq!(end_ms, Some(99_800));
            }
            other => panic!("expected final, got {other:?}"),
        }

        // Unseen speech_stopped also respects the cap.
        for i in 100..200u64 {
            let stopped = format!(
                r#"{{"type":"input_audio_buffer.speech_stopped","audio_end_ms":{},"item_id":"unseen_{i}"}}"#,
                i * 1000
            );
            assert_eq!(norm.normalize(&stopped, i), None);
            assert!(norm.turns.len() <= MAX_TRACKED_TURNS);
        }
        assert_eq!(norm.turns.len(), MAX_TRACKED_TURNS);
    }

    // -------------------------------------------------------------------------
    // Lifecycle events, helpers, and JSON serialization shape
    // -------------------------------------------------------------------------

    #[test]
    fn lifecycle_events_helpers_and_json_serialization_shape() {
        let meta = SessionMeta::from_text(
            r#"{"call_id":"call-42","sample_rate":16000,"channels":2,"tenant":"acme"}"#,
        );
        let start = NormalizedEvent::session_start(&meta, "deepgram", 1_700_000_000_000);
        assert_eq!(start.event_name(), "session.start");
        assert!(!start.is_partial());
        let start_json: Value = serde_json::to_value(&start).unwrap();
        assert_eq!(
            start_json,
            json!({
                "event": "session.start",
                "call_id": "call-42",
                "adapter": "deepgram",
                "received_at_ms": 1_700_000_000_000u64,
                "sample_rate": 16000,
                "channels": 2,
                "metadata": {
                    "call_id": "call-42",
                    "sample_rate": 16000,
                    "channels": 2,
                    "tenant": "acme"
                }
            })
        );

        let end = NormalizedEvent::session_end("call-42", "deepgram", 1_700_000_012_345, 12_345, 3);
        assert_eq!(end.event_name(), "session.end");
        assert!(!end.is_partial());
        let end_json: Value = serde_json::to_value(&end).unwrap();
        assert_eq!(
            end_json,
            json!({
                "event": "session.end",
                "call_id": "call-42",
                "adapter": "deepgram",
                "received_at_ms": 1_700_000_012_345u64,
                "duration_ms": 12_345,
                "dropped_results": 3
            })
        );

        // Delta omits None optional fields
        let delta = NormalizedEvent::TranscriptDelta {
            call_id: "call-42".into(),
            adapter: "deepgram",
            received_at_ms: 100,
            seq: 0,
            offset_ms: 0,
            resumed: false,
            text: "hi".into(),
            channel: 0,
            turn_id: None,
            start_ms: None,
        };
        assert_eq!(delta.event_name(), "transcript.delta");
        assert!(delta.is_partial());
        let delta_obj = serde_json::to_value(&delta).unwrap();
        assert_eq!(delta_obj["event"], "transcript.delta");
        assert!(delta_obj.get("turn_id").is_none());
        assert!(delta_obj.get("start_ms").is_none());

        // Final omits None optional fields
        let final_ev = NormalizedEvent::TranscriptFinal {
            call_id: "call-42".into(),
            adapter: "deepgram",
            received_at_ms: 200,
            seq: 0,
            offset_ms: 0,
            resumed: false,
            text: "hi there".into(),
            start_ms: Some(100),
            end_ms: Some(500),
            channel: 0,
            speech_final: Some(true),
            confidence: Some(0.95),
            language: None,
            turn_id: None,
        };
        assert_eq!(final_ev.event_name(), "transcript.final");
        assert!(!final_ev.is_partial());
        let final_obj = serde_json::to_value(&final_ev).unwrap();
        assert_eq!(final_obj["event"], "transcript.final");
        assert!(final_obj.get("language").is_none());
        assert!(final_obj.get("turn_id").is_none());

        // VendorError omits None optional fields
        let err = NormalizedEvent::VendorError {
            call_id: "call-42".into(),
            adapter: "openai-realtime",
            received_at_ms: 300,
            seq: 1,
            offset_ms: 5_000,
            resumed: true,
            error_type: None,
            code: Some("rate_limit".into()),
            message: "slow down".into(),
        };
        assert_eq!(err.event_name(), "vendor.error");
        assert!(!err.is_partial());
        let err_obj = serde_json::to_value(&err).unwrap();
        assert_eq!(err_obj["event"], "vendor.error");
        assert!(err_obj.get("error_type").is_none());
        assert_eq!(err_obj["code"], "rate_limit");
        assert_eq!(err_obj["message"], "slow down");
    }

    #[test]
    fn unknown_adapter_returns_none() {
        let mut norm = Normalizer::new("websocket", "call-1", Resume::default());
        assert_eq!(
            norm.normalize(
                r#"{"type":"Results","is_final":true,"channel":{"alternatives":[{"transcript":"hello"}]}}"#,
                100,
            ),
            None
        );
    }
}
