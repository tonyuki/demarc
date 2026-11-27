//! Inbound wire protocol: the sender's first message is a text frame of JSON metadata;
//! every later binary frame is raw L16. The parser is tolerant — unknown fields are kept
//! on the session, a missing or malformed metadata frame gets a generated call_id.

use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

#[derive(Debug, Clone)]
pub struct SessionMeta {
    pub call_id: String,
    pub sample_rate: u32,
    pub channels: u16,
    /// Sender-supplied hint for naming the recording; `None` if absent or empty.
    pub recording_id: Option<String>,
    /// The full metadata object as received, for adapters that forward it downstream.
    pub raw: Value,
    /// Fields (`sample_rate`, `channels`) that were absent or invalid and took the 8 kHz
    /// mono default. Empty when the sender described its audio fully.
    pub defaulted: Vec<&'static str>,
    // Sanitized once in `from_value`, so they stay stable however often they're read.
    safe_call_id: String,
    safe_recording_id: Option<String>,
}

const SAMPLE_RATE_RANGE: RangeInclusive<u32> = 8000..=192_000;
const CHANNELS_RANGE: RangeInclusive<u16> = 1..=8;
/// Longest sanitized id; ids end up in filenames, which top out around 255 bytes.
const MAX_ID_LEN: usize = 128;

static ANON_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn generated_call_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let seq = ANON_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("anon-{millis}-{seq}")
}

impl SessionMeta {
    /// Build metadata from the sender's first text frame. Never fails: bad JSON or a
    /// missing call_id degrades to defaults, because refusing the call over a metadata
    /// nit would drop real audio.
    pub fn from_text(text: &str) -> Self {
        let raw: Value = serde_json::from_str(text).unwrap_or_else(|e| {
            tracing::warn!(error = %e, "metadata frame is not valid JSON; using defaults");
            Value::Null
        });
        Self::from_value(raw)
    }

    /// Metadata for a session that never sent a text frame.
    pub fn absent() -> Self {
        Self::from_value(Value::Null)
    }

    fn from_value(raw: Value) -> Self {
        let call_id = raw
            .get("call_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(generated_call_id);
        let mut defaulted = Vec::new();
        let sample_rate = bounded_field(&raw, "sample_rate", SAMPLE_RATE_RANGE, 8000)
            .unwrap_or_else(|d| {
                defaulted.push("sample_rate");
                d
            });
        let channels = bounded_field(&raw, "channels", CHANNELS_RANGE, 1).unwrap_or_else(|d| {
            defaulted.push("channels");
            d
        });
        let recording_id = raw
            .get("recording_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let safe_call_id = sanitize_path_component(&call_id).unwrap_or_else(generated_call_id);
        let safe_recording_id = recording_id.as_deref().and_then(sanitize_path_component);
        Self {
            call_id,
            sample_rate,
            channels,
            recording_id,
            raw,
            defaulted,
            safe_call_id,
            safe_recording_id,
        }
    }

    /// call_id restricted to filesystem-safe characters — it comes off the wire and gets
    /// used in filenames, so path separators and shell metacharacters must not survive.
    /// If nothing safe is left, a generated id stands in (the same one on every call).
    pub fn safe_call_id(&self) -> &str {
        &self.safe_call_id
    }

    /// An optional sender-supplied recording_id (from the first metadata frame),
    /// sanitized the same way as `call_id`. `None` if the sender didn't send one or it
    /// sanitizes to nothing — callers should fall back to something derived from
    /// `call_id`.
    pub fn safe_recording_id(&self) -> Option<&str> {
        self.safe_recording_id.as_deref()
    }
}

/// An integer metadata field, or `Err(default)` when it is absent. A present but invalid
/// value (not an integer, doesn't fit `T`, or outside `range`) also gets the default,
/// with a warning — `as` casts would silently wrap, e.g. `channels: 65536` into 0.
/// The caller records that the default was used.
fn bounded_field<T>(raw: &Value, key: &str, range: RangeInclusive<T>, default: T) -> Result<T, T>
where
    T: TryFrom<u64> + PartialOrd + std::fmt::Display,
{
    let Some(value) = raw.get(key) else {
        return Err(default);
    };
    match value
        .as_u64()
        .and_then(|n| T::try_from(n).ok())
        .filter(|n| range.contains(n))
    {
        Some(n) => Ok(n),
        None => {
            tracing::warn!(
                field = key,
                %value,
                min = %range.start(),
                max = %range.end(),
                %default,
                "metadata field out of range; using default"
            );
            Err(default)
        }
    }
}

/// Restrict to filesystem-safe characters — this feeds filenames, so path separators
/// and shell metacharacters must not survive. `None` if nothing safe is left.
fn sanitize_path_component(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    // ".." would still traverse; a leading "." hides the file. `cleaned` is ASCII, so
    // truncating by chars is truncating by bytes.
    let cleaned: String = cleaned
        .trim_start_matches('.')
        .chars()
        .take(MAX_ID_LEN)
        .collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_well_formed_metadata() {
        let m = SessionMeta::from_text(
            r#"{"call_id":"abc-123","sample_rate":16000,"channels":2,"source":"fakesender"}"#,
        );
        assert_eq!(m.call_id, "abc-123");
        assert_eq!(m.sample_rate, 16000);
        assert_eq!(m.channels, 2);
        assert_eq!(m.raw["source"], "fakesender"); // unknown fields retained
    }

    #[test]
    fn missing_call_id_is_generated_not_fatal() {
        let m = SessionMeta::from_text(r#"{"sample_rate":8000}"#);
        assert!(m.call_id.starts_with("anon-"), "{}", m.call_id);
        assert_eq!(m.sample_rate, 8000);
        assert_eq!(m.channels, 1);
    }

    #[test]
    fn garbage_metadata_degrades_to_defaults() {
        let m = SessionMeta::from_text("not json at all {{{");
        assert!(m.call_id.starts_with("anon-"));
        assert_eq!(m.sample_rate, 8000);
        assert_eq!(m.channels, 1);
    }

    #[test]
    fn generated_ids_are_unique() {
        let a = generated_call_id();
        let b = generated_call_id();
        assert_ne!(a, b);
    }

    #[test]
    fn call_id_is_sanitized_for_filenames() {
        let with_call_id = |id: &str| SessionMeta::from_text(&json!({ "call_id": id }).to_string());
        assert_eq!(
            with_call_id("../../etc/passwd").safe_call_id(),
            "_.._etc_passwd"
        );
        assert_eq!(with_call_id("ok-id_1.2").safe_call_id(), "ok-id_1.2");
        let m = with_call_id("весь мир; rm -rf");
        assert!(!m.safe_call_id().contains(' '));
        assert!(!m.safe_call_id().contains(';'));
    }

    #[test]
    fn safe_call_id_is_stable_even_when_nothing_safe_is_left() {
        let m = SessionMeta::from_text(r#"{"call_id":"..."}"#);
        assert!(
            m.safe_call_id().starts_with("anon-"),
            "{}",
            m.safe_call_id()
        );
        assert_eq!(m.safe_call_id(), m.safe_call_id());
        // Clones carry the same id too: it is decided once, at parse time.
        assert_eq!(m.clone().safe_call_id(), m.safe_call_id());
    }

    #[test]
    fn ids_are_capped_at_128_chars() {
        let long = "a".repeat(300);
        let m = SessionMeta::from_text(&json!({"call_id": long, "recording_id": long}).to_string());
        assert_eq!(m.safe_call_id().len(), MAX_ID_LEN);
        assert_eq!(m.safe_recording_id().unwrap().len(), MAX_ID_LEN);
        assert_eq!(m.call_id.len(), 300, "the raw call_id is left as received");

        // Multi-byte input is replaced char-for-char before truncating, so the cap
        // can't split a character.
        let m = SessionMeta::from_text(&json!({"call_id": "é".repeat(300)}).to_string());
        assert_eq!(m.safe_call_id(), "_".repeat(MAX_ID_LEN));
    }

    #[test]
    fn out_of_range_audio_params_fall_back_to_defaults() {
        let parse = |rate: Value, channels: Value| {
            let m = SessionMeta::from_text(
                &json!({"call_id": "c", "sample_rate": rate, "channels": channels}).to_string(),
            );
            (m.sample_rate, m.channels)
        };
        // 65536 would wrap to 0 with `as u16`; 2^32 + 16000 would wrap to 16000.
        assert_eq!(parse(json!(16000), json!(65536)), (16000, 1));
        assert_eq!(parse(json!(4_294_983_296u64), json!(2)), (8000, 2));
        assert_eq!(parse(json!(7999), json!(0)), (8000, 1));
        assert_eq!(parse(json!(192_001), json!(9)), (8000, 1));
        assert_eq!(parse(json!(-8000), json!(-1)), (8000, 1));
        assert_eq!(parse(json!("16000"), json!(1.5)), (8000, 1));
        // Boundaries are inclusive.
        assert_eq!(parse(json!(8000), json!(1)), (8000, 1));
        assert_eq!(parse(json!(192_000), json!(8)), (192_000, 8));
    }

    #[test]
    fn absent_or_out_of_range_audio_params_are_recorded_as_defaulted() {
        let defaulted = |text: &str| SessionMeta::from_text(text).defaulted;
        // A sender that states 8 kHz mono is not "defaulted", even though the values match.
        assert!(defaulted(r#"{"sample_rate":8000,"channels":1}"#).is_empty());
        assert_eq!(defaulted(r#"{"channels":2}"#), ["sample_rate"]);
        assert_eq!(defaulted(r#"{"sample_rate":16000}"#), ["channels"]);
        // Out of range takes the same fallback, so it mislabels the same way.
        assert_eq!(
            defaulted(r#"{"sample_rate":44,"channels":9}"#),
            ["sample_rate", "channels"]
        );
        assert_eq!(defaulted("not json"), ["sample_rate", "channels"]);
        assert_eq!(SessionMeta::absent().defaulted, ["sample_rate", "channels"]);
    }

    #[test]
    fn recording_id_is_parsed_from_the_first_metadata_frame() {
        let m = SessionMeta::from_text(r#"{"call_id":"c1","recording_id":"rec-42"}"#);
        assert_eq!(m.recording_id.as_deref(), Some("rec-42"));

        let absent = SessionMeta::from_text(r#"{"call_id":"c1"}"#);
        assert_eq!(absent.recording_id, None);

        let empty = SessionMeta::from_text(r#"{"call_id":"c1","recording_id":""}"#);
        assert_eq!(empty.recording_id, None);
    }

    #[test]
    fn safe_recording_id_is_sanitized_and_optional() {
        let m = SessionMeta::from_text(r#"{"call_id":"c1","recording_id":"../../etc/passwd"}"#);
        assert_eq!(m.safe_recording_id(), Some("_.._etc_passwd"));

        let no_recording_id = SessionMeta::from_text(r#"{"call_id":"c1"}"#);
        assert_eq!(no_recording_id.safe_recording_id(), None);

        let blank = SessionMeta::from_text(r#"{"call_id":"c1","recording_id":"..."}"#);
        assert_eq!(
            blank.safe_recording_id(),
            None,
            "an all-dots hint sanitizes to nothing"
        );
    }
}
