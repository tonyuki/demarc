//! Passthrough WebSocket adapter: forwards the sender's framing — one metadata text
//! frame, then binary L16 — to a downstream you control. The escape hatch for vendors
//! and pipelines that don't merit an in-tree adapter.

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use tokio_tungstenite::tungstenite::Message;

use super::wsconn::WsConn;
use super::Resume;
use crate::protocol::SessionMeta;

pub struct WebsocketAdapter {
    url: String,
    /// Pre-parsed from `auth_header = "Name: value"` so a typo fails at boot, not mid-call.
    auth: Option<(String, String)>,
    conn: Option<WsConn>,
    /// Where the next connection starts in the call; set by the adapter task before `open`.
    resume: Resume,
    /// Whether the sender's own `seq`/`offset_ms`/`resumed` fields were reported as
    /// overwritten; once per session, since the same metadata is replayed every connection.
    warned_overwrite: bool,
}

impl WebsocketAdapter {
    pub fn new(url: String, auth_header: Option<String>) -> Result<Self> {
        let auth = auth_header.map(|h| parse_auth_header(&h)).transpose()?;
        Ok(Self {
            url,
            auth,
            conn: None,
            resume: Resume::default(),
            warned_overwrite: false,
        })
    }

    /// The endpoint this adapter dials; keys the circuit breaker so that two vendors of
    /// the same kind do not share one.
    pub fn target(&self) -> &str {
        &self.url
    }

    pub fn set_resume(&mut self, resume: Resume) {
        self.resume = resume;
    }

    pub fn resume(&self) -> Resume {
        self.resume
    }

    pub async fn open(&mut self, meta: &SessionMeta) -> Result<()> {
        let mut headers: Vec<(&str, String)> = Vec::new();
        if let Some((name, value)) = &self.auth {
            headers.push((name.as_str(), value.clone()));
        }
        let mut conn =
            WsConn::connect(&self.url, &headers, "websocket", meta.call_id.clone(), None).await?;

        // Replay the sender's opening metadata so the downstream sees the same wire
        // protocol it would get from mod_audio_stream directly, plus where this
        // connection starts in the call.
        if !self.warned_overwrite {
            self.warned_overwrite = true;
            let clobbered: Vec<&str> = RESUME_FIELDS
                .into_iter()
                .filter(|f| meta.raw.get(f).is_some())
                .collect();
            if !clobbered.is_empty() {
                tracing::warn!(call_id = %meta.call_id, fields = ?clobbered, "sender metadata fields are replaced by demarc's resume fields on the websocket downstream");
            }
        }
        let metadata = self.metadata(meta);
        conn.send(Message::Text(metadata.into())).await?;

        self.conn = Some(conn);
        Ok(())
    }

    /// The metadata text frame for this connection. When the sender's metadata is a JSON
    /// object, `seq` and `offset_ms` are added to it (overwriting same-named sender
    /// fields), and `resumed: true` from the second connection on; the first connection
    /// carries `seq: 0` and no `resumed`.
    fn metadata(&self, meta: &SessionMeta) -> String {
        let mut value = if meta.raw.is_null() {
            serde_json::json!({
                "call_id": meta.call_id,
                "sample_rate": meta.sample_rate,
                "channels": meta.channels,
            })
        } else {
            meta.raw.clone()
        };
        if let Some(obj) = value.as_object_mut() {
            obj.insert("seq".into(), self.resume.seq.into());
            obj.insert("offset_ms".into(), self.resume.offset_ms.into());
            if self.resume.resumed() {
                obj.insert("resumed".into(), true.into());
            } else {
                obj.remove("resumed"); // never a sender's stale claim
            }
        }
        value.to_string()
    }

    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        let conn = self.conn.as_mut().context("websocket adapter not open")?;
        conn.send(Message::Binary(frame.clone())).await
    }

    pub async fn flush(&mut self) -> Result<()> {
        match self.conn.as_mut() {
            Some(conn) => conn.flush().await,
            None => Ok(()),
        }
    }

    pub async fn close(&mut self) -> Result<()> {
        if let Some(conn) = self.conn.take() {
            conn.close(None).await?;
        }
        Ok(())
    }

    /// Abandon the connection without a goodbye (it is already dead).
    pub fn discard(&mut self) {
        self.conn = None;
    }
}

/// Fields `metadata` sets (or, for `resumed`, removes) on the sender's object.
const RESUME_FIELDS: [&str; 3] = ["seq", "offset_ms", "resumed"];

pub(super) fn parse_auth_header(raw: &str) -> Result<(String, String)> {
    let Some((name, value)) = raw.split_once(':') else {
        bail!("auth_header must look like \"Header-Name: value\", got {raw:?}");
    };
    let (name, value) = (name.trim(), value.trim());
    if name.is_empty() || value.is_empty() {
        bail!("auth_header has an empty name or value: {raw:?}");
    }
    Ok((name.to_string(), value.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_header_parses_name_and_value() {
        let (n, v) = parse_auth_header("Authorization: Bearer tok123").unwrap();
        assert_eq!(n, "Authorization");
        assert_eq!(v, "Bearer tok123");
    }

    #[test]
    fn metadata_carries_the_resume_position_and_replaces_sender_fields_of_the_same_name() {
        let meta = SessionMeta::from_text(
            r#"{"call_id":"c1","sample_rate":16000,"seq":"sender","resumed":true,"x":1}"#,
        );
        let mut a = WebsocketAdapter::new("ws://x".into(), None).unwrap();

        let first: serde_json::Value = serde_json::from_str(&a.metadata(&meta)).unwrap();
        assert_eq!(first["seq"], 0);
        assert_eq!(first["offset_ms"], 0);
        assert!(
            first.get("resumed").is_none(),
            "a sender's resumed is not passed on"
        );
        assert_eq!(first["x"], 1, "other sender fields are kept");

        a.set_resume(Resume {
            seq: 2,
            offset_ms: 1500,
        });
        let later: serde_json::Value = serde_json::from_str(&a.metadata(&meta)).unwrap();
        assert_eq!(later["seq"], 2);
        assert_eq!(later["offset_ms"], 1500);
        assert_eq!(later["resumed"], true);
        assert_eq!(later["call_id"], "c1");
    }

    #[test]
    fn metadata_that_is_not_an_object_is_replayed_unchanged() {
        let meta = SessionMeta::from_text("[1,2]");
        let mut a = WebsocketAdapter::new("ws://x".into(), None).unwrap();
        a.set_resume(Resume {
            seq: 1,
            offset_ms: 20,
        });
        assert_eq!(a.metadata(&meta), "[1,2]");
    }

    #[test]
    fn bad_auth_header_fails_at_construction() {
        assert!(parse_auth_header("no-colon-here").is_err());
        assert!(parse_auth_header(":empty-name").is_err());
        assert!(WebsocketAdapter::new("ws://x".into(), Some("bogus".into())).is_err());
    }
}
