//! Deepgram streaming adapter. Deepgram is the friendly case — it takes raw binary
//! audio over WebSocket, close to what the sender emits — so the adapter's job is the
//! parts that still aren't passthrough: auth, the parameter handshake in the URL, and
//! the explicit CloseStream that flushes the final transcript.

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio_tungstenite::tungstenite::Message;

use std::sync::Arc;

use super::results::ResultsSink;
use super::wsconn::WsConn;
use super::Resume;
use crate::buffer::MemoryBudget;
use crate::config::{ResultsCfg, ResultsDefaultsCfg};
use crate::protocol::SessionMeta;

pub struct DeepgramAdapter {
    api_key: String,
    base_url: String,
    model: Option<String>,
    language: Option<String>,
    conn: Option<WsConn>,
    /// Where the next connection starts in the call; set by the adapter task before `open`.
    resume: Resume,
    results: Option<ResultsSink>,
}

impl DeepgramAdapter {
    pub fn new(
        api_key: String,
        base_url: String,
        model: Option<String>,
        language: Option<String>,
    ) -> Self {
        Self {
            api_key,
            base_url,
            model,
            language,
            conn: None,
            resume: Resume::default(),
            results: None,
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
            "deepgram",
            budget.clone(),
        )?);
        Ok(self)
    }

    /// Deepgram's stream parameters travel as query params on the connection URL;
    /// encoding/sample_rate/channels come from the session's metadata frame.
    ///
    /// `channels` is the channel count of the raw audio (Deepgram reads it only alongside
    /// `encoding`, for streamed raw audio); `multichannel=true` asks it to "transcribe each
    /// audio channel independently" and is sent whenever there is more than one. Without
    /// it Deepgram's default (`multichannel=false`) applies. The docs do not say what
    /// `multichannel=false` does with multi-channel raw audio, so this follows the
    /// parameter descriptions only; it is not verified against the live API:
    /// https://developers.deepgram.com/reference/speech-to-text/listen-streaming
    /// https://developers.deepgram.com/docs/channels
    /// https://developers.deepgram.com/docs/multichannel
    ///
    /// User-supplied values (model, language) are percent-encoded so a stray `&` or
    /// space in config cannot inject or break parameters.
    pub fn url_for(&self, meta: &SessionMeta) -> String {
        let mut url = format!(
            "{}{}encoding=linear16&sample_rate={}&channels={}",
            self.base_url,
            if self.base_url.contains('?') {
                "&"
            } else {
                "?"
            },
            meta.sample_rate,
            meta.channels,
        );
        if meta.channels > 1 {
            url.push_str("&multichannel=true");
        }
        if let Some(model) = &self.model {
            url.push_str("&model=");
            url.push_str(&encode_query_value(model));
        }
        if let Some(language) = &self.language {
            url.push_str("&language=");
            url.push_str(&encode_query_value(language));
        }
        // Deepgram defaults to `interim_results=false` and sends no `is_final: false`
        // messages unless asked. Turn it on whenever any normalized results sink wants
        // partials (e.g. a live `ws://`/`wss://` sink), unless the configured `url`
        // already specifies an `interim_results` query parameter.
        if self
            .results
            .as_ref()
            .is_some_and(ResultsSink::wants_partials)
            && !has_query_param(&self.base_url, "interim_results")
        {
            url.push_str("&interim_results=true");
        }
        url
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
        let url = self.url_for(meta);
        let headers = [("Authorization", format!("Token {}", self.api_key))];
        let resume = self.resume;
        let results = self.results.as_mut().map(|r| (r, meta, resume));
        let conn =
            WsConn::connect(&url, &headers, "deepgram", meta.call_id.clone(), results).await?;
        self.conn = Some(conn);
        Ok(())
    }

    pub async fn write(&mut self, frame: &Bytes) -> Result<()> {
        let conn = self.conn.as_mut().context("deepgram adapter not open")?;
        conn.send(Message::Binary(frame.clone())).await
    }

    /// Deepgram closes a stream after ~10s without audio; this keeps an idle one open.
    pub async fn keepalive(&mut self) -> Result<()> {
        let conn = self.conn.as_mut().context("deepgram adapter not open")?;
        conn.send(Message::Text(r#"{"type":"KeepAlive"}"#.into()))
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
            // Without CloseStream, Deepgram treats the drop as an error and the tail of
            // the transcript never arrives.
            closed = conn
                .close(Some(Message::Text(r#"{"type":"CloseStream"}"#.into())))
                .await;
        }
        // After the connection: its last results are still arriving until it closes.
        if let Some(results) = self.results.as_mut() {
            results.finish().await;
        }
        closed
    }

    /// Abandon the connection without a goodbye: CloseStream down a dead socket is noise.
    pub fn discard(&mut self) {
        self.conn = None;
    }
}

fn has_query_param(url: &str, name: &str) -> bool {
    reqwest::Url::parse(url)
        .ok()
        .is_some_and(|u| u.query_pairs().any(|(k, _)| k == name))
}

/// Percent-encode everything except RFC 3986 unreserved characters.
fn encode_query_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for b in v.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta() -> SessionMeta {
        SessionMeta::from_text(r#"{"call_id":"c1","sample_rate":16000,"channels":2}"#)
    }

    #[test]
    fn url_carries_the_sessions_audio_parameters() {
        let a = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen".into(),
            Some("nova-2-phonecall".into()),
            Some("en".into()),
        );
        assert_eq!(
            a.url_for(&meta()),
            "wss://api.deepgram.com/v1/listen?encoding=linear16&sample_rate=16000&channels=2&multichannel=true&model=nova-2-phonecall&language=en"
        );
    }

    #[test]
    fn url_with_existing_query_appends_with_ampersand() {
        let a = DeepgramAdapter::new(
            "k".into(),
            "ws://127.0.0.1:9/x?tier=base".into(),
            None,
            None,
        );
        assert_eq!(
            a.url_for(&meta()),
            "ws://127.0.0.1:9/x?tier=base&encoding=linear16&sample_rate=16000&channels=2&multichannel=true"
        );
    }

    #[test]
    fn url_percent_encodes_model_and_language_and_skips_multichannel_for_mono() {
        let a = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen".into(),
            Some("a b&x=1".into()),
            Some("en-US,é".into()),
        );
        let mono = SessionMeta::from_text(r#"{"call_id":"c1","sample_rate":8000,"channels":1}"#);
        assert_eq!(
            a.url_for(&mono),
            "wss://api.deepgram.com/v1/listen?encoding=linear16&sample_rate=8000&channels=1&model=a%20b%26x%3D1&language=en-US%2C%C3%A9"
        );
    }

    #[test]
    fn url_adds_interim_results_only_when_a_results_sink_wants_partials() {
        let budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let defaults = ResultsDefaultsCfg::default();
        let mono = SessionMeta::from_text(r#"{"call_id":"c1","sample_rate":16000,"channels":1}"#);

        // WS sink defaults to include_partials = true -> appends interim_results=true.
        let ws_sink = ResultsCfg {
            url: Some("ws://127.0.0.1:9999/stream".into()),
            ..Default::default()
        };
        let a = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen".into(),
            Some("nova-2-phonecall".into()),
            None,
        )
        .with_results(std::slice::from_ref(&ws_sink), &defaults, &budget)
        .unwrap();
        assert!(a.url_for(&mono).ends_with("&interim_results=true"));

        // Dir sink defaults to include_partials = false -> does not append interim_results.
        let dir_sink = ResultsCfg {
            dir: Some("/tmp/transcripts".into()),
            ..Default::default()
        };
        let b = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen".into(),
            Some("nova-2-phonecall".into()),
            None,
        )
        .with_results(&[dir_sink], &defaults, &budget)
        .unwrap();
        assert!(!b.url_for(&mono).contains("interim_results"));

        // Explicit interim_results= in base_url is respected without duplication.
        let c = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen?interim_results=false".into(),
            None,
            None,
        )
        .with_results(std::slice::from_ref(&ws_sink), &defaults, &budget)
        .unwrap();
        assert_eq!(c.url_for(&mono).matches("interim_results=").count(), 1);
        assert!(c.url_for(&mono).contains("interim_results=false"));

        // Unrelated query parameter ending in interim_results= does not suppress it.
        let d = DeepgramAdapter::new(
            "k".into(),
            "wss://api.deepgram.com/v1/listen?x_interim_results=false".into(),
            None,
            None,
        )
        .with_results(&[ws_sink], &defaults, &budget)
        .unwrap();
        assert!(d.url_for(&mono).contains("x_interim_results=false"));
        assert!(d.url_for(&mono).ends_with("&interim_results=true"));
    }
}
