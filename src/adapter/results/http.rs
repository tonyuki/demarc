//! HTTP webhook results sink (`url = "http(s)://..."`).
//!
//! POSTs one `application/json` body per record with routing headers (`X-Demarc-Call-Id`,
//! `X-Demarc-Adapter`, `X-Demarc-Event`) and optional `auth_header`. Transient failures
//! (network errors, timeouts, 5xx, 408, 429) are retried up to `MAX_ATTEMPTS` with linear
//! backoff (`RETRY_STEP * attempt`); other 4xx statuses drop the record at once as
//! `rejected`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use reqwest::header::{HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::StatusCode;

use super::super::segment::shared_client;
use super::super::websocket::parse_auth_header;
use super::Failure;
use crate::protocol::SessionMeta;

/// A POST is tried this many times (5xx, 408, 429, network error, timeout) before the
/// record is dropped as `http_failed`.
const MAX_ATTEMPTS: u32 = 3;
/// Pause before attempt n+1 is this times n.
const RETRY_STEP: Duration = Duration::from_millis(250);

pub(super) struct HttpConfig {
    url: String,
    auth: Option<(HeaderName, HeaderValue)>,
    timeout: Duration,
    client: reqwest::Client,
}

impl HttpConfig {
    pub(super) fn new(url: String, auth_header: Option<&str>, timeout: Duration) -> Result<Self> {
        let auth = auth_header
            .map(|h| -> Result<_> {
                let (name, value) = parse_auth_header(h)?;
                Ok((
                    HeaderName::try_from(name).context("results auth_header name")?,
                    HeaderValue::try_from(value).context("results auth_header value")?,
                ))
            })
            .transpose()?;
        Ok(Self {
            url,
            auth,
            timeout,
            client: shared_client()?,
        })
    }
}

pub(super) struct HttpWriter {
    cfg: Arc<HttpConfig>,
    call_id_header: HeaderValue,
    adapter: &'static str,
}

impl HttpWriter {
    pub(super) fn new(cfg: Arc<HttpConfig>, meta: &SessionMeta, adapter: &'static str) -> Self {
        Self {
            cfg,
            call_id_header: sanitize_header_value(&meta.call_id, meta.safe_call_id()),
            adapter,
        }
    }

    pub(super) async fn write(&mut self, line: &Bytes, event: &'static str) -> Result<(), Failure> {
        let mut last = anyhow::anyhow!("no attempt made");
        for attempt in 1..=MAX_ATTEMPTS {
            let mut req = self
                .cfg
                .client
                .post(&self.cfg.url)
                .timeout(self.cfg.timeout)
                .header(CONTENT_TYPE, "application/json")
                .header("X-Demarc-Call-Id", self.call_id_header.clone())
                .header("X-Demarc-Adapter", self.adapter)
                .header("X-Demarc-Event", event)
                .body(line.clone()); // a refcount, not a copy
            if let Some((name, value)) = &self.cfg.auth {
                req = req.header(name.clone(), value.clone());
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => return Ok(()),
                Ok(resp) => {
                    let status = resp.status();
                    let retryable = status.is_server_error()
                        || status == StatusCode::REQUEST_TIMEOUT
                        || status == StatusCode::TOO_MANY_REQUESTS;
                    last = anyhow::anyhow!("results endpoint answered {status}");
                    if !retryable {
                        return Err(("rejected", last));
                    }
                }
                Err(e) => last = anyhow::Error::new(e).context("posting result"),
            }
            if attempt < MAX_ATTEMPTS {
                tokio::time::sleep(RETRY_STEP * attempt).await;
            }
        }
        Err(("http_failed", last))
    }

    pub(super) async fn close(&mut self) {}
}

/// Build a valid ASCII HTTP header value for `X-Demarc-Call-Id`: preserve the raw
/// `call_id` when it is non-empty printable ASCII (`0x20..=0x7e`), otherwise fall back to
/// `meta.safe_call_id()`.
fn sanitize_header_value(raw: &str, fallback: &str) -> HeaderValue {
    if !raw.is_empty() && raw.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        if let Ok(v) = HeaderValue::from_str(raw) {
            return v;
        }
    }
    HeaderValue::from_str(fallback).unwrap_or_else(|_| HeaderValue::from_static("unknown"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_header_value_keeps_valid_ascii_and_falls_back_on_invalid_bytes() {
        assert_eq!(
            sanitize_header_value("call-123@sip.local", "call-123_sip.local"),
            "call-123@sip.local"
        );
        assert_eq!(sanitize_header_value("bad\r\nid", "bad__id"), "bad__id");
        assert_eq!(
            sanitize_header_value("весь мир", "anon-fallback"),
            "anon-fallback"
        );
    }
}
