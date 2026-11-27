//! Coarse classification of downstream failures, so logs and (later) retry policy can
//! tell "this will keep failing until someone intervenes" from "try again in a moment".
//!
//! Classification walks the `anyhow` chain and downcasts to the error types the adapters
//! actually produce (`std::io::Error`, `reqwest::Error`, tungstenite's `Error`, hound's
//! `Error`, and the three typed errors below). It never parses message text.

use std::fmt;

use anyhow::Error;
use tokio_tungstenite::tungstenite;

/// What kind of failure this was. Few and stable: it is a log-throttle key and a metric
/// label candidate, so it must stay low-cardinality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    /// EACCES / EPERM: a permissions problem that only an operator fixes.
    IoPermission,
    /// ENOENT: e.g. the output directory does not exist.
    IoNotFound,
    /// ENOSPC / EDQUOT.
    DiskFull,
    /// The downstream answered 4xx (401, 403, 404, ...).
    Http4xx,
    /// The downstream answered 5xx.
    Http5xx,
    /// Could not reach the downstream: refused, reset, DNS, TLS, closed mid-stream.
    Connect,
    /// A deadline passed.
    Timeout,
    /// The vendor reported an error event on an open connection (OpenAI Realtime's
    /// `error` and `conversation.item.input_audio_transcription.failed` server events).
    /// Not an attempt failure: the connection stays up.
    VendorError,
    Other,
}

impl ErrorClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IoPermission => "io-permission",
            Self::IoNotFound => "io-not-found",
            Self::DiskFull => "disk-full",
            Self::Http4xx => "http-4xx",
            Self::Http5xx => "http-5xx",
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::VendorError => "vendor-error",
            Self::Other => "other",
        }
    }
}

impl fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A downstream HTTP response with a status that makes the attempt a failure.
#[derive(Debug)]
pub struct HttpStatusError {
    pub status: u16,
    pub what: String,
}

impl fmt::Display for HttpStatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} got {}", self.what, self.status)
    }
}
impl std::error::Error for HttpStatusError {}

/// A deadline we imposed ourselves expired.
#[derive(Debug)]
pub struct TimedOutError(pub String);

impl fmt::Display for TimedOutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for TimedOutError {}

/// An error event the vendor sent on an open connection, already rendered to one line.
/// It arrives as a protocol message, not as a failed I/O call, so it is wrapped in this
/// type to go through `classify` and `warn_throttled!` like any other failure.
#[derive(Debug)]
pub struct VendorApiError(pub String);

impl fmt::Display for VendorApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for VendorApiError {}

fn from_status(status: u16) -> ErrorClass {
    match status {
        400..=499 => ErrorClass::Http4xx,
        500..=599 => ErrorClass::Http5xx,
        _ => ErrorClass::Other,
    }
}

fn from_io(e: &std::io::Error) -> ErrorClass {
    use std::io::ErrorKind::*;
    match e.kind() {
        PermissionDenied => ErrorClass::IoPermission,
        NotFound => ErrorClass::IoNotFound,
        StorageFull | QuotaExceeded => ErrorClass::DiskFull,
        TimedOut => ErrorClass::Timeout,
        ConnectionRefused | ConnectionReset | ConnectionAborted | NotConnected | BrokenPipe
        | UnexpectedEof | AddrNotAvailable | HostUnreachable | NetworkUnreachable | NetworkDown => {
            ErrorClass::Connect
        }
        _ => ErrorClass::Other,
    }
}

/// Classify by the first recognised error in the chain, outermost first. Contexts added
/// with `.context(..)` do not hide the cause.
pub fn classify(err: &Error) -> ErrorClass {
    for cause in err.chain() {
        let class = if let Some(e) = cause.downcast_ref::<HttpStatusError>() {
            from_status(e.status)
        } else if cause.is::<TimedOutError>() {
            ErrorClass::Timeout
        } else if cause.is::<VendorApiError>() {
            ErrorClass::VendorError
        } else if let Some(e) = cause.downcast_ref::<std::io::Error>() {
            from_io(e)
        } else if let Some(e) = cause.downcast_ref::<hound::Error>() {
            // hound 3.5 links its io::Error only through the deprecated `cause()`, which
            // `chain()` does not follow, so a full disk mid-WAV would otherwise be `other`.
            match e {
                hound::Error::IoError(io) => from_io(io),
                _ => ErrorClass::Other,
            }
        } else if let Some(e) = cause.downcast_ref::<reqwest::Error>() {
            if e.is_timeout() {
                ErrorClass::Timeout
            } else if let Some(s) = e.status() {
                from_status(s.as_u16())
            } else if e.is_connect() || e.is_request() {
                ErrorClass::Connect
            } else {
                ErrorClass::Other
            }
        } else if let Some(e) = cause.downcast_ref::<tungstenite::Error>() {
            match e {
                tungstenite::Error::Http(resp) => from_status(resp.status().as_u16()),
                tungstenite::Error::Io(io) => from_io(io),
                tungstenite::Error::ConnectionClosed
                | tungstenite::Error::AlreadyClosed
                | tungstenite::Error::Tls(_) => ErrorClass::Connect,
                _ => ErrorClass::Other,
            }
        } else {
            continue;
        };
        if class != ErrorClass::Other {
            return class;
        }
    }
    ErrorClass::Other
}

/// If `err` is a WebSocket upgrade the downstream refused with a status that retrying
/// will not change, return that status: class `http-4xx`, except 408 (request timeout)
/// and 429 (rate limited), which are worth retrying. Bad credentials, a wrong path and
/// permission rejections are all in here. The adapter task backs off at `max_delay` and
/// counts lost frames as `downstream_rejected` while this holds.
pub fn permanent_rejection(err: &Error) -> Option<u16> {
    let status =
        err.chain()
            .find_map(|cause| match cause.downcast_ref::<tungstenite::Error>()? {
                tungstenite::Error::Http(resp) => Some(resp.status().as_u16()),
                _ => None,
            })?;
    (from_status(status) == ErrorClass::Http4xx && status != 408 && status != 429).then_some(status)
}

#[cfg(test)]
mod tests {
    use std::io::{Error as IoError, ErrorKind};

    use anyhow::{anyhow, Context};

    use super::*;

    fn io(kind: ErrorKind) -> Error {
        Error::new(IoError::from(kind))
    }

    #[test]
    fn io_errors_are_classified_by_kind() {
        assert_eq!(
            classify(&io(ErrorKind::PermissionDenied)),
            ErrorClass::IoPermission
        );
        assert_eq!(classify(&io(ErrorKind::NotFound)), ErrorClass::IoNotFound);
        assert_eq!(classify(&io(ErrorKind::StorageFull)), ErrorClass::DiskFull);
        assert_eq!(
            classify(&io(ErrorKind::ConnectionRefused)),
            ErrorClass::Connect
        );
        assert_eq!(classify(&io(ErrorKind::TimedOut)), ErrorClass::Timeout);
        assert_eq!(classify(&io(ErrorKind::InvalidData)), ErrorClass::Other);
    }

    #[test]
    fn context_layers_do_not_hide_the_cause() {
        let e = Result::<(), _>::Err(IoError::from(ErrorKind::PermissionDenied))
            .context("creating /var/rec/x.wav")
            .context("open")
            .unwrap_err();
        assert_eq!(classify(&e), ErrorClass::IoPermission);
    }

    #[test]
    fn an_io_error_inside_a_wav_write_error_is_still_classified() {
        let e = Result::<(), _>::Err(hound::Error::IoError(IoError::from(ErrorKind::StorageFull)))
            .context("writing WAV samples")
            .unwrap_err();
        assert_eq!(classify(&e), ErrorClass::DiskFull);
    }

    #[test]
    fn http_statuses_split_into_4xx_and_5xx() {
        let s = |status| {
            Error::new(HttpStatusError {
                status,
                what: "segment 1".into(),
            })
        };
        assert_eq!(classify(&s(401)), ErrorClass::Http4xx);
        assert_eq!(classify(&s(429)), ErrorClass::Http4xx);
        assert_eq!(classify(&s(503)), ErrorClass::Http5xx);
        assert_eq!(classify(&s(302)), ErrorClass::Other);
    }

    #[test]
    fn our_own_deadline_is_a_timeout() {
        let e = Error::new(TimedOutError("connect timed out after 5s".into()));
        assert_eq!(classify(&e), ErrorClass::Timeout);
    }

    #[test]
    fn websocket_handshake_rejection_uses_the_http_status() {
        let resp = tungstenite::http::Response::builder()
            .status(401)
            .body(None)
            .unwrap();
        let e = Error::new(tungstenite::Error::Http(Box::new(resp))).context("connecting");
        assert_eq!(classify(&e), ErrorClass::Http4xx);
        let e = Error::new(tungstenite::Error::ConnectionClosed);
        assert_eq!(classify(&e), ErrorClass::Connect);
    }

    #[test]
    fn an_error_event_the_vendor_sent_is_a_vendor_error() {
        let e = Error::new(VendorApiError("type=invalid_request_error".into()));
        assert_eq!(classify(&e), ErrorClass::VendorError);
        assert_eq!(ErrorClass::VendorError.as_str(), "vendor-error");
    }

    #[test]
    fn an_unrecognised_error_is_other() {
        assert_eq!(classify(&anyhow!("something odd")), ErrorClass::Other);
    }

    fn upgrade_refused(status: u16) -> Error {
        let resp = tungstenite::http::Response::builder()
            .status(status)
            .body(None)
            .unwrap();
        Error::new(tungstenite::Error::Http(Box::new(resp))).context("connecting")
    }

    #[test]
    fn an_upgrade_refused_with_4xx_is_permanent_except_408_and_429() {
        assert_eq!(permanent_rejection(&upgrade_refused(401)), Some(401));
        assert_eq!(permanent_rejection(&upgrade_refused(403)), Some(403));
        assert_eq!(permanent_rejection(&upgrade_refused(404)), Some(404));
        assert_eq!(permanent_rejection(&upgrade_refused(408)), None);
        assert_eq!(permanent_rejection(&upgrade_refused(429)), None);
        assert_eq!(permanent_rejection(&upgrade_refused(503)), None);
    }

    #[test]
    fn only_an_upgrade_refusal_counts_as_permanent() {
        let http = Error::new(HttpStatusError {
            status: 401,
            what: "segment 1".into(),
        });
        assert_eq!(permanent_rejection(&http), None);
        assert_eq!(permanent_rejection(&io(ErrorKind::PermissionDenied)), None);
        let closed = Error::new(tungstenite::Error::ConnectionClosed);
        assert_eq!(permanent_rejection(&closed), None);
    }

    #[test]
    fn class_names_are_stable_strings() {
        assert_eq!(ErrorClass::DiskFull.to_string(), "disk-full");
        assert_eq!(ErrorClass::Http5xx.as_str(), "http-5xx");
    }
}
