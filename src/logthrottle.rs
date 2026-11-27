//! Process-wide throttle for adapter failure logs, keyed by (adapter, error class).
//!
//! Why: a permanent fault (missing output dir, 401, full disk) fails every attempt of every
//! session until it is fixed. One `warn` per attempt per session is a log flood that buries
//! everything else. Here the first occurrence per key logs in full (with its `call_id`);
//! further occurrences inside the window are only counted, and the first occurrence after
//! the window logs in full again carrying `suppressed = N` for the window just ended.
//!
//! A count still pending when failures stop is printed by [`flush_expired`], which every
//! adapter task calls when it ends: the first adapter to finish after the window has
//! passed reports it. Limits, stated plainly: if no adapter task ends after failures stop
//! (traffic stopped too, or the process exits first), that final count is never printed;
//! and per-call detail is lost for suppressed attempts. The keys are bounded
//! (adapters x classes), so the table stays small without eviction.
//! Frame-drop warnings are a separate matter and are not throttled here.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use crate::errclass::ErrorClass;

/// Default window between full log lines for one (adapter, class).
pub const WINDOW: Duration = Duration::from_secs(30);

/// What to do with one failure.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Log in full; `suppressed` earlier occurrences were swallowed during the
    /// `since` that elapsed between the previous full line and this one (0 when this is
    /// the first, or nothing was swallowed).
    Log { suppressed: u64, since: Duration },
    /// Already logged this window; only counted.
    Suppress,
}

struct Slot {
    window_start: Instant,
    suppressed: u64,
}

pub struct LogThrottle {
    window: Duration,
    slots: Mutex<HashMap<(&'static str, ErrorClass), Slot>>,
}

impl LogThrottle {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            slots: Mutex::new(HashMap::new()),
        }
    }

    pub fn window(&self) -> Duration {
        self.window
    }

    pub fn check(&self, adapter: &'static str, class: ErrorClass, now: Instant) -> Verdict {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        match slots.get_mut(&(adapter, class)) {
            None => {
                slots.insert(
                    (adapter, class),
                    Slot {
                        window_start: now,
                        suppressed: 0,
                    },
                );
                Verdict::Log {
                    suppressed: 0,
                    since: Duration::ZERO,
                }
            }
            Some(slot) if now.saturating_duration_since(slot.window_start) >= self.window => {
                let suppressed = std::mem::take(&mut slot.suppressed);
                let since = now.saturating_duration_since(slot.window_start);
                slot.window_start = now;
                Verdict::Log { suppressed, since }
            }
            Some(slot) => {
                slot.suppressed += 1;
                Verdict::Suppress
            }
        }
    }

    /// Remove every key whose window has passed, returning those that still hold a
    /// suppressed count so the caller can print it. A removed key's next failure logs in
    /// full as a first occurrence. The lock is released before the caller logs.
    pub fn take_expired(&self, now: Instant) -> Vec<Expired> {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        let mut out = Vec::new();
        slots.retain(|&(adapter, class), slot| {
            let since = now.saturating_duration_since(slot.window_start);
            if since < self.window {
                return true;
            }
            if slot.suppressed > 0 {
                out.push(Expired {
                    adapter,
                    class,
                    suppressed: slot.suppressed,
                    since,
                });
            }
            false
        });
        out
    }
}

/// A suppressed count whose window ended with no further failure to carry it.
#[derive(Debug, PartialEq, Eq)]
pub struct Expired {
    pub adapter: &'static str,
    pub class: ErrorClass,
    pub suppressed: u64,
    pub since: Duration,
}

/// Print the suppressed counts of windows that have passed with no later failure to carry
/// them. Process-wide, so the line has no `call_id`: the count spans many calls.
pub fn flush_expired() {
    for e in global().take_expired(Instant::now()) {
        tracing::warn!(
            adapter = e.adapter,
            class = %e.class,
            suppressed = e.suppressed,
            suppressed_over_s = e.since.as_secs(),
            "{} more {} failures with class {} were suppressed over the previous {}s",
            e.suppressed,
            e.adapter,
            e.class,
            e.since.as_secs()
        );
    }
}

static GLOBAL: LazyLock<LogThrottle> = LazyLock::new(|| LogThrottle::new(WINDOW));

pub fn global() -> &'static LogThrottle {
    &GLOBAL
}

/// Log an adapter failure at `warn`, throttled per (adapter, class) process-wide.
/// `$msg` is the per-attempt message; extra `field = value` pairs (always `call_id` where
/// there is one) follow it. Every failure, logged or suppressed, is counted in
/// `demarc_downstream_errors_total{adapter,class}`, so throttling hides nothing from metrics.
#[macro_export]
macro_rules! warn_throttled {
    ($adapter:expr, $err:expr, $msg:literal $(, $($field:tt)+)?) => {{
        let __class = $crate::errclass::classify($err);
        ::metrics::counter!(
            "demarc_downstream_errors_total",
            "adapter" => $adapter,
            "class" => __class.as_str()
        )
        .increment(1);
        let __throttle = $crate::logthrottle::global();
        match __throttle.check($adapter, __class, ::std::time::Instant::now()) {
            $crate::logthrottle::Verdict::Log { suppressed: 0, .. } => {
                ::tracing::warn!(adapter = $adapter, class = %__class, error = %$err, $($($field)+,)? $msg);
            }
            $crate::logthrottle::Verdict::Log { suppressed, since } => {
                let __since_s = since.as_secs();
                ::tracing::warn!(
                    adapter = $adapter, class = %__class, error = %$err,
                    suppressed, suppressed_over_s = __since_s,
                    $($($field)+,)?
                    "{}: {} more {} failures with class {} were suppressed over the previous {}s",
                    $msg, suppressed, $adapter, __class, __since_s
                );
            }
            $crate::logthrottle::Verdict::Suppress => {}
        }
    }};
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: Duration = Duration::from_secs(10);
    const FIRST: Verdict = Verdict::Log {
        suppressed: 0,
        since: Duration::ZERO,
    };

    #[test]
    fn first_occurrence_logs_and_repeats_inside_the_window_are_suppressed() {
        let t = LogThrottle::new(W);
        let t0 = Instant::now();
        assert_eq!(t.check("file", ErrorClass::IoNotFound, t0), FIRST);
        for i in 1..5 {
            let at = t0 + Duration::from_secs(i);
            assert_eq!(
                t.check("file", ErrorClass::IoNotFound, at),
                Verdict::Suppress
            );
        }
    }

    #[test]
    fn first_occurrence_after_the_window_reports_how_many_were_swallowed() {
        let t = LogThrottle::new(W);
        let t0 = Instant::now();
        t.check("file", ErrorClass::DiskFull, t0);
        for _ in 0..3 {
            t.check("file", ErrorClass::DiskFull, t0 + Duration::from_secs(1));
        }
        assert_eq!(
            t.check("file", ErrorClass::DiskFull, t0 + W),
            Verdict::Log {
                suppressed: 3,
                since: W
            }
        );
        // the new window starts clean
        assert_eq!(
            t.check(
                "file",
                ErrorClass::DiskFull,
                t0 + W + Duration::from_secs(1)
            ),
            Verdict::Suppress
        );
        assert_eq!(
            t.check("file", ErrorClass::DiskFull, t0 + W + W),
            Verdict::Log {
                suppressed: 1,
                since: W
            }
        );
    }

    #[test]
    fn adapters_and_classes_are_throttled_independently() {
        let t = LogThrottle::new(W);
        let t0 = Instant::now();
        assert_eq!(t.check("file", ErrorClass::Other, t0), FIRST);
        assert_eq!(t.check("segment", ErrorClass::Other, t0), FIRST);
        assert_eq!(t.check("file", ErrorClass::Timeout, t0), FIRST);
        assert_eq!(t.check("file", ErrorClass::Other, t0), Verdict::Suppress);
    }

    #[test]
    fn a_late_summary_reports_the_real_span_not_the_window() {
        let t = LogThrottle::new(W);
        let t0 = Instant::now();
        t.check("segment", ErrorClass::Http4xx, t0);
        t.check("segment", ErrorClass::Http4xx, t0 + Duration::from_secs(1));
        assert_eq!(
            t.check("segment", ErrorClass::Http4xx, t0 + 5 * W),
            Verdict::Log {
                suppressed: 1,
                since: 5 * W
            }
        );
    }

    #[test]
    fn a_tally_left_when_failures_stop_is_handed_out_once_the_window_passes() {
        let t = LogThrottle::new(W);
        let t0 = Instant::now();
        t.check("file", ErrorClass::IoNotFound, t0);
        t.check("file", ErrorClass::IoNotFound, t0 + Duration::from_secs(1));
        t.check("file", ErrorClass::IoNotFound, t0 + Duration::from_secs(2));
        // a key that logged once and was never suppressed has nothing to report
        t.check("segment", ErrorClass::Http5xx, t0);

        // still inside the window: nothing is handed out, the count keeps accruing
        assert_eq!(t.take_expired(t0 + Duration::from_secs(3)), vec![]);
        assert_eq!(
            t.take_expired(t0 + W),
            vec![Expired {
                adapter: "file",
                class: ErrorClass::IoNotFound,
                suppressed: 2,
                since: W,
            }]
        );
        // handed out once, and the next failure starts afresh with a full line
        assert_eq!(t.take_expired(t0 + 2 * W), vec![]);
        assert_eq!(t.check("file", ErrorClass::IoNotFound, t0 + 2 * W), FIRST);
    }
}
