//! A process-wide circuit breaker per configured downstream. Backoff is per session, so
//! when a vendor is clearly down every one of thousands of sessions still has to find
//! that out for itself, and each keeps probing on its own schedule. The breaker is the
//! shared memory: after `threshold` consecutive failures anywhere in the process,
//! sessions stop dialing and wait out a cooldown; when it ends exactly one session is let
//! through as a probe, and the rest keep waiting until that probe settles it.
//!
//! "Failure" is an `open` that fails, or a connection that dies before it has proven
//! itself healthy (see `HEALTHY_AFTER` in `mod.rs`). "Success" is a connection that
//! reached that healthy mark. Merely opening is not success: a vendor that accepts the
//! upgrade and then hangs up would otherwise keep the breaker closed forever.
//!
//! The probe is a `Probe` guard, not a flag. A probing session can end, or be aborted at
//! the drain deadline, before its attempt reports anything; dropping the guard then
//! releases the slot, so a vanished probe can neither wedge the breaker nor have some
//! other session's late failure blamed on it.
//!
//! Frames are not held here. While the breaker is open the session's queue fills and its
//! overflow policy decides what is lost, exactly as with any other outage.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// Consecutive failures, across all sessions of one downstream, that open the breaker.
/// Five is enough that one session's bad luck cannot trip it and small enough that an
/// outage is noticed within the first few sessions. Not tuned against production data.
pub const DEFAULT_THRESHOLD: u32 = 5;
/// First cooldown after the breaker opens.
pub const DEFAULT_COOLDOWN: Duration = Duration::from_secs(5);
/// Cooldown doubles each time a probe fails, up to this.
pub const DEFAULT_MAX_COOLDOWN: Duration = Duration::from_secs(60);

pub struct Breaker {
    threshold: u32,
    initial: Duration,
    max: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    consecutive_failures: u32,
    /// `Some` while open or half-open: no attempt is admitted before this instant.
    open_until: Option<Instant>,
    cooldown: Duration,
    /// The outstanding probe, if one has been let through and has not yet reported.
    probe: Option<u64>,
    /// Ids for `Probe`s, so a superseded probe's report or drop is recognised as stale.
    next_probe: u64,
}

/// The right to be the one session testing an open breaker. Report the outcome with
/// `failed`, or let `Breaker::record_success` close the breaker; dropping it unreported
/// frees the slot for the next session once the cooldown ends.
pub struct Probe {
    breaker: Arc<Breaker>,
    id: u64,
}

impl Probe {
    /// The probe's attempt failed: re-open for twice as long. Returns true if this was
    /// still the current probe (so the caller logs the re-open once).
    pub fn failed(self) -> bool {
        let mut s = self.breaker.lock();
        if s.probe != Some(self.id) {
            // Superseded by a later probe, or the breaker has closed since.
            return false;
        }
        s.probe = None;
        s.cooldown = (s.cooldown * 2).min(self.breaker.max);
        s.open_until = Some(Instant::now() + s.cooldown);
        true
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        let mut s = self.breaker.lock();
        if s.probe == Some(self.id) {
            s.probe = None;
        }
    }
}

impl Breaker {
    pub fn new(threshold: u32, initial: Duration, max: Duration) -> Self {
        Self {
            threshold: threshold.max(1),
            initial,
            max: max.max(initial),
            state: Mutex::new(State::default()),
        }
    }

    /// The breaker shared by every session using the adapter configured at position
    /// `idx`. Keyed by the configured adapter, not just the URL, so that two adapters on
    /// the same endpoint with different credentials or parameters (say, two Deepgram
    /// models) don't trip each other. `target` is the configured URL, before any
    /// per-call parameters; it keeps separate `Server`s in one process (the tests) apart.
    /// Entries live for the process: the key set is fixed by the config, so it cannot
    /// grow at run time. Nothing in the key is logged.
    pub fn shared(idx: usize, kind: &'static str, target: &str) -> Arc<Breaker> {
        type Registry = Mutex<HashMap<(usize, &'static str, String), Arc<Breaker>>>;
        static REGISTRY: OnceLock<Registry> = OnceLock::new();
        REGISTRY
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((idx, kind, target.to_string()))
            .or_insert_with(|| {
                Arc::new(Breaker::new(
                    DEFAULT_THRESHOLD,
                    DEFAULT_COOLDOWN,
                    DEFAULT_MAX_COOLDOWN,
                ))
            })
            .clone()
    }

    /// The state is a few integers, each update a single step, so a panic elsewhere
    /// while it was held leaves nothing half-written; don't let poison spread.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `Ok(None)` to dial normally; `Ok(Some(probe))` to dial as the probe; `Err(wait)` to
    /// hold off that long. When the cooldown has elapsed the first caller is the probe
    /// and the breaker re-arms for a full cooldown, so everyone else keeps waiting (and a
    /// probe that hangs past that cooldown is superseded by the next one).
    pub fn admit(self: &Arc<Self>) -> Result<Option<Probe>, Duration> {
        let mut s = self.lock();
        let Some(until) = s.open_until else {
            return Ok(None);
        };
        let now = Instant::now();
        if now < until {
            return Err(until - now);
        }
        let id = s.next_probe;
        s.next_probe += 1;
        s.probe = Some(id);
        s.open_until = Some(now + s.cooldown);
        Ok(Some(Probe {
            breaker: self.clone(),
            id,
        }))
    }

    /// A failure from a session that is not the probe. Returns true if it opened the
    /// breaker, so the caller can log the transition once rather than once per session.
    pub fn record_failure(&self) -> bool {
        let mut s = self.lock();
        if s.open_until.is_some() {
            // Already open: a late report from an attempt that started before it opened.
            // Only the probe's outcome moves an open breaker.
            return false;
        }
        s.consecutive_failures += 1;
        if s.consecutive_failures >= self.threshold {
            s.cooldown = self.initial;
            s.open_until = Some(Instant::now() + s.cooldown);
            return true;
        }
        false
    }

    /// A connection proved healthy. Returns true if that closed an open breaker.
    pub fn record_success(&self) -> bool {
        let mut s = self.lock();
        let was_open = s.open_until.is_some();
        let next_probe = s.next_probe;
        *s = State {
            next_probe,
            ..State::default()
        };
        was_open
    }

    pub fn is_open(&self) -> bool {
        self.lock().open_until.is_some()
    }

    /// Whether a probe is outstanding.
    #[cfg(test)]
    pub fn probing(&self) -> bool {
        self.lock().probe.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Paused time: the clock only moves when the test sleeps, so the cooldown arithmetic
    // is exact however loaded the machine is.

    fn breaker() -> Arc<Breaker> {
        Arc::new(Breaker::new(
            3,
            Duration::from_millis(100),
            Duration::from_millis(400),
        ))
    }

    fn trip(b: &Breaker) {
        for _ in 0..3 {
            b.record_failure();
        }
        assert!(b.is_open());
    }

    #[tokio::test(start_paused = true)]
    async fn opens_after_the_threshold_and_admits_one_probe_per_cooldown() {
        let b = breaker();
        assert!(!b.record_failure());
        assert!(!b.record_failure());
        assert!(
            matches!(b.admit(), Ok(None)),
            "still closed below the threshold"
        );
        assert!(b.record_failure(), "third failure opens it");
        assert_eq!(b.admit().err(), Some(Duration::from_millis(100)));

        tokio::time::sleep(Duration::from_millis(100)).await;
        let probe = b.admit();
        assert!(
            matches!(probe, Ok(Some(_))),
            "first caller after the cooldown is the probe"
        );
        assert!(b.admit().is_err(), "everyone else keeps waiting");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_probe_doubles_the_cooldown_up_to_the_cap() {
        let b = breaker();
        trip(&b);
        let mut cooldown = Duration::from_millis(100);
        for expected in [200, 400, 400] {
            tokio::time::sleep(cooldown).await;
            let probe = b.admit().unwrap().expect("probe");
            assert!(probe.failed(), "the current probe re-opens it");
            cooldown = b.admit().err().expect("re-opened");
            assert_eq!(cooldown, Duration::from_millis(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn success_closes_it_and_clears_the_failure_count() {
        let b = breaker();
        trip(&b);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _probe = b.admit().unwrap().expect("probe");
        assert!(b.record_success());
        assert!(!b.is_open());
        assert!(!b.record_failure(), "count restarted from zero");
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_dropped_without_reporting_frees_the_slot_for_the_next_session() {
        let b = breaker();
        trip(&b);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let probe = b.admit().unwrap().expect("probe");
        // The probing session ends, or is aborted at the drain deadline, mid-attempt.
        drop(probe);
        assert!(!b.probing(), "dropping the guard releases the slot");
        assert!(b.admit().is_err(), "the rest still wait out the cooldown");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(matches!(b.admit(), Ok(Some(_))), "a new probe goes through");
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_failure_from_another_session_is_not_blamed_on_the_probe() {
        let b = breaker();
        trip(&b);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let probe = b.admit().unwrap().expect("probe");
        assert!(
            !b.record_failure(),
            "a non-probe failure doesn't move an open breaker"
        );
        assert_eq!(
            b.admit().err(),
            Some(Duration::from_millis(100)),
            "cooldown not doubled"
        );
        drop(probe);
    }

    #[tokio::test(start_paused = true)]
    async fn a_superseded_probe_reporting_late_does_not_reopen_it() {
        let b = breaker();
        trip(&b);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let slow = b.admit().unwrap().expect("first probe");
        // Its attempt outlasts the cooldown, so a second probe is let through.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let second = b.admit().unwrap().expect("second probe");
        assert!(!slow.failed(), "stale: the second probe owns the slot");
        assert_eq!(b.admit().err(), Some(Duration::from_millis(100)));
        assert!(second.failed());
    }
}
