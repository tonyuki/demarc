//! Exponential backoff with jitter for downstream reconnects. Jitter is not optional in
//! practice: a vendor restart makes every session reconnect at once, and identical
//! schedules keep them synchronized — the thundering herd re-forms on every retry.

use std::time::Duration;

use crate::config::ReconnectCfg;

pub struct Backoff {
    cfg: ReconnectCfg,
    current: Duration,
    rng: XorShift,
}

impl Backoff {
    /// `Config::validate` already rejects a nonsensical `ReconnectCfg`; the clamping here
    /// is the one place a directly-constructed `Backoff` is kept from panicking in
    /// `Duration` arithmetic, so `next_delay` can stay simple.
    pub fn new(mut cfg: ReconnectCfg, seed: u64) -> Self {
        if !cfg.multiplier.is_finite() || cfg.multiplier < 1.0 {
            cfg.multiplier = 1.0;
        }
        cfg.jitter = if cfg.jitter.is_nan() { 0.0 } else { cfg.jitter.clamp(0.0, 1.0) };
        cfg.max = cfg.max.max(cfg.initial);
        let current = cfg.initial;
        Self {
            cfg,
            current,
            rng: XorShift::new(seed),
        }
    }

    /// The next delay to sleep before retrying. Grows by `multiplier` up to `max`, with
    /// ±`jitter` fraction applied on top; the jittered delay never exceeds `max`.
    pub fn next_delay(&mut self) -> Duration {
        let base = self.current.as_secs_f64();
        let max = self.cfg.max.as_secs_f64();
        self.current = Duration::from_secs_f64((base * self.cfg.multiplier).min(max));

        // unit_random in [0,1) → factor in [1-j, 1+j)
        let factor = 1.0 + self.cfg.jitter * (2.0 * self.rng.unit() - 1.0);
        Duration::from_secs_f64((base * factor).min(max))
    }

    /// The ceiling on any delay; used directly for failures that retrying faster can't fix.
    pub fn max_delay(&self) -> Duration {
        self.cfg.max
    }

    /// A uniformly random point in `[d/2, d]`: spreads out sessions that would otherwise
    /// wake together, without making any of them wait longer than `d`.
    pub fn scatter(&mut self, d: Duration) -> Duration {
        d.mul_f64(0.5 + 0.5 * self.rng.unit())
    }

    /// Call once a connection has proven healthy (not merely opened) so the next failure starts from `initial` again.
    pub fn reset(&mut self) {
        self.current = self.cfg.initial;
    }
}

struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        // 0 is xorshift's fixed point; nudge it.
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    /// Uniform-ish in [0, 1).
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(jitter: f64) -> ReconnectCfg {
        ReconnectCfg {
            initial: Duration::from_millis(100),
            max: Duration::from_secs(2),
            multiplier: 2.0,
            jitter,
        }
    }

    #[test]
    fn grows_exponentially_and_caps_at_max() {
        let mut b = Backoff::new(cfg(0.0), 42);
        let delays: Vec<u128> = (0..6).map(|_| b.next_delay().as_millis()).collect();
        assert_eq!(delays, vec![100, 200, 400, 800, 1600, 2000]);
        // stays capped
        assert_eq!(b.next_delay().as_millis(), 2000);
    }

    #[test]
    fn reset_returns_to_initial() {
        let mut b = Backoff::new(cfg(0.0), 42);
        b.next_delay();
        b.next_delay();
        b.reset();
        assert_eq!(b.next_delay().as_millis(), 100);
    }

    #[test]
    fn jitter_stays_within_bounds() {
        let mut b = Backoff::new(cfg(0.2), 12345);
        for _ in 0..100 {
            let d = b.next_delay().as_secs_f64();
            b.reset(); // keep the base at `initial` so bounds are constant
            assert!(
                (0.08..=0.12).contains(&d),
                "delay {d} outside ±20% of 100ms"
            );
        }
    }

    #[test]
    fn jittered_delay_never_exceeds_max() {
        // Already at `max`, so any upward jitter would overshoot without the clamp.
        let mut b = Backoff::new(
            ReconnectCfg {
                initial: Duration::from_secs(1),
                max: Duration::from_secs(1),
                multiplier: 2.0,
                jitter: 0.5,
            },
            7,
        );
        let delays: Vec<Duration> = (0..200).map(|_| b.next_delay()).collect();
        assert!(delays.iter().all(|d| *d <= Duration::from_secs(1)));
        // ...and the jitter still spreads delays below it.
        assert!(delays.iter().any(|d| *d < Duration::from_millis(900)));
    }

    #[test]
    fn nonsense_settings_are_sanitized_not_fatal() {
        let mut b = Backoff::new(
            ReconnectCfg {
                initial: Duration::from_millis(100),
                max: Duration::from_millis(10), // below initial
                multiplier: f64::NAN,
                jitter: 7.0,
            },
            1,
        );
        for _ in 0..50 {
            let d = b.next_delay();
            assert!(d <= Duration::from_millis(100), "delay {d:?} exceeds max");
        }
    }

    #[test]
    fn different_seeds_decorrelate() {
        let mut a = Backoff::new(cfg(0.5), 1);
        let mut b = Backoff::new(cfg(0.5), 2);
        let seq_a: Vec<Duration> = (0..5).map(|_| a.next_delay()).collect();
        let seq_b: Vec<Duration> = (0..5).map(|_| b.next_delay()).collect();
        assert_ne!(
            seq_a, seq_b,
            "two sessions must not share a reconnect schedule"
        );
    }
}
