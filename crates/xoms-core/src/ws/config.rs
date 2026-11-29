//! WebSocket engine configuration, deterministic PRNG, and zero-`f64` exponential backoff.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::time::Duration;

use crate::error::WsError;
use crate::types::MdEntry;

/// Default maximum symbols bundled into a single `smd` subscription frame.
pub const DEFAULT_MAX_SYMBOLS_PER_BATCH: usize = 50;

/// Default initial reconnect backoff delay.
pub const DEFAULT_INITIAL_BACKOFF: Duration = Duration::from_millis(500);

/// Default maximum reconnect backoff delay.
pub const DEFAULT_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Default symmetric backoff jitter percentage (`±25%`).
pub const DEFAULT_JITTER_RATIO_PCT: u8 = 25;

/// Default WebSocket heartbeat ping interval when inbound traffic is idle.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);

/// Default idle timeout before forcing a reconnect.
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Default minimum connected duration that qualifies as a healthy session for resetting backoff.
pub const DEFAULT_HEALTHY_SESSION_THRESHOLD: Duration = Duration::from_secs(30);

/// Default deterministic jitter seed used by [`WsConfig::default`] in tests and Sans-I/O engines.
pub const DEFAULT_JITTER_SEED: u64 = 0x786F_6D73_7273_0003;

pub(crate) fn process_entropy_jitter_seed(now_utc_nanos: i128) -> u64 {
    let state = RandomState::new();
    state.hash_one(now_utc_nanos) ^ DEFAULT_JITTER_SEED
}

/// Deterministic SplitMix64 PRNG for reproducible backoff jitter in simulation and production.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    /// Creates a new [`DeterministicRng`] seeded with `seed`.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Advances internal state and returns the next pseudo-random `u64`.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_u128_bounded(&mut self, upper_exclusive: u128) -> u128 {
        if upper_exclusive <= 1 {
            return 0;
        }
        let hi = u128::from(self.next_u64());
        let lo = u128::from(self.next_u64());
        ((hi << 64) | lo) % upper_exclusive
    }
}

/// Exponential backoff + deterministic jitter policy for WebSocket reconnects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    /// Base delay for attempt `0`.
    pub initial_delay: Duration,
    /// Hard ceiling on computed backoff delays.
    pub max_delay: Duration,
    /// Symmetric jitter percentage in `0..=100`.
    pub jitter_ratio_pct: u8,
    /// Optional cap on reconnect attempts before transitioning to `Failed`.
    pub max_reconnect_attempts: Option<u32>,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            initial_delay: DEFAULT_INITIAL_BACKOFF,
            max_delay: DEFAULT_MAX_BACKOFF,
            jitter_ratio_pct: DEFAULT_JITTER_RATIO_PCT,
            max_reconnect_attempts: None,
        }
    }
}

impl BackoffPolicy {
    /// Validates backoff policy invariants.
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Config`] if `jitter_ratio_pct > 100` or `initial_delay > max_delay`.
    pub fn validate(&self) -> Result<(), WsError> {
        if self.jitter_ratio_pct > 100 {
            return Err(WsError::Config(format!(
                "jitter_ratio_pct must be <= 100, got {}",
                self.jitter_ratio_pct
            )));
        }
        if self.initial_delay > self.max_delay {
            return Err(WsError::Config(
                "initial_delay must not exceed max_delay".to_owned(),
            ));
        }
        Ok(())
    }

    /// Computes a deterministic, jittered backoff delay clamped to `[Duration::ZERO, self.max_delay]`.
    #[must_use]
    pub fn delay_for_attempt(&self, attempt: u32, rng: &mut DeterministicRng) -> Duration {
        let max_ns = self.max_delay.as_nanos();
        if max_ns == 0 {
            return Duration::ZERO;
        }

        let shift = attempt.min(30);
        let factor = 1u128 << shift;
        let base_ns = self
            .initial_delay
            .as_nanos()
            .saturating_mul(factor)
            .min(max_ns);

        let pct = u128::from(self.jitter_ratio_pct.min(100));
        let jitter_span = base_ns.saturating_mul(pct) / 100;
        let final_ns = if jitter_span == 0 {
            base_ns
        } else {
            let range = jitter_span.saturating_mul(2).saturating_add(1);
            let offset = rng.next_u128_bounded(range);
            base_ns
                .saturating_add(offset)
                .saturating_sub(jitter_span)
                .min(max_ns)
        };

        nanos_to_duration(final_ns)
    }
}

fn nanos_to_duration(ns: u128) -> Duration {
    let secs = u64::try_from(ns / 1_000_000_000).unwrap_or(u64::MAX);
    let subsec_nanos = (ns % 1_000_000_000) as u32;
    Duration::new(secs, subsec_nanos)
}

/// Configuration for the Stage 3 Sans-I/O WebSocket engine and async driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsConfig {
    /// Maximum products per outbound `smd` batch (prevents oversized subscription frames).
    pub max_symbols_per_batch: usize,
    /// Primary API `smd` level (`1..=5`).
    pub subscription_level: u8,
    /// Optional Primary API `smd` book depth (`>= 1` when `Some`).
    pub subscription_depth: Option<u8>,
    /// Optional custom `smd` entry codes for standard instruments (`None` uses [`crate::types::STANDARD_MD_ENTRIES`]).
    pub subscription_entries: Option<Vec<MdEntry>>,
    /// Interval after which `Tick` emits `SendPing` when no traffic or ping was sent recently.
    pub heartbeat_interval: Duration,
    /// Maximum silence duration before `Tick` closes the connection and schedules a reconnect.
    pub idle_timeout: Duration,
    /// Minimum connected duration before resetting the reconnect attempt counter on disconnect.
    pub healthy_session_threshold: Duration,
    /// Reconnect exponential backoff and jitter policy.
    pub backoff: BackoffPolicy,
    /// Deterministic PRNG seed for backoff jitter.
    pub jitter_seed: u64,
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            max_symbols_per_batch: DEFAULT_MAX_SYMBOLS_PER_BATCH,
            subscription_level: 1,
            subscription_depth: Some(1),
            subscription_entries: None,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            healthy_session_threshold: DEFAULT_HEALTHY_SESSION_THRESHOLD,
            backoff: BackoffPolicy::default(),
            jitter_seed: DEFAULT_JITTER_SEED,
        }
    }
}

impl WsConfig {
    /// Validates all WebSocket engine parameters.
    ///
    /// # Errors
    ///
    /// Returns [`WsError::Config`] if any field violates range or timing invariants.
    pub fn validate(&self) -> Result<(), WsError> {
        if self.max_symbols_per_batch == 0 {
            return Err(WsError::Config(
                "max_symbols_per_batch must be greater than zero".to_owned(),
            ));
        }
        if !(1..=5).contains(&self.subscription_level) {
            return Err(WsError::Config(format!(
                "subscription_level must be within 1..=5, got {}",
                self.subscription_level
            )));
        }
        if self.subscription_depth == Some(0) {
            return Err(WsError::Config(
                "subscription_depth must be greater than zero".to_owned(),
            ));
        }
        if self
            .subscription_entries
            .as_ref()
            .is_some_and(Vec::is_empty)
        {
            return Err(WsError::Config(
                "subscription_entries must not be empty when specified".to_owned(),
            ));
        }
        if self.heartbeat_interval.is_zero() {
            return Err(WsError::Config(
                "heartbeat_interval must be greater than zero".to_owned(),
            ));
        }
        if self.idle_timeout <= self.heartbeat_interval {
            return Err(WsError::Config(
                "idle_timeout must exceed heartbeat_interval".to_owned(),
            ));
        }
        self.backoff.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_deterministic_and_bounded_within_max_delay() {
        let policy = BackoffPolicy::default();
        let mut rng_a = DeterministicRng::new(42);
        let mut rng_b = DeterministicRng::new(42);

        for attempt in 0..16 {
            let da = policy.delay_for_attempt(attempt, &mut rng_a);
            let db = policy.delay_for_attempt(attempt, &mut rng_b);
            assert_eq!(da, db);
            assert!(da <= policy.max_delay);
        }
    }

    #[test]
    fn ws_config_validation_rejects_invalid_limits() {
        assert!(WsConfig::default().validate().is_ok());

        let zero_batch = WsConfig {
            max_symbols_per_batch: 0,
            ..WsConfig::default()
        };
        assert!(matches!(zero_batch.validate(), Err(WsError::Config(_))));

        let bad_level = WsConfig {
            subscription_level: 6,
            ..WsConfig::default()
        };
        assert!(matches!(bad_level.validate(), Err(WsError::Config(_))));

        let bad_depth = WsConfig {
            subscription_depth: Some(0),
            ..WsConfig::default()
        };
        assert!(matches!(bad_depth.validate(), Err(WsError::Config(_))));

        let bad_idle = WsConfig {
            heartbeat_interval: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(30),
            ..WsConfig::default()
        };
        assert!(matches!(bad_idle.validate(), Err(WsError::Config(_))));

        let bad_jitter = WsConfig {
            backoff: BackoffPolicy {
                jitter_ratio_pct: 101,
                ..BackoffPolicy::default()
            },
            ..WsConfig::default()
        };
        assert!(matches!(bad_jitter.validate(), Err(WsError::Config(_))));

        let empty_entries = WsConfig {
            subscription_entries: Some(Vec::new()),
            ..WsConfig::default()
        };
        assert!(matches!(empty_entries.validate(), Err(WsError::Config(_))));

        let custom_entries = WsConfig {
            subscription_entries: Some(vec![MdEntry::Bi, MdEntry::Of, MdEntry::La]),
            ..WsConfig::default()
        };
        assert!(custom_entries.validate().is_ok());
    }
}
