//! Deterministic clock abstraction for state machines, TTL checks, and retry logic.

use std::future::Future;
use std::pin::Pin;
#[cfg(any(test, feature = "testing"))]
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[cfg(any(test, feature = "testing"))]
use jiff::SignedDuration;
use jiff::Timestamp;

/// Source of UTC wall-clock and monotonic elapsed time.
pub trait Clock: Send + Sync {
    /// Returns the current UTC timestamp.
    fn now_utc(&self) -> Timestamp;

    /// Returns a monotonic elapsed duration suitable for TTL and backoff timing.
    fn now_monotonic(&self) -> Duration;
}

/// Production clock backed by the operating system's UTC and monotonic clocks.
#[derive(Debug, Clone)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    /// Creates a new [`SystemClock`] anchored at the current monotonic instant.
    #[must_use]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now_utc(&self) -> Timestamp {
        Timestamp::now()
    }

    fn now_monotonic(&self) -> Duration {
        self.origin.elapsed()
    }
}

#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, Copy)]
struct FakeClockState {
    utc: Timestamp,
    monotonic: Duration,
}

/// Thread-safe deterministic clock for offline unit tests.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
pub struct FakeClock {
    state: Mutex<FakeClockState>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeClock {
    /// Creates a new [`FakeClock`] initialized to `initial_utc` and monotonic `Duration::ZERO`.
    #[must_use]
    pub fn new(initial_utc: Timestamp) -> Self {
        Self {
            state: Mutex::new(FakeClockState {
                utc: initial_utc,
                monotonic: Duration::ZERO,
            }),
        }
    }

    /// Advances both UTC and monotonic readings by `delta`.
    ///
    /// # Panics
    ///
    /// Panics if `delta` exceeds `jiff::SignedDuration` or `jiff::Timestamp` bounds.
    pub fn advance(&self, delta: Duration) {
        let signed = SignedDuration::try_from(delta).expect("advance duration out of jiff range");
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.utc = state
            .utc
            .checked_add(signed)
            .expect("timestamp overflow in FakeClock::advance");
        state.monotonic += delta;
    }

    /// Replaces the current UTC timestamp without altering monotonic elapsed time.
    pub fn set_utc(&self, utc: Timestamp) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.utc = utc;
    }
}

#[cfg(any(test, feature = "testing"))]
impl Clock for FakeClock {
    fn now_utc(&self) -> Timestamp {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .utc
    }

    fn now_monotonic(&self) -> Duration {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .monotonic
    }
}

/// Boxed future returned by [`Sleeper::sleep`].
pub type SleepFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Async delay abstraction enabling deterministic retry and backoff tests without wall-clock sleeps.
pub trait Sleeper: Send + Sync {
    /// Suspends execution for `duration` (or advances synthetic time in tests).
    fn sleep<'a>(&'a self, duration: Duration) -> SleepFuture<'a>;
}

/// Production [`Sleeper`] backed by [`tokio::time::sleep`].
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioSleeper;

impl Sleeper for TokioSleeper {
    fn sleep<'a>(&'a self, duration: Duration) -> SleepFuture<'a> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Deterministic [`Sleeper`] for offline tests that advances a [`FakeClock`] when polled.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
pub struct FakeSleeper {
    clock: Arc<FakeClock>,
    recorded: Arc<Mutex<Vec<Duration>>>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeSleeper {
    /// Creates a [`FakeSleeper`] wired to `clock`.
    #[must_use]
    pub fn new(clock: Arc<FakeClock>) -> Self {
        Self {
            clock,
            recorded: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Returns all sleep durations requested so far in chronological order.
    #[must_use]
    pub fn recorded_sleeps(&self) -> Vec<Duration> {
        self.recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[cfg(any(test, feature = "testing"))]
struct FakeSleepFuture {
    clock: Arc<FakeClock>,
    recorded: Arc<Mutex<Vec<Duration>>>,
    duration: Duration,
    completed: bool,
}

#[cfg(any(test, feature = "testing"))]
impl Future for FakeSleepFuture {
    type Output = ();

    fn poll(
        mut self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        if !self.completed {
            self.completed = true;
            self.clock.advance(self.duration);
            self.recorded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(self.duration);
        }
        std::task::Poll::Ready(())
    }
}

#[cfg(any(test, feature = "testing"))]
impl Sleeper for FakeSleeper {
    fn sleep<'a>(&'a self, duration: Duration) -> SleepFuture<'a> {
        Box::pin(FakeSleepFuture {
            clock: Arc::clone(&self.clock),
            recorded: Arc::clone(&self.recorded),
            duration,
            completed: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn fake_clock_advances_utc_and_monotonic_deterministically() {
        let start: Timestamp = "2026-01-15T12:00:00Z".parse().unwrap();
        let clock = FakeClock::new(start);

        assert_eq!(clock.now_utc(), start);
        assert_eq!(clock.now_monotonic(), Duration::ZERO);

        clock.advance(Duration::from_secs(90));
        let expected_after: Timestamp = "2026-01-15T12:01:30Z".parse().unwrap();
        assert_eq!(clock.now_utc(), expected_after);
        assert_eq!(clock.now_monotonic(), Duration::from_secs(90));

        let updated: Timestamp = "2026-01-15T13:00:00Z".parse().unwrap();
        clock.set_utc(updated);
        assert_eq!(clock.now_utc(), updated);
        assert_eq!(clock.now_monotonic(), Duration::from_secs(90));
    }

    #[test]
    fn system_clock_is_monotonic() {
        let clock = SystemClock::default();
        let t1 = clock.now_monotonic();
        let t2 = clock.now_monotonic();
        assert!(t2 >= t1);
    }

    #[tokio::test]
    async fn fake_sleeper_advances_clock_and_records_durations() {
        let start: Timestamp = "2026-01-15T12:00:00Z".parse().unwrap();
        let clock = Arc::new(FakeClock::new(start));
        let sleeper = FakeSleeper::new(clock.clone());

        sleeper.sleep(Duration::from_millis(250)).await;
        sleeper.sleep(Duration::from_secs(3)).await;

        assert_eq!(clock.now_monotonic(), Duration::from_millis(3250));
        assert_eq!(
            sleeper.recorded_sleeps(),
            vec![Duration::from_millis(250), Duration::from_secs(3)]
        );
    }
}
