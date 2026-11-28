//! High-level async REST client with 401 refresh, bounded retries, and injectable sleeper.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use crate::clock::{Clock, FakeClock, SystemClock};
use crate::config::XomsConfig;
use crate::error::{ProtocolError, RestError};
use crate::rest::auth::AuthManager;
use crate::rest::catalog::{InstrumentCatalog, INSTRUMENTS_ALL_PATH, INSTRUMENTS_DETAILS_PATH};
use crate::rest::transport::{
    build_endpoint_url, HttpRequest, HttpTransport, HttpTransportError, ReqwestTransport,
};

/// Boxed future returned by [`Sleeper::sleep`].
pub type SleepFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Async delay abstraction enabling deterministic retry tests without wall-clock sleeps.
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

/// Deterministic [`Sleeper`] for offline tests that advances a [`FakeClock`] immediately.
#[derive(Debug)]
pub struct FakeSleeper {
    clock: Arc<FakeClock>,
    recorded: StdMutex<Vec<Duration>>,
}

impl FakeSleeper {
    /// Creates a [`FakeSleeper`] wired to `clock`.
    #[must_use]
    pub fn new(clock: Arc<FakeClock>) -> Self {
        Self {
            clock,
            recorded: StdMutex::new(Vec::new()),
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

impl Sleeper for FakeSleeper {
    fn sleep<'a>(&'a self, duration: Duration) -> SleepFuture<'a> {
        self.clock.advance(duration);
        self.recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(duration);
        Box::pin(async {})
    }
}

/// Exponential backoff policy for transient REST failures (`429`, `5xx`, transport errors).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Maximum number of retry attempts after the initial request.
    pub max_retries: u32,
    /// Initial backoff delay before the first retry.
    pub base_delay: Duration,
    /// Upper bound on any computed backoff or `Retry-After` sleep.
    pub max_delay: Duration,
}

impl RetryPolicy {
    /// Computes the delay for zero-based `attempt`, respecting `retry_after_secs` when given.
    #[must_use]
    pub fn delay_for_attempt(&self, attempt: u32, retry_after_secs: Option<u64>) -> Duration {
        if let Some(secs) = retry_after_secs {
            return Duration::from_secs(secs).min(self.max_delay);
        }
        let shift = attempt.min(16);
        let factor = 1u32 << shift;
        self.base_delay.saturating_mul(factor).min(self.max_delay)
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 2,
            base_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(5),
        }
    }
}

/// Asynchronous Primary / xOMS REST client for authentication and instrument catalogs.
#[derive(Clone)]
pub struct RestClient {
    config: XomsConfig,
    auth: Arc<AuthManager>,
    transport: Arc<dyn HttpTransport>,
    sleeper: Arc<dyn Sleeper>,
    retry_policy: RetryPolicy,
}

impl RestClient {
    /// Builds a production [`RestClient`] using `rustls` (`ReqwestTransport`), `SystemClock`,
    /// `TokioSleeper`, and [`RetryPolicy::default`].
    ///
    /// # Errors
    ///
    /// Returns [`HttpTransportError::ClientBuild`] if the `reqwest` client cannot initialize.
    pub fn new(config: XomsConfig) -> Result<Self, HttpTransportError> {
        let transport: Arc<dyn HttpTransport> = Arc::new(ReqwestTransport::new()?);
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
        let sleeper: Arc<dyn Sleeper> = Arc::new(TokioSleeper);
        Ok(Self::with_components(
            config,
            transport,
            clock,
            sleeper,
            RetryPolicy::default(),
        ))
    }

    /// Builds a [`RestClient`] with injected transport, clock, sleeper, and retry policy.
    #[must_use]
    pub fn with_components(
        config: XomsConfig,
        transport: Arc<dyn HttpTransport>,
        clock: Arc<dyn Clock>,
        sleeper: Arc<dyn Sleeper>,
        retry_policy: RetryPolicy,
    ) -> Self {
        let auth = Arc::new(AuthManager::new(config.clone(), transport.clone(), clock));
        Self {
            config,
            auth,
            transport,
            sleeper,
            retry_policy,
        }
    }

    /// Returns the shared [`AuthManager`].
    #[must_use]
    pub fn auth(&self) -> &Arc<AuthManager> {
        &self.auth
    }

    /// Returns the validated [`XomsConfig`].
    #[must_use]
    pub fn config(&self) -> &XomsConfig {
        &self.config
    }

    /// Performs an authenticated `GET` request returning raw JSON response bytes.
    ///
    /// Handles a single `401` token invalidation + refresh cycle and bounded retries on
    /// `429`, `5xx`, and transport failures.
    ///
    /// # Errors
    ///
    /// Returns [`RestError`] without leaking credentials, tokens, headers, or bodies.
    pub async fn get_json_bytes(&self, path: &str) -> Result<Vec<u8>, RestError> {
        let url = build_endpoint_url(self.config.api_url(), path)?;
        let mut auth_retried = false;
        let mut retry_attempt: u32 = 0;

        loop {
            let token = self.auth.get_token().await?;
            let request =
                HttpRequest::get(url.clone()).with_header("X-Auth-Token", token.expose_secret());

            match self.transport.send(request).await {
                Ok(response) => {
                    let status = response.status();
                    if (200..300).contains(&status) {
                        return Ok(response.body().to_vec());
                    }
                    if status == 401 {
                        if !auth_retried {
                            auth_retried = true;
                            self.auth.invalidate_if_matches(&token).await;
                            continue;
                        }
                        return Err(RestError::HttpStatus {
                            path: path.to_owned(),
                            status,
                        });
                    }
                    if status == 429 {
                        let retry_after_secs = response
                            .header("Retry-After")
                            .and_then(|v| v.trim().parse::<u64>().ok());
                        if retry_attempt < self.retry_policy.max_retries {
                            let delay = self
                                .retry_policy
                                .delay_for_attempt(retry_attempt, retry_after_secs);
                            retry_attempt += 1;
                            self.sleeper.sleep(delay).await;
                            continue;
                        }
                        return Err(RestError::RateLimited {
                            path: path.to_owned(),
                            retry_after_secs,
                        });
                    }
                    if (500..=599).contains(&status) {
                        if retry_attempt < self.retry_policy.max_retries {
                            let delay = self.retry_policy.delay_for_attempt(retry_attempt, None);
                            retry_attempt += 1;
                            self.sleeper.sleep(delay).await;
                            continue;
                        }
                        return Err(RestError::HttpStatus {
                            path: path.to_owned(),
                            status,
                        });
                    }
                    return Err(RestError::HttpStatus {
                        path: path.to_owned(),
                        status,
                    });
                }
                Err(_) => {
                    if retry_attempt < self.retry_policy.max_retries {
                        let delay = self.retry_policy.delay_for_attempt(retry_attempt, None);
                        retry_attempt += 1;
                        self.sleeper.sleep(delay).await;
                        continue;
                    }
                    return Err(RestError::RequestFailed {
                        path: path.to_owned(),
                    });
                }
            }
        }
    }

    /// Fetches and decodes `/rest/instruments/all`.
    ///
    /// # Errors
    ///
    /// Returns [`RestError`] on authentication, transport, HTTP status, or JSON/schema failures.
    pub async fn fetch_instruments_all(&self) -> Result<InstrumentCatalog, RestError> {
        self.fetch_catalog_path(INSTRUMENTS_ALL_PATH).await
    }

    /// Fetches and decodes `/rest/instruments/details`.
    ///
    /// # Errors
    ///
    /// Returns [`RestError`] on authentication, transport, HTTP status, or JSON/schema failures.
    pub async fn fetch_instruments_details(&self) -> Result<InstrumentCatalog, RestError> {
        self.fetch_catalog_path(INSTRUMENTS_DETAILS_PATH).await
    }

    /// Fetches `/rest/instruments/all` and falls back to `/rest/instruments/details` if empty.
    ///
    /// # Errors
    ///
    /// Returns [`RestError`] if fetching `/all` fails; if `/all` succeeds with zero instruments
    /// and `/details` fails, returns the empty `/all` catalog gracefully.
    pub async fn fetch_catalog(&self) -> Result<InstrumentCatalog, RestError> {
        let all = self.fetch_instruments_all().await?;
        if !all.is_empty() {
            return Ok(all);
        }
        if let Ok(details) = self.fetch_instruments_details().await {
            if !details.is_empty() {
                return Ok(details);
            }
        }
        Ok(all)
    }

    async fn fetch_catalog_path(&self, path: &str) -> Result<InstrumentCatalog, RestError> {
        let bytes = self.get_json_bytes(path).await?;
        InstrumentCatalog::parse_json_bytes(&bytes).map_err(|err| match err {
            ProtocolError::InvalidJson(reason) => RestError::InvalidJson {
                path: path.to_owned(),
                reason,
            },
            other => RestError::Protocol(other),
        })
    }
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("config", &self.config)
            .field("retry_policy", &self.retry_policy)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use jiff::Timestamp;

    use super::*;
    use crate::config::{Credentials, Environment};
    use crate::rest::transport::{HttpFuture, HttpResponse};

    struct ScriptedTransport {
        requests: StdMutex<Vec<HttpRequest>>,
        responses: StdMutex<VecDeque<Result<HttpResponse, HttpTransportError>>>,
    }

    impl ScriptedTransport {
        fn new(responses: Vec<Result<HttpResponse, HttpTransportError>>) -> Self {
            Self {
                requests: StdMutex::new(Vec::new()),
                responses: StdMutex::new(responses.into_iter().collect()),
            }
        }

        fn requests(&self) -> Vec<HttpRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl HttpTransport for ScriptedTransport {
        fn send<'a>(&'a self, request: HttpRequest) -> HttpFuture<'a> {
            self.requests.lock().unwrap().push(request);
            let next = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("ScriptedTransport ran out of responses");
            Box::pin(async move { next })
        }
    }

    fn synthetic_config() -> XomsConfig {
        let creds = Credentials::new("synth-rest-user", "synth-rest-pass!", None).unwrap();
        XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            creds,
        )
        .unwrap()
    }

    fn clock() -> Arc<FakeClock> {
        Arc::new(FakeClock::new(
            "2026-06-01T14:00:00Z".parse::<Timestamp>().unwrap(),
        ))
    }

    #[tokio::test]
    async fn fetches_all_and_handles_401_single_refresh() {
        let clk = clock();
        let sleeper = Arc::new(FakeSleeper::new(clk.clone()));
        let transport = Arc::new(ScriptedTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-1")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                401,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-2")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                Vec::<(String, String)>::new(),
                br#"{"instruments":[{"symbol":"SYNFUT/MAR26"}]}"#.to_vec(),
            )),
        ]));

        let client = RestClient::with_components(
            synthetic_config(),
            transport.clone(),
            clk,
            sleeper.clone(),
            RetryPolicy::default(),
        );

        let catalog = client.fetch_instruments_all().await.unwrap();
        assert!(catalog.contains("SYNFUT/MAR26"));
        assert!(sleeper.recorded_sleeps().is_empty());

        let reqs = transport.requests();
        assert_eq!(reqs.len(), 4);
        assert_eq!(reqs[1].header("X-Auth-Token"), Some("tok-1"));
        assert_eq!(reqs[3].header("X-Auth-Token"), Some("tok-2"));
    }

    #[tokio::test]
    async fn repeated_401_fails_cleanly_after_single_refresh() {
        let clk = clock();
        let sleeper = Arc::new(FakeSleeper::new(clk.clone()));
        let transport = Arc::new(ScriptedTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-1")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                401,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-2")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                401,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
        ]));

        let client = RestClient::with_components(
            synthetic_config(),
            transport.clone(),
            clk,
            sleeper.clone(),
            RetryPolicy::default(),
        );

        let err = client.fetch_instruments_all().await.unwrap_err();
        assert_eq!(
            err,
            RestError::HttpStatus {
                path: INSTRUMENTS_ALL_PATH.to_owned(),
                status: 401
            }
        );
        assert!(sleeper.recorded_sleeps().is_empty());
        assert_eq!(transport.requests().len(), 4);
    }

    #[tokio::test]
    async fn retries_429_and_503_with_backoff_and_reauths_if_ttl_expires_during_sleep() {
        let clk = clock();
        let sleeper = Arc::new(FakeSleeper::new(clk.clone()));
        let transport = Arc::new(ScriptedTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-initial")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(429, [("Retry-After", "2")], Vec::new())),
            Ok(HttpResponse::new(
                503,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            // At this point 2s + 3000s > 50m TTL? Let's use RetryPolicy with 3001s max/base so 2nd sleep expires 50m!
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-refreshed")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                Vec::<(String, String)>::new(),
                br#"[{"symbol":"MERV - XMEV - SYNA - 24hs"}]"#.to_vec(),
            )),
        ]));

        let policy = RetryPolicy {
            max_retries: 2,
            base_delay: Duration::from_secs(1500),
            max_delay: Duration::from_secs(3600),
        };
        let client = RestClient::with_components(
            synthetic_config(),
            transport.clone(),
            clk,
            sleeper.clone(),
            policy,
        );

        let catalog = client.fetch_instruments_details().await.unwrap();
        assert!(catalog.contains("MERV - XMEV - SYNA - 24hs"));
        assert_eq!(
            sleeper.recorded_sleeps(),
            vec![Duration::from_secs(2), Duration::from_secs(3000)]
        );

        let reqs = transport.requests();
        assert_eq!(reqs[1].header("X-Auth-Token"), Some("tok-initial"));
        assert_eq!(reqs[2].header("X-Auth-Token"), Some("tok-initial"));
        assert_eq!(reqs[4].header("X-Auth-Token"), Some("tok-refreshed"));
    }

    #[tokio::test]
    async fn non_retryable_404_fails_immediately_and_exhausted_429_returns_rate_limited() {
        let clk = clock();
        let sleeper = Arc::new(FakeSleeper::new(clk.clone()));
        let transport = Arc::new(ScriptedTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-1")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                404,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            Ok(HttpResponse::new(429, [("Retry-After", "9")], Vec::new())),
            Ok(HttpResponse::new(429, [("Retry-After", "9")], Vec::new())),
        ]));

        let policy = RetryPolicy {
            max_retries: 1,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(5),
        };
        let client = RestClient::with_components(
            synthetic_config(),
            transport,
            clk,
            sleeper.clone(),
            policy,
        );

        let err_404 = client.fetch_instruments_all().await.unwrap_err();
        assert_eq!(
            err_404,
            RestError::HttpStatus {
                path: INSTRUMENTS_ALL_PATH.to_owned(),
                status: 404
            }
        );
        assert!(sleeper.recorded_sleeps().is_empty());

        let err_429 = client.fetch_instruments_all().await.unwrap_err();
        assert_eq!(
            err_429,
            RestError::RateLimited {
                path: INSTRUMENTS_ALL_PATH.to_owned(),
                retry_after_secs: Some(9)
            }
        );
        assert_eq!(sleeper.recorded_sleeps(), vec![Duration::from_secs(5)]);

        let rendered = format!("{client:?} | {err_404:?} | {err_429}");
        assert!(!rendered.contains("synth-rest-user"));
        assert!(!rendered.contains("synth-rest-pass!"));
        assert!(!rendered.contains("tok-1"));
    }

    #[tokio::test]
    async fn fetch_catalog_falls_back_to_details_when_all_is_empty() {
        let clk = clock();
        let sleeper = Arc::new(FakeSleeper::new(clk.clone()));
        let transport = Arc::new(ScriptedTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-1")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                Vec::<(String, String)>::new(),
                br#"{"instruments":[]}"#.to_vec(),
            )),
            Ok(HttpResponse::new(
                200,
                Vec::<(String, String)>::new(),
                br#"{"instruments":[{"symbol":"SYNFUT/DEC26"}]}"#.to_vec(),
            )),
        ]));

        let client = RestClient::with_components(
            synthetic_config(),
            transport,
            clk,
            sleeper,
            RetryPolicy::default(),
        );
        let catalog = client.fetch_catalog().await.unwrap();
        assert!(catalog.contains("SYNFUT/DEC26"));
    }
}
