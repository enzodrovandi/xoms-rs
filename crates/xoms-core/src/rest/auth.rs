//! Authentication token lifecycle (`/auth/getToken`) with monotonic TTL caching.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::clock::Clock;
use crate::config::{AuthToken, XomsConfig};
use crate::error::AuthError;
use crate::rest::transport::{build_endpoint_url, HttpRequest, HttpTransport};

/// Primary / xOMS REST authentication path returning `X-Auth-Token`.
pub const AUTH_TOKEN_PATH: &str = "/auth/getToken";

/// Default token cache lifetime (50 minutes).
pub const DEFAULT_TOKEN_TTL: Duration = Duration::from_secs(50 * 60);

#[derive(Clone)]
struct CachedToken {
    token: AuthToken,
    issued_at: Duration,
    ttl: Duration,
}

impl CachedToken {
    fn is_valid(&self, now_monotonic: Duration) -> bool {
        now_monotonic
            .checked_sub(self.issued_at)
            .is_some_and(|elapsed| elapsed < self.ttl)
    }
}

/// Pure in-memory token cache keyed on monotonic [`Clock`] readings.
#[derive(Default)]
pub struct TokenCache {
    entry: Option<CachedToken>,
}

impl TokenCache {
    /// Creates an empty [`TokenCache`].
    #[must_use]
    pub fn new() -> Self {
        Self { entry: None }
    }

    /// Returns `true` if a token is cached and has not reached its TTL at `now_monotonic`.
    #[must_use]
    pub fn is_valid(&self, now_monotonic: Duration) -> bool {
        self.entry
            .as_ref()
            .is_some_and(|cached| cached.is_valid(now_monotonic))
    }

    /// Returns a clone of the cached [`AuthToken`] when still valid at `now_monotonic`.
    #[must_use]
    pub fn valid_token(&self, now_monotonic: Duration) -> Option<AuthToken> {
        self.entry
            .as_ref()
            .filter(|cached| cached.is_valid(now_monotonic))
            .map(|cached| cached.token.clone())
    }

    /// Stores a newly issued `token` anchored at `now_monotonic` with lifetime `ttl`.
    pub fn store(&mut self, token: AuthToken, now_monotonic: Duration, ttl: Duration) {
        self.entry = Some(CachedToken {
            token,
            issued_at: now_monotonic,
            ttl,
        });
    }

    /// Clears any cached token.
    pub fn invalidate(&mut self) {
        self.entry = None;
    }

    /// Clears the cached token only if it still matches `rejected` (prevents stale-401 races).
    pub fn invalidate_if_matches(&mut self, rejected: &AuthToken) -> bool {
        let matches = self
            .entry
            .as_ref()
            .is_some_and(|cached| cached.token.expose_secret() == rejected.expose_secret());
        if matches {
            self.entry = None;
        }
        matches
    }
}

impl fmt::Debug for TokenCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenCache")
            .field("has_token", &self.entry.is_some())
            .finish()
    }
}

/// Single-flight authentication manager for Primary / xOMS REST endpoints.
///
/// Caches `X-Auth-Token` for [`DEFAULT_TOKEN_TTL`] (50 minutes by default) using an
/// injected [`Clock`], and serializes refreshes behind an async mutex so concurrent
/// callers do not trigger duplicate `/auth/getToken` requests.
pub struct AuthManager {
    config: XomsConfig,
    transport: Arc<dyn HttpTransport>,
    clock: Arc<dyn Clock>,
    ttl: Duration,
    cache: Mutex<TokenCache>,
}

impl AuthManager {
    /// Creates an [`AuthManager`] with the default 50-minute token TTL.
    #[must_use]
    pub fn new(
        config: XomsConfig,
        transport: Arc<dyn HttpTransport>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            config,
            transport,
            clock,
            ttl: DEFAULT_TOKEN_TTL,
            cache: Mutex::new(TokenCache::new()),
        }
    }

    /// Overrides the cached token lifetime (for custom TTLs or tests).
    #[must_use]
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Returns the configured token cache TTL.
    #[must_use]
    pub const fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Returns the cached [`AuthToken`] if still valid, without performing network I/O.
    pub async fn cached_token(&self) -> Option<AuthToken> {
        let cache = self.cache.lock().await;
        cache.valid_token(self.clock.now_monotonic())
    }

    /// Returns `true` when a valid cached token is currently available.
    pub async fn is_valid(&self) -> bool {
        let cache = self.cache.lock().await;
        cache.is_valid(self.clock.now_monotonic())
    }

    /// Returns a valid cached [`AuthToken`] or authenticates against `/auth/getToken`.
    ///
    /// # Errors
    ///
    /// Returns redacted [`AuthError`] variants without leaking credentials, headers, or
    /// server response bodies.
    pub async fn get_token(&self) -> Result<AuthToken, AuthError> {
        let mut cache = self.cache.lock().await;
        if let Some(token) = cache.valid_token(self.clock.now_monotonic()) {
            return Ok(token);
        }
        let token = self.fetch_token_uncached().await?;
        cache.store(token.clone(), self.clock.now_monotonic(), self.ttl);
        Ok(token)
    }

    /// Invalidates any cached token and unconditionally requests a fresh token.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] if authentication fails; the prior cached token remains cleared.
    pub async fn force_refresh(&self) -> Result<AuthToken, AuthError> {
        let mut cache = self.cache.lock().await;
        cache.invalidate();
        let token = self.fetch_token_uncached().await?;
        cache.store(token.clone(), self.clock.now_monotonic(), self.ttl);
        Ok(token)
    }

    /// Clears the cached token.
    pub async fn invalidate(&self) {
        let mut cache = self.cache.lock().await;
        cache.invalidate();
    }

    /// Clears the cached token only if it matches `rejected`.
    pub async fn invalidate_if_matches(&self, rejected: &AuthToken) -> bool {
        let mut cache = self.cache.lock().await;
        cache.invalidate_if_matches(rejected)
    }

    async fn fetch_token_uncached(&self) -> Result<AuthToken, AuthError> {
        let url = build_endpoint_url(self.config.api_url(), AUTH_TOKEN_PATH)
            .map_err(|_| AuthError::RequestFailed)?;
        let creds = self.config.credentials();
        let request = HttpRequest::post(url)
            .with_header("X-Username", creds.expose_username())
            .with_header("X-Password", creds.expose_password());

        let response = self
            .transport
            .send(request)
            .await
            .map_err(|_| AuthError::RequestFailed)?;

        match response.status() {
            401 => return Err(AuthError::Unauthorized),
            status if status >= 400 => return Err(AuthError::HttpStatus(status)),
            _ => {}
        }

        let raw_token = response
            .header("X-Auth-Token")
            .ok_or(AuthError::MissingAuthTokenHeader)?;

        AuthToken::new(raw_token).map_err(|_| AuthError::InvalidAuthToken)
    }
}

impl fmt::Debug for AuthManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthManager")
            .field("config", &self.config)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;

    use jiff::Timestamp;

    use super::*;
    use crate::clock::FakeClock;
    use crate::config::{Credentials, Environment};
    use crate::rest::transport::{HttpFuture, HttpMethod, HttpResponse, HttpTransportError};

    struct FakeAuthTransport {
        calls: AtomicUsize,
        requests: StdMutex<Vec<HttpRequest>>,
        responses: StdMutex<VecDeque<Result<HttpResponse, HttpTransportError>>>,
    }

    impl FakeAuthTransport {
        fn new(responses: Vec<Result<HttpResponse, HttpTransportError>>) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                requests: StdMutex::new(Vec::new()),
                responses: StdMutex::new(responses.into_iter().collect()),
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn recorded_requests(&self) -> Vec<HttpRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl HttpTransport for FakeAuthTransport {
        fn send<'a>(&'a self, request: HttpRequest) -> HttpFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request);
            let next = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("FakeAuthTransport ran out of scripted responses");
            Box::pin(async move { next })
        }
    }

    fn synthetic_config() -> XomsConfig {
        let creds = Credentials::new("synth-user-auth", "synth-pass-auth!", None).unwrap();
        XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            creds,
        )
        .unwrap()
    }

    fn fake_clock() -> Arc<FakeClock> {
        Arc::new(FakeClock::new(
            "2026-06-01T14:00:00Z".parse::<Timestamp>().unwrap(),
        ))
    }

    #[tokio::test]
    async fn caches_token_for_50_minutes_and_refreshes_on_expiry() {
        let clock = fake_clock();
        let transport = Arc::new(FakeAuthTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-synth-01")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("x-auth-token", "tok-synth-02")],
                Vec::new(),
            )),
        ]));
        let auth = AuthManager::new(synthetic_config(), transport.clone(), clock.clone());

        assert!(!auth.is_valid().await);
        assert!(auth.cached_token().await.is_none());

        let t1 = auth.get_token().await.unwrap();
        assert_eq!(t1.expose_secret(), "tok-synth-01");
        assert_eq!(transport.call_count(), 1);
        assert!(auth.is_valid().await);

        // Just before 50m boundary: cache hit.
        clock.advance(Duration::from_secs(50 * 60 - 1));
        let t1_cached = auth.get_token().await.unwrap();
        assert_eq!(t1_cached.expose_secret(), "tok-synth-01");
        assert_eq!(transport.call_count(), 1);

        // At 50m boundary: expired -> automatic refresh.
        clock.advance(Duration::from_secs(1));
        assert!(!auth.is_valid().await);
        let t2 = auth.get_token().await.unwrap();
        assert_eq!(t2.expose_secret(), "tok-synth-02");
        assert_eq!(transport.call_count(), 2);

        let reqs = transport.recorded_requests();
        assert_eq!(reqs[0].method(), HttpMethod::Post);
        assert_eq!(
            reqs[0].url().as_str(),
            "https://api.remarkets.example.test/auth/getToken"
        );
        assert_eq!(reqs[0].header("X-Username"), Some("synth-user-auth"));
        assert_eq!(reqs[0].header("X-Password"), Some("synth-pass-auth!"));
    }

    #[tokio::test]
    async fn force_refresh_and_invalidate_if_matches_behave_safely() {
        let clock = fake_clock();
        let transport = Arc::new(FakeAuthTransport::new(vec![
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-synth-a")],
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "tok-synth-b")],
                Vec::new(),
            )),
            Err(HttpTransportError::Timeout),
        ]));
        let auth = AuthManager::new(synthetic_config(), transport, clock);

        let tok_a = auth.get_token().await.unwrap();
        let tok_b = auth.force_refresh().await.unwrap();
        assert_eq!(tok_b.expose_secret(), "tok-synth-b");

        // Stale token A must NOT wipe newer token B.
        assert!(!auth.invalidate_if_matches(&tok_a).await);
        assert!(auth.is_valid().await);

        // Matching token B invalidates cleanly.
        assert!(auth.invalidate_if_matches(&tok_b).await);
        assert!(!auth.is_valid().await);

        // Failed force_refresh does not leave a cached token behind.
        let err = auth.force_refresh().await.unwrap_err();
        assert_eq!(err, AuthError::RequestFailed);
        assert!(!auth.is_valid().await);
    }

    #[tokio::test]
    async fn concurrent_get_token_callers_share_single_fetch() {
        let clock = fake_clock();
        let transport = Arc::new(FakeAuthTransport::new(vec![Ok(HttpResponse::new(
            200,
            [("X-Auth-Token", "tok-shared-01")],
            Vec::new(),
        ))]));
        let auth = AuthManager::new(synthetic_config(), transport.clone(), clock);

        let (r1, r2, r3, r4, r5) = tokio::join!(
            auth.get_token(),
            auth.get_token(),
            auth.get_token(),
            auth.get_token(),
            auth.get_token()
        );
        for res in [r1, r2, r3, r4, r5] {
            assert_eq!(res.unwrap().expose_secret(), "tok-shared-01");
        }
        assert_eq!(transport.call_count(), 1);
    }

    #[tokio::test]
    async fn maps_auth_failures_without_leaking_secrets() {
        let clock = fake_clock();
        let transport = Arc::new(FakeAuthTransport::new(vec![
            Ok(HttpResponse::new(
                401,
                Vec::<(String, String)>::new(),
                b"bad user synth-pass-auth!".to_vec(),
            )),
            Ok(HttpResponse::new(
                503,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                Vec::<(String, String)>::new(),
                Vec::new(),
            )),
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", "   ")],
                Vec::new(),
            )),
            Err(HttpTransportError::Connect),
        ]));
        let auth = AuthManager::new(synthetic_config(), transport, clock);

        let e401 = auth.get_token().await.unwrap_err();
        assert_eq!(e401, AuthError::Unauthorized);
        assert_eq!(
            auth.get_token().await.unwrap_err(),
            AuthError::HttpStatus(503)
        );
        assert_eq!(
            auth.get_token().await.unwrap_err(),
            AuthError::MissingAuthTokenHeader
        );
        assert_eq!(
            auth.get_token().await.unwrap_err(),
            AuthError::InvalidAuthToken
        );
        assert_eq!(
            auth.get_token().await.unwrap_err(),
            AuthError::RequestFailed
        );

        let rendered = format!("{auth:?} | {e401:?} | {e401}");
        assert!(!rendered.contains("synth-user-auth"));
        assert!(!rendered.contains("synth-pass-auth!"));
    }
}
