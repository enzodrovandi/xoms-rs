//! Guarded runtime configuration and redacted credential/token containers.

use std::fmt;
use std::str::FromStr;

use secrecy::{ExposeSecret, SecretString};
use url::Url;

use crate::error::ConfigError;

/// Target API environment profile with strict endpoint separation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Environment {
    /// Primary reMarkets paper/simulation environment (requires `remarkets` in endpoint hosts).
    Remarket,
    /// Generic production environment (forbids `remarkets` in endpoint hosts).
    Live,
    /// Named broker live profile such as `LIVE:ECO` (forbids `remarkets` in endpoint hosts).
    BrokerLive(String),
}

impl Environment {
    /// Creates a validated broker live environment profile (e.g. `"ECO"` -> `LIVE:ECO`).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidEnvironment`] if `profile` is empty or contains
    /// characters outside `[A-Za-z0-9_-]`.
    pub fn broker_live(profile: impl Into<String>) -> Result<Self, ConfigError> {
        let raw = profile.into();
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || !trimmed
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
        {
            return Err(ConfigError::InvalidEnvironment(raw));
        }
        Ok(Self::BrokerLive(trimmed.to_ascii_uppercase()))
    }

    /// Returns `true` when this environment targets reMarkets.
    #[must_use]
    pub fn is_remarket(&self) -> bool {
        matches!(self, Self::Remarket)
    }

    /// Returns `true` when this environment targets a live production endpoint.
    #[must_use]
    pub fn is_live(&self) -> bool {
        !self.is_remarket()
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Remarket => f.write_str("REMARKET"),
            Self::Live => f.write_str("LIVE"),
            Self::BrokerLive(profile) => write!(f, "LIVE:{profile}"),
        }
    }
}

impl FromStr for Environment {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("REMARKET") || trimmed.eq_ignore_ascii_case("REMARKETS") {
            return Ok(Self::Remarket);
        }
        if trimmed.eq_ignore_ascii_case("LIVE")
            || trimmed.eq_ignore_ascii_case("PROD")
            || trimmed.eq_ignore_ascii_case("PRODUCTION")
        {
            return Ok(Self::Live);
        }
        if let Some(prefix) = trimmed.get(..5) {
            if prefix.eq_ignore_ascii_case("LIVE:") {
                return Self::broker_live(&trimmed[5..])
                    .map_err(|_| ConfigError::InvalidEnvironment(s.to_owned()));
            }
        }
        Err(ConfigError::InvalidEnvironment(s.to_owned()))
    }
}

/// Redacted wrapper for `X-Auth-Token` values.
#[derive(Clone)]
pub struct AuthToken {
    value: SecretString,
}

impl AuthToken {
    /// Wraps a non-empty authentication token, rejecting blank strings.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::EmptyCredential`] if `token` is empty or whitespace-only.
    pub fn new(token: impl Into<String>) -> Result<Self, ConfigError> {
        let raw = token.into();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::EmptyCredential("auth_token"));
        }
        Ok(Self {
            value: SecretString::from(trimmed.to_owned()),
        })
    }

    /// Exposes the underlying secret token for outbound HTTP authentication headers only.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        self.value.expose_secret()
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthToken([REDACTED])")
    }
}

impl fmt::Display for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Redacted credentials required to authenticate against Primary / xOMS REST endpoints.
#[derive(Clone)]
pub struct Credentials {
    username: SecretString,
    password: SecretString,
    account: Option<SecretString>,
}

impl Credentials {
    /// Constructs validated credentials with redacted `Debug` and `Display` output.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::EmptyCredential`] when `username` or `password` is empty
    /// or whitespace-only.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        account: Option<String>,
    ) -> Result<Self, ConfigError> {
        let raw_user = username.into();
        let trimmed_user = raw_user.trim();
        if trimmed_user.is_empty() {
            return Err(ConfigError::EmptyCredential("username"));
        }

        let raw_pass = password.into();
        if raw_pass.trim().is_empty() {
            return Err(ConfigError::EmptyCredential("password"));
        }

        let normalized_account = account.and_then(|acct| {
            let trimmed = acct.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(SecretString::from(trimmed.to_owned()))
            }
        });

        Ok(Self {
            username: SecretString::from(trimmed_user.to_owned()),
            password: SecretString::from(raw_pass),
            account: normalized_account,
        })
    }

    /// Exposes the username for authentication requests.
    #[must_use]
    pub fn expose_username(&self) -> &str {
        self.username.expose_secret()
    }

    /// Exposes the password for authentication requests.
    #[must_use]
    pub fn expose_password(&self) -> &str {
        self.password.expose_secret()
    }

    /// Exposes the optional trading account identifier, if provided.
    #[must_use]
    pub fn expose_account(&self) -> Option<&str> {
        self.account.as_ref().map(SecretString::expose_secret)
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &"[REDACTED]")
            .field("password", &"[REDACTED]")
            .field("has_account", &self.account.is_some())
            .finish()
    }
}

impl fmt::Display for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials([REDACTED])")
    }
}

/// Validated client configuration enforcing scheme, credential, and environment guards.
#[derive(Debug, Clone)]
pub struct XomsConfig {
    env: Environment,
    api_url: Url,
    ws_url: Url,
    credentials: Credentials,
}

impl XomsConfig {
    /// Builds and validates a [`XomsConfig`] from explicit parameters.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if URLs are invalid, use insecure schemes (`http://` or
    /// `ws://`), embed `user:pass@` userinfo, lack a hostname, or mismatch `env`.
    pub fn new(
        env: Environment,
        api_url: &str,
        ws_url: &str,
        credentials: Credentials,
    ) -> Result<Self, ConfigError> {
        let parsed_api = validate_endpoint("api_url", api_url, "https", &env)?;
        let parsed_ws = validate_endpoint("ws_url", ws_url, "wss", &env)?;
        Ok(Self {
            env,
            api_url: parsed_api,
            ws_url: parsed_ws,
            credentials,
        })
    }

    /// Loads and validates [`XomsConfig`] using an injected environment lookup closure.
    ///
    /// Expected keys: `XOMS_ENV`, `XOMS_API_URL`, `XOMS_WS_URL`, `XOMS_USER`,
    /// `XOMS_PASSWORD`, and optional `XOMS_ACCOUNT`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if any required key is missing/empty or fails validation.
    pub fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let raw_env = require_env(&lookup, "XOMS_ENV")?;
        let env = Environment::from_str(&raw_env)?;
        let api_url = require_env(&lookup, "XOMS_API_URL")?;
        let ws_url = require_env(&lookup, "XOMS_WS_URL")?;
        let username = require_env(&lookup, "XOMS_USER")?;
        let password = require_env(&lookup, "XOMS_PASSWORD")?;
        let account = lookup("XOMS_ACCOUNT");

        let credentials = Credentials::new(username, password, account)?;
        Self::new(env, &api_url, &ws_url, credentials)
    }

    /// Loads and validates [`XomsConfig`] from the current process environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if any required environment variable is missing or invalid.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Returns the validated target environment.
    #[must_use]
    pub fn env(&self) -> &Environment {
        &self.env
    }

    /// Returns the validated `https://` REST API base URL.
    #[must_use]
    pub fn api_url(&self) -> &Url {
        &self.api_url
    }

    /// Returns the validated `wss://` WebSocket endpoint URL.
    #[must_use]
    pub fn ws_url(&self) -> &Url {
        &self.ws_url
    }

    /// Returns the redacted credentials.
    #[must_use]
    pub fn credentials(&self) -> &Credentials {
        &self.credentials
    }
}

fn require_env<F>(lookup: &F, key: &'static str) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key) {
        Some(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(ConfigError::MissingEnvVar(key)),
    }
}

fn validate_endpoint(
    field: &'static str,
    raw: &str,
    expected_scheme: &'static str,
    env: &Environment,
) -> Result<Url, ConfigError> {
    let url = Url::parse(raw.trim()).map_err(|err| ConfigError::InvalidUrl {
        field,
        message: err.to_string(),
    })?;

    if !url.username().is_empty() || url.password().is_some() {
        return Err(ConfigError::UrlCredentialsForbidden { field });
    }

    if url.scheme() != expected_scheme {
        return Err(ConfigError::InsecureScheme {
            field,
            expected: expected_scheme,
            actual: url.scheme().to_owned(),
        });
    }

    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or(ConfigError::MissingHost { field })?;

    let is_remarkets_host = host
        .split('.')
        .any(|label| label.eq_ignore_ascii_case("remarkets"));
    if env.is_remarket() && !is_remarkets_host {
        return Err(ConfigError::EnvironmentUrlMismatch {
            env: env.clone(),
            field,
            host: host.to_owned(),
        });
    }
    if env.is_live() && is_remarkets_host {
        return Err(ConfigError::EnvironmentUrlMismatch {
            env: env.clone(),
            field,
            host: host.to_owned(),
        });
    }

    Ok(url)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn synthetic_creds() -> Credentials {
        Credentials::new(
            "synth-user-01",
            "synth-pass-99!",
            Some("ACC-SYNTH-42".to_owned()),
        )
        .expect("synthetic credentials should be valid")
    }

    fn lookup_from<'a>(pairs: &[(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + use<'a> {
        let map: HashMap<&str, &str> = pairs.iter().copied().collect();
        move |key| map.get(key).map(|v| (*v).to_owned())
    }

    #[test]
    fn environment_parsing_accepts_expected_profiles_and_fails_closed() {
        assert_eq!("REMARKET".parse::<Environment>(), Ok(Environment::Remarket));
        assert_eq!(
            "remarkets".parse::<Environment>(),
            Ok(Environment::Remarket)
        );
        assert_eq!("LIVE".parse::<Environment>(), Ok(Environment::Live));
        assert_eq!("prod".parse::<Environment>(), Ok(Environment::Live));
        assert_eq!(
            "live:eco".parse::<Environment>(),
            Ok(Environment::BrokerLive("ECO".to_owned()))
        );

        assert!(matches!(
            "REMARKETT".parse::<Environment>(),
            Err(ConfigError::InvalidEnvironment(_))
        ));
        assert!(matches!(
            "LIVE:".parse::<Environment>(),
            Err(ConfigError::InvalidEnvironment(_))
        ));
        assert!(matches!(
            "LIVE:eco/prod".parse::<Environment>(),
            Err(ConfigError::InvalidEnvironment(_))
        ));
    }

    #[test]
    fn remarket_accepts_remarkets_urls_and_rejects_live_and_path_bypass() {
        let ok_cfg = XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        );
        assert!(ok_cfg.is_ok());

        let live_host_err = XomsConfig::new(
            Environment::Remarket,
            "https://api.broker.example.test",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            live_host_err,
            ConfigError::EnvironmentUrlMismatch {
                field: "api_url",
                ..
            }
        ));

        let path_bypass_err = XomsConfig::new(
            Environment::Remarket,
            "https://api.broker.example.test/remarkets",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            path_bypass_err,
            ConfigError::EnvironmentUrlMismatch {
                field: "api_url",
                ..
            }
        ));
    }

    #[test]
    fn live_and_broker_live_accept_live_urls_and_reject_remarkets_hosts() {
        let live_cfg = XomsConfig::new(
            Environment::Live,
            "https://api.broker.example.test",
            "wss://api.broker.example.test/",
            synthetic_creds(),
        );
        assert!(live_cfg.is_ok());

        let broker_cfg = XomsConfig::new(
            Environment::broker_live("ECO").unwrap(),
            "https://api.broker.example.test",
            "wss://api.broker.example.test/",
            synthetic_creds(),
        );
        assert!(broker_cfg.is_ok());

        let mixed_case_err = XomsConfig::new(
            Environment::broker_live("ECO").unwrap(),
            "https://api.broker.example.test",
            "wss://api.ReMarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            mixed_case_err,
            ConfigError::EnvironmentUrlMismatch {
                field: "ws_url",
                ..
            }
        ));
    }

    #[test]
    fn insecure_schemes_and_embedded_url_credentials_are_rejected() {
        let http_err = XomsConfig::new(
            Environment::Remarket,
            "http://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            http_err,
            ConfigError::InsecureScheme {
                field: "api_url",
                expected: "https",
                ..
            }
        ));

        let ws_err = XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "ws://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            ws_err,
            ConfigError::InsecureScheme {
                field: "ws_url",
                expected: "wss",
                ..
            }
        ));

        let userinfo_err = XomsConfig::new(
            Environment::Remarket,
            "https://user:secret@api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            userinfo_err,
            ConfigError::UrlCredentialsForbidden { field: "api_url" }
        ));
    }

    #[test]
    fn from_lookup_loads_config_and_treats_blank_account_as_none() {
        let lookup = lookup_from(&[
            ("XOMS_ENV", "REMARKET"),
            ("XOMS_API_URL", "https://api.remarkets.example.test"),
            ("XOMS_WS_URL", "wss://api.remarkets.example.test/"),
            ("XOMS_USER", "synth-user-01"),
            ("XOMS_PASSWORD", "synth-pass-99!"),
            ("XOMS_ACCOUNT", "   "),
        ]);

        let cfg = XomsConfig::from_lookup(lookup).expect("lookup config should succeed");
        assert_eq!(cfg.env(), &Environment::Remarket);
        assert_eq!(cfg.credentials().expose_username(), "synth-user-01");
        assert_eq!(cfg.credentials().expose_password(), "synth-pass-99!");
        assert_eq!(cfg.credentials().expose_account(), None);

        let missing_err =
            XomsConfig::from_lookup(lookup_from(&[("XOMS_ENV", "REMARKET")])).unwrap_err();
        assert_eq!(missing_err, ConfigError::MissingEnvVar("XOMS_API_URL"));
    }

    #[test]
    fn credentials_and_tokens_are_redacted_in_debug_and_display() {
        let creds = Credentials::new(
            "secret-synth-user",
            "secret-synth-pass",
            Some("secret-synth-acc".to_owned()),
        )
        .unwrap();
        let cfg = XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            creds.clone(),
        )
        .unwrap();
        let token = AuthToken::new("tok-very-secret-value").unwrap();

        let rendered = format!("{cfg:?} | {creds:?} | {creds} | {token:?} | {token}");
        for sensitive in [
            "secret-synth-user",
            "secret-synth-pass",
            "secret-synth-acc",
            "tok-very-secret-value",
        ] {
            assert!(
                !rendered.contains(sensitive),
                "sensitive material leaked into debug/display output"
            );
        }
        assert_eq!(token.expose_secret(), "tok-very-secret-value");
    }

    #[test]
    fn empty_credentials_and_tokens_are_rejected() {
        assert_eq!(
            Credentials::new("  ", "synth-pass", None).unwrap_err(),
            ConfigError::EmptyCredential("username")
        );
        assert_eq!(
            Credentials::new("synth-user", "\t\n", None).unwrap_err(),
            ConfigError::EmptyCredential("password")
        );
        assert_eq!(
            AuthToken::new("   ").unwrap_err(),
            ConfigError::EmptyCredential("auth_token")
        );
    }

    #[test]
    fn host_guard_handles_explicit_ports_and_mixed_case_hosts() {
        let remarket_ok = XomsConfig::new(
            Environment::Remarket,
            "https://api.ReMarkets.example.test:8443/v1",
            "wss://api.ReMarkets.example.test:8443/",
            synthetic_creds(),
        );
        assert!(remarket_ok.is_ok());

        for env in [Environment::Live, Environment::broker_live("ECO").unwrap()] {
            let err = XomsConfig::new(
                env,
                "https://api.ReMarkets.example.test:8443/v1",
                "wss://api.ReMarkets.example.test:8443/",
                synthetic_creds(),
            )
            .unwrap_err();
            assert!(matches!(err, ConfigError::EnvironmentUrlMismatch { .. }));
        }

        let remarket_path_bypass = XomsConfig::new(
            Environment::Remarket,
            "https://api.broker.example.test:8443/remarkets",
            "wss://api.ReMarkets.example.test:8443/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            remarket_path_bypass,
            ConfigError::EnvironmentUrlMismatch {
                field: "api_url",
                ..
            }
        ));

        for env in [Environment::Live, Environment::broker_live("ECO").unwrap()] {
            let ok = XomsConfig::new(
                env,
                "https://api.broker.example.test:8443/remarkets",
                "wss://api.broker.example.test:8443/",
                synthetic_creds(),
            );
            assert!(ok.is_ok());
        }

        let not_remarket_err = XomsConfig::new(
            Environment::Remarket,
            "https://notremarkets.broker.example.test",
            "wss://api.remarkets.example.test/",
            synthetic_creds(),
        )
        .unwrap_err();
        assert!(matches!(
            not_remarket_err,
            ConfigError::EnvironmentUrlMismatch {
                field: "api_url",
                ..
            }
        ));

        let not_remarket_live = XomsConfig::new(
            Environment::Live,
            "https://notremarkets.broker.example.test",
            "wss://notremarkets.broker.example.test/",
            synthetic_creds(),
        );
        assert!(not_remarket_live.is_ok());
    }
}
