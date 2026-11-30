//! Typed error hierarchy for `xoms-core`.

use crate::config::Environment;
use crate::types::ProductId;
use crate::ws::transport::WsTransportError;
use thiserror::Error;

/// Bounded [`crate::journal::Journal`] capacity was exhausted.
///
/// The journal is poisoned after the first overflow: every later write returns this same error,
/// while entries accepted before the overflow remain drainable.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "journal capacity of {capacity} entries exhausted after sequence {last_accepted_sequence} \
     (rejected {}); drain the journal faster or increase its capacity",
    rejected_write(.product.as_ref())
)]
pub struct JournalOverflow {
    /// Configured logical journal capacity.
    pub capacity: usize,
    /// Sequence of the last entry accepted before the overflow (always `>= 1`, because an
    /// overflow requires a full journal and capacity is non-zero).
    pub last_accepted_sequence: u64,
    /// Instrument of the rejected `Md` write, or `None` when a session boundary was rejected.
    pub product: Option<ProductId>,
}

fn rejected_write(product: Option<&ProductId>) -> String {
    product.map_or_else(
        || "session boundary".to_owned(),
        |p| format!("market data for {}:{}", p.symbol, p.market_id),
    )
}

/// Top-level error returned by `xoms-core` operations.
#[derive(Debug, Error)]
pub enum XomsError {
    /// Configuration validation or environment loading error.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Protocol parsing or serialization error.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    /// Authentication error against Primary / xOMS REST endpoints.
    #[error(transparent)]
    Auth(#[from] AuthError),

    /// REST transport, HTTP status, or response decoding error.
    #[error(transparent)]
    Rest(#[from] RestError),

    /// WebSocket engine configuration, transport, or lifecycle error.
    #[error(transparent)]
    Ws(#[from] WsError),
}

/// Errors produced when validating runtime configuration and environment guards.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    /// A required configuration variable was missing or blank.
    #[error("missing or empty configuration variable: {0}")]
    MissingEnvVar(&'static str),

    /// The configured environment value is unrecognized or malformed.
    #[error("invalid environment value '{0}' (expected 'REMARKET', 'LIVE', or 'LIVE:<BROKER>', e.g. 'LIVE:ECO')")]
    InvalidEnvironment(String),

    /// An endpoint URL could not be parsed.
    #[error("invalid URL in {field}: {message}")]
    InvalidUrl {
        /// Logical configuration field name (`api_url` or `ws_url`).
        field: &'static str,
        /// Parser failure description.
        message: String,
    },

    /// An endpoint URL used an unencrypted or unexpected scheme.
    #[error("insecure or unexpected scheme in {field}: expected {expected}, got {actual}")]
    InsecureScheme {
        /// Logical configuration field name (`api_url` or `ws_url`).
        field: &'static str,
        /// Required scheme (`https` or `wss`).
        expected: &'static str,
        /// Observed scheme.
        actual: String,
    },

    /// An endpoint URL contained embedded `user:pass@` credentials.
    #[error("embedded URL credentials are forbidden in {field}")]
    UrlCredentialsForbidden {
        /// Logical configuration field name (`api_url` or `ws_url`).
        field: &'static str,
    },

    /// An endpoint URL lacked a hostname.
    #[error("missing host in {field}")]
    MissingHost {
        /// Logical configuration field name (`api_url` or `ws_url`).
        field: &'static str,
    },

    /// The selected environment does not match the endpoint hostname.
    #[error("environment/URL mismatch for {env} in {field} (host: {host})")]
    EnvironmentUrlMismatch {
        /// Configured environment profile.
        env: Environment,
        /// Logical configuration field name (`api_url` or `ws_url`).
        field: &'static str,
        /// Parsed endpoint host.
        host: String,
    },

    /// A required credential or token was empty or whitespace-only.
    #[error("empty credential field: {0}")]
    EmptyCredential(&'static str),
}

/// Errors produced when building outbound frames or decoding inbound payloads.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProtocolError {
    /// Inbound payload was not valid JSON or did not match the expected shape.
    #[error("invalid JSON payload: {0}")]
    InvalidJson(String),

    /// A required protocol field was missing or `null`.
    #[error("missing required protocol field: {0}")]
    MissingField(&'static str),

    /// A protocol field held an invalid value.
    #[error("invalid value in field {field}: {reason}")]
    InvalidField {
        /// Field name.
        field: &'static str,
        /// Validation failure reason.
        reason: String,
    },

    /// A decimal price, size, or numeric metric could not be parsed accurately.
    #[error("invalid decimal value in {field}: {reason}")]
    InvalidDecimal {
        /// Field name.
        field: &'static str,
        /// Parsing error details.
        reason: String,
    },

    /// A timestamp could not be decoded into UTC.
    #[error("invalid timestamp value: {0}")]
    InvalidTimestamp(String),

    /// An instrument symbol was empty or had an invalid format/settlement.
    #[error("invalid symbol: {0}")]
    InvalidSymbol(String),

    /// Attempted to construct a subscription frame with zero products.
    #[error("subscription must include at least one product")]
    EmptySubscription,

    /// Market data level was outside the supported range (`1..=5`).
    #[error("invalid market data level {0}; expected 1..=5")]
    InvalidLevel(u8),
}

/// Redacted errors returned during authentication against `/auth/getToken`.
///
/// Error messages intentionally exclude credentials, tokens, headers, and bodies.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthError {
    /// Transport or TLS failure while requesting an authentication token.
    #[error("authentication request failed")]
    RequestFailed,

    /// Server rejected credentials with HTTP 401 Unauthorized.
    #[error("authentication rejected with HTTP 401")]
    Unauthorized,

    /// Server responded with an unexpected non-success HTTP status code.
    #[error("authentication failed with HTTP {0}")]
    HttpStatus(u16),

    /// Server returned 2xx without an `X-Auth-Token` header.
    #[error("authentication response missing X-Auth-Token header")]
    MissingAuthTokenHeader,

    /// Server returned an empty or whitespace-only `X-Auth-Token` header.
    #[error("authentication response contained an empty or invalid X-Auth-Token")]
    InvalidAuthToken,
}

/// Errors produced by authenticated REST client operations.
///
/// Error messages intentionally exclude credentials, auth tokens, headers, and bodies.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RestError {
    /// Failed to initialize the underlying HTTP client.
    #[error("REST HTTP client initialization failed")]
    ClientBuild,

    /// Failed to obtain or refresh an authentication token.
    #[error(transparent)]
    Auth(#[from] AuthError),

    /// Endpoint path could not be joined safely onto the configured REST base URL.
    #[error("invalid REST endpoint {path}: {reason}")]
    InvalidEndpoint {
        /// Requested endpoint path.
        path: String,
        /// Validation failure reason.
        reason: String,
    },

    /// Transport, timeout, or TLS failure on an HTTP request.
    #[error("REST request failed for {path}")]
    RequestFailed {
        /// Requested endpoint path.
        path: String,
    },

    /// Server responded with a non-success HTTP status code.
    #[error("REST request for {path} failed with HTTP {status}")]
    HttpStatus {
        /// Requested endpoint path.
        path: String,
        /// HTTP status code.
        status: u16,
    },

    /// Server rate-limited the request with HTTP 429.
    #[error("REST request for {path} rate-limited (HTTP 429)")]
    RateLimited {
        /// Requested endpoint path.
        path: String,
        /// Optional `Retry-After` delay in seconds.
        retry_after_secs: Option<u64>,
    },

    /// Response body was not valid JSON for the requested endpoint.
    #[error("invalid JSON response for {path}: {reason}")]
    InvalidJson {
        /// Requested endpoint path.
        path: String,
        /// Parser error description.
        reason: String,
    },

    /// Decoded JSON payload violated protocol or catalog schema invariants.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

/// Redacted errors produced by the Stage 3 WebSocket engine and client.
///
/// Error messages intentionally exclude credentials, auth tokens, headers, and URL userinfo.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WsError {
    /// Authentication failed when obtaining or refreshing `X-Auth-Token`.
    #[error(transparent)]
    Auth(#[from] AuthError),

    /// Protocol validation, serialization, or decoding failure.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    /// Invalid WebSocket engine or backoff configuration.
    #[error("invalid WebSocket configuration: {0}")]
    Config(String),

    /// Underlying WebSocket transport or handshake failure.
    #[error(transparent)]
    Transport(#[from] WsTransportError),

    /// Maximum configured reconnect attempts were exhausted.
    #[error("WebSocket reconnect limit exhausted after {attempts} attempts")]
    ReconnectExhausted {
        /// Number of backoff reconnect cycles attempted before giving up.
        attempts: u32,
    },

    /// Operation attempted after the WebSocket engine was shut down.
    #[error("WebSocket engine is closed")]
    Closed,

    /// Opt-in journal delivery exhausted its bounded capacity; the stream must stop.
    #[error(transparent)]
    JournalOverflow(#[from] JournalOverflow),
}

pub(crate) fn is_tls_error_chain(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&dyn std::error::Error> = Some(err);
    while let Some(node) = current {
        let msg = node.to_string().to_ascii_lowercase();
        if msg.contains("tls")
            || msg.contains("rustls")
            || msg.contains("certificate")
            || msg.contains("webpki")
            || msg.contains("tls handshake")
            || msg.contains("ssl")
        {
            return true;
        }
        current = node.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use super::{is_tls_error_chain, JournalOverflow, WsError};

    #[test]
    fn journal_overflow_converts_into_ws_error_keeping_message_and_context() {
        let overflow = JournalOverflow {
            capacity: 8,
            last_accepted_sequence: 8,
            product: None,
        };

        let err = WsError::from(overflow.clone());

        assert_eq!(err.to_string(), overflow.to_string());
        assert!(matches!(err, WsError::JournalOverflow(inner) if inner == overflow));
    }

    #[derive(Debug)]
    struct MsgErr(&'static str);

    impl fmt::Display for MsgErr {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for MsgErr {}

    #[test]
    fn tls_error_chain_avoids_false_positive_on_non_tls_handshake() {
        assert!(!is_tls_error_chain(&MsgErr("http handshake failed")));
        assert!(!is_tls_error_chain(&MsgErr(
            "websocket handshake timed out"
        )));
        assert!(is_tls_error_chain(&MsgErr("tls handshake eof")));
        assert!(is_tls_error_chain(&MsgErr("unexpected SSL alert")));
    }
}
