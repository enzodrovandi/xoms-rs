//! Typed error hierarchy for `xoms-core`.

use crate::config::Environment;
use thiserror::Error;

/// Top-level error returned by `xoms-core` operations.
#[derive(Debug, Error)]
pub enum XomsError {
    /// Configuration validation or environment loading error.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Protocol parsing or serialization error.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}

/// Errors produced when validating runtime configuration and environment guards.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    /// A required configuration variable was missing or blank.
    #[error("missing or empty configuration variable: {0}")]
    MissingEnvVar(&'static str),

    /// The configured environment value is unrecognized or malformed.
    #[error("invalid environment value: {0}")]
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
