//! Async HTTP transport abstraction and `reqwest` (`rustls`) implementation.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{redirect, Method};
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;
use url::Url;

use crate::error::{is_tls_error_chain, RestError};

/// Default TCP/TLS connect timeout for REST requests.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default overall request timeout for REST requests.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Default maximum REST response body size (`32 MiB`) buffered in memory.
pub const DEFAULT_MAX_RESPONSE_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Boxed future returned by [`HttpTransport::send`].
pub type HttpFuture<'a> =
    Pin<Box<dyn Future<Output = Result<HttpResponse, HttpTransportError>> + Send + 'a>>;

/// HTTP methods used by Market Data REST endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpMethod {
    /// HTTP `GET`.
    Get,
    /// HTTP `POST`.
    Post,
}

/// Outbound HTTP request with redacted header values in `Debug`.
#[derive(Clone)]
pub struct HttpRequest {
    method: HttpMethod,
    url: Url,
    headers: Vec<(String, SecretString)>,
}

impl HttpRequest {
    /// Builds a `GET` request targeting `url`.
    #[must_use]
    pub fn get(url: Url) -> Self {
        Self {
            method: HttpMethod::Get,
            url,
            headers: Vec::new(),
        }
    }

    /// Builds a `POST` request targeting `url`.
    #[must_use]
    pub fn post(url: Url) -> Self {
        Self {
            method: HttpMethod::Post,
            url,
            headers: Vec::new(),
        }
    }

    /// Appends a header whose value is stored in a redacted [`SecretString`].
    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers
            .push((name.into(), SecretString::from(value.into())));
        self
    }

    /// Returns the HTTP method.
    #[must_use]
    pub const fn method(&self) -> HttpMethod {
        self.method
    }

    /// Returns the target URL.
    #[must_use]
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Returns the first header value matching `name` case-insensitively.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.expose_secret())
    }

    /// Iterates over header `(name, exposed_value)` pairs for transport dispatch.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.expose_secret()))
    }
}

impl fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("HttpRequest")
            .field("method", &self.method)
            .field("url", &self.url.as_str())
            .field("header_names", &header_names)
            .finish()
    }
}

/// Inbound HTTP response with redacted headers and body in `Debug`.
#[derive(Clone)]
pub struct HttpResponse {
    status: u16,
    headers: Vec<(String, SecretString)>,
    body: Vec<u8>,
}

impl HttpResponse {
    /// Constructs an [`HttpResponse`] from status, header pairs, and body bytes.
    #[must_use]
    pub fn new<I, K, V>(status: u16, headers: I, body: Vec<u8>) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let redacted_headers = headers
            .into_iter()
            .map(|(k, v)| (k.into(), SecretString::from(v.into())))
            .collect();
        Self {
            status,
            headers: redacted_headers,
            body,
        }
    }

    /// Returns the HTTP status code.
    #[must_use]
    pub const fn status(&self) -> u16 {
        self.status
    }

    /// Returns the first header value matching `name` case-insensitively.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.expose_secret())
    }

    /// Returns the raw response body bytes.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Consumes this [`HttpResponse`] and returns the owned response body bytes without copying.
    #[must_use]
    pub fn into_body(self) -> Vec<u8> {
        self.body
    }

    /// Returns the response body interpreted as UTF-8.
    ///
    /// # Errors
    ///
    /// Returns [`std::str::Utf8Error`] if the response body is not valid UTF-8.
    pub fn body_str(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(&self.body)
    }
}

impl fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .field("header_count", &self.headers.len())
            .field("body_len", &self.body.len())
            .finish()
    }
}

/// Redacted transport-level error returned by [`HttpTransport`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HttpTransportError {
    /// Building the underlying HTTP client failed.
    #[error("HTTP client initialization failed")]
    ClientBuild,

    /// An outbound header name or value was invalid.
    #[error("invalid HTTP header")]
    InvalidHeader,

    /// Request timed out waiting for connection or response.
    #[error("HTTP request timed out")]
    Timeout,

    /// Failed to establish TCP/TLS connection.
    #[error("HTTP connection failed")]
    Connect,

    /// TLS handshake or certificate verification error.
    #[error("TLS error")]
    Tls,

    /// Response body exceeded the configured maximum byte limit.
    #[error("HTTP response body exceeded maximum allowed size")]
    ResponseTooLarge,

    /// Generic transport failure without exposing URL userinfo, headers, or body.
    #[error("HTTP transport error")]
    Request,
}

/// Asynchronous HTTP transport trait allowing offline deterministic tests.
pub trait HttpTransport: Send + Sync {
    /// Executes an outbound [`HttpRequest`].
    fn send<'a>(&'a self, request: HttpRequest) -> HttpFuture<'a>;
}

/// Production [`HttpTransport`] backed by `reqwest` and `rustls` (zero OpenSSL).
#[derive(Debug, Clone)]
pub struct ReqwestTransport {
    client: reqwest::Client,
    max_response_bytes: usize,
}

impl ReqwestTransport {
    /// Creates a `rustls`-backed [`ReqwestTransport`] with default timeouts,
    /// [`DEFAULT_MAX_RESPONSE_BODY_BYTES`], and HTTPS-only policy.
    ///
    /// # Errors
    ///
    /// Returns [`HttpTransportError::ClientBuild`] if `reqwest::Client` construction fails.
    pub fn new() -> Result<Self, HttpTransportError> {
        Self::with_timeouts(DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
    }

    /// Creates a `rustls`-backed [`ReqwestTransport`] with explicit connect and request timeouts.
    ///
    /// # Errors
    ///
    /// Returns [`HttpTransportError::ClientBuild`] if `reqwest::Client` construction fails.
    pub fn with_timeouts(
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Result<Self, HttpTransportError> {
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(redirect::Policy::none())
            .connect_timeout(connect_timeout)
            .timeout(request_timeout)
            .build()
            .map_err(|_| HttpTransportError::ClientBuild)?;
        Ok(Self {
            client,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BODY_BYTES,
        })
    }

    /// Overrides the maximum allowed HTTP response body size in bytes.
    #[must_use]
    pub const fn with_max_response_bytes(mut self, max_response_bytes: usize) -> Self {
        self.max_response_bytes = max_response_bytes;
        self
    }

    /// Returns the configured maximum response body size in bytes.
    #[must_use]
    pub const fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }
}

impl HttpTransport for ReqwestTransport {
    fn send<'a>(&'a self, request: HttpRequest) -> HttpFuture<'a> {
        let max_response_bytes = self.max_response_bytes;
        Box::pin(async move {
            let method = match request.method() {
                HttpMethod::Get => Method::GET,
                HttpMethod::Post => Method::POST,
            };

            let mut header_map = HeaderMap::new();
            for (name, value) in request.headers() {
                let header_name = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| HttpTransportError::InvalidHeader)?;
                let header_value =
                    HeaderValue::from_str(value).map_err(|_| HttpTransportError::InvalidHeader)?;
                header_map.append(header_name, header_value);
            }

            let mut response = self
                .client
                .request(method, request.url().clone())
                .headers(header_map)
                .send()
                .await
                .map_err(classify_reqwest_error)?;

            if response
                .content_length()
                .is_some_and(|len| len > max_response_bytes as u64)
            {
                return Err(HttpTransportError::ResponseTooLarge);
            }

            let status = response.status().as_u16();
            let resp_headers = response
                .headers()
                .iter()
                .filter_map(|(k, v)| {
                    v.to_str()
                        .ok()
                        .map(|val| (k.as_str().to_owned(), val.to_owned()))
                })
                .collect::<Vec<_>>();

            let initial_cap = response
                .content_length()
                .and_then(|len| usize::try_from(len).ok())
                .unwrap_or(0)
                .min(max_response_bytes);
            let mut body = Vec::with_capacity(initial_cap);
            while let Some(chunk) = response.chunk().await.map_err(classify_reqwest_error)? {
                if body.len().saturating_add(chunk.len()) > max_response_bytes {
                    return Err(HttpTransportError::ResponseTooLarge);
                }
                body.extend_from_slice(&chunk);
            }

            Ok(HttpResponse::new(status, resp_headers, body))
        })
    }
}

fn classify_reqwest_error(err: reqwest::Error) -> HttpTransportError {
    if err.is_timeout() {
        HttpTransportError::Timeout
    } else if is_tls_error_chain(&err) {
        HttpTransportError::Tls
    } else if err.is_connect() {
        HttpTransportError::Connect
    } else {
        HttpTransportError::Request
    }
}

/// Safely joins an endpoint `path` (e.g. `"/auth/getToken"`) onto `base` preserving any base prefix.
///
/// # Errors
///
/// Returns [`RestError::InvalidEndpoint`] if `path` is malformed, lacks a leading `'/'`,
/// attempts scheme/host override, or produces a non-`https` URL.
pub fn build_endpoint_url(base: &Url, path: &str) -> Result<Url, RestError> {
    let trimmed = path.trim();
    if trimmed.is_empty() || !trimmed.starts_with('/') || trimmed.starts_with("//") {
        return Err(RestError::InvalidEndpoint {
            path: path.to_owned(),
            reason: "endpoint path must start with a single '/'".to_owned(),
        });
    }
    if trimmed.contains("://") || trimmed.contains('@') || trimmed.contains(['\r', '\n', '\0', '#'])
    {
        return Err(RestError::InvalidEndpoint {
            path: path.to_owned(),
            reason: "endpoint path contains disallowed URL characters".to_owned(),
        });
    }

    let (rel_path, query) = match trimmed.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (trimmed, None),
    };

    let mut joined = base.clone();
    let base_prefix = joined.path().trim_end_matches('/');
    let full_path = format!("{base_prefix}{rel_path}");
    joined.set_path(&full_path);
    joined.set_query(query);
    joined.set_fragment(None);

    if joined.scheme() != "https" || !joined.username().is_empty() || joined.password().is_some() {
        return Err(RestError::InvalidEndpoint {
            path: path.to_owned(),
            reason: "endpoint URL must remain https without embedded credentials".to_owned(),
        });
    }

    Ok(joined)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_endpoint_url_preserves_host_port_and_base_prefix() {
        let root_base = Url::parse("https://api.remarkets.example.test").unwrap();
        assert_eq!(
            build_endpoint_url(&root_base, "/auth/getToken")
                .unwrap()
                .as_str(),
            "https://api.remarkets.example.test/auth/getToken"
        );

        let slash_base = Url::parse("https://api.remarkets.example.test/").unwrap();
        assert_eq!(
            build_endpoint_url(&slash_base, "/rest/instruments/all")
                .unwrap()
                .as_str(),
            "https://api.remarkets.example.test/rest/instruments/all"
        );

        let prefixed_base = Url::parse("https://api.broker.example.test:8443/v1/").unwrap();
        assert_eq!(
            build_endpoint_url(&prefixed_base, "/rest/instruments/details")
                .unwrap()
                .as_str(),
            "https://api.broker.example.test:8443/v1/rest/instruments/details"
        );
    }

    #[test]
    fn build_endpoint_url_rejects_protocol_relative_or_empty_paths() {
        let base = Url::parse("https://api.remarkets.example.test").unwrap();
        for bad in [
            "",
            "auth/getToken",
            "//evil.example.test/x",
            "/a@b",
            "/a\nb",
            "/a#frag",
        ] {
            assert!(
                matches!(
                    build_endpoint_url(&base, bad),
                    Err(RestError::InvalidEndpoint { .. })
                ),
                "expected InvalidEndpoint for {bad:?}"
            );
        }
    }

    #[test]
    fn http_request_and_response_redact_headers_and_body_in_debug() {
        let req = HttpRequest::post(Url::parse("https://api.remarkets.example.test/auth").unwrap())
            .with_header("X-Username", "secret-user-99")
            .with_header("X-Password", "secret-pass-99");
        let resp = HttpResponse::new(
            200,
            [("X-Auth-Token", "secret-tok-99")],
            b"secret-body-99".to_vec(),
        );

        let rendered = format!("{req:?} | {resp:?}");
        for secret in [
            "secret-user-99",
            "secret-pass-99",
            "secret-tok-99",
            "secret-body-99",
        ] {
            assert!(!rendered.contains(secret));
        }
        assert!(rendered.contains("X-Username"));
        assert!(rendered.contains("X-Password"));
        assert_eq!(resp.header("x-auth-token"), Some("secret-tok-99"));
    }

    #[test]
    fn reqwest_rustls_transport_constructs_cleanly() {
        let transport = ReqwestTransport::new().unwrap();
        assert_eq!(
            transport.max_response_bytes(),
            DEFAULT_MAX_RESPONSE_BODY_BYTES
        );
        let bounded = transport.with_max_response_bytes(4096);
        assert_eq!(bounded.max_response_bytes(), 4096);

        let resp = HttpResponse::new(200, [("Content-Type", "application/json")], b"[]".to_vec());
        assert_eq!(resp.into_body(), b"[]");
    }

    #[test]
    fn tls_error_chain_detector_identifies_nested_tls_causes() {
        #[derive(Debug)]
        struct InnerTls;
        impl fmt::Display for InnerTls {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("invalid peer certificate")
            }
        }
        impl std::error::Error for InnerTls {}

        #[derive(Debug)]
        struct OuterConnect(Option<InnerTls>);
        impl fmt::Display for OuterConnect {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("connection failed")
            }
        }
        impl std::error::Error for OuterConnect {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.0
                    .as_ref()
                    .map(|inner| inner as &(dyn std::error::Error + 'static))
            }
        }

        assert!(is_tls_error_chain(&OuterConnect(Some(InnerTls))));
        assert!(!is_tls_error_chain(&OuterConnect(None)));
    }
}
