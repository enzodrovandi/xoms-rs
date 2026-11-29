//! Async WebSocket transport abstraction, `tokio-tungstenite` (`rustls`) backend, and synthetic fakes.

#[cfg(any(test, feature = "testing"))]
use std::collections::VecDeque;
#[cfg(any(test, feature = "testing"))]
use std::fmt;
use std::future::Future;
use std::pin::Pin;
#[cfg(any(test, feature = "testing"))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(any(test, feature = "testing"))]
use std::sync::{Arc, Mutex as StdMutex};
#[cfg(any(test, feature = "testing"))]
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};
use tokio_tungstenite::{connect_async_tls_with_config, MaybeTlsStream, WebSocketStream};
use url::Url;

use crate::config::AuthToken;
use crate::error::is_tls_error_chain;

/// Default TCP/TLS/WebSocket upgrade handshake timeout.
pub const DEFAULT_WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Boxed future returned by [`WsTransport`] and [`WsConnection`] operations.
pub type WsFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, WsTransportError>> + Send + 'a>>;

/// Frame kinds sent or received over a [`WsConnection`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    /// UTF-8 text payload (JSON protocol frame).
    Text(String),
    /// WebSocket ping control frame.
    Ping(Vec<u8>),
    /// WebSocket pong control frame.
    Pong(Vec<u8>),
    /// Clean WebSocket close control frame.
    Close,
}

/// Redacted WebSocket transport error (never includes credentials, tokens, headers, or URL userinfo).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WsTransportError {
    /// Target URL was invalid, lacked `wss://`, or contained embedded credentials.
    #[error("invalid WebSocket URL")]
    InvalidUrl,

    /// An outbound handshake header name or value was invalid.
    #[error("invalid WebSocket handshake header")]
    InvalidHeader,

    /// WebSocket upgrade handshake was rejected with HTTP 401 Unauthorized.
    #[error("WebSocket handshake rejected with HTTP 401")]
    Unauthorized,

    /// WebSocket upgrade handshake failed with an unexpected HTTP status code.
    #[error("WebSocket handshake failed with HTTP {0}")]
    HttpStatus(u16),

    /// TLS handshake or certificate verification error.
    #[error("WebSocket TLS error")]
    Tls,

    /// TCP or handshake connection error.
    #[error("WebSocket connection failed")]
    Connect,

    /// TCP/TLS/WebSocket handshake exceeded the configured connect timeout.
    #[error("WebSocket connection timed out")]
    Timeout,

    /// Error writing a frame to the WebSocket stream.
    #[error("WebSocket send failed")]
    Send,

    /// Error reading a frame from the WebSocket stream.
    #[error("WebSocket receive failed")]
    Receive,

    /// Session idle timeout elapsed with no inbound traffic.
    #[error("WebSocket session idle timeout")]
    IdleTimeout,

    /// Connection closed by peer or transport.
    #[error("WebSocket connection closed")]
    Closed,
}

/// Active bidirectional WebSocket connection abstraction.
pub trait WsConnection: Send {
    /// Sends a single [`WsMessage`] over the connection.
    fn send<'a>(&'a mut self, message: WsMessage) -> WsFuture<'a, ()>;

    /// Reads the next [`WsMessage`], returning `Ok(None)` on clean remote closure.
    fn next_message<'a>(&'a mut self) -> WsFuture<'a, Option<WsMessage>>;

    /// Closes the WebSocket stream gracefully.
    fn close<'a>(&'a mut self) -> WsFuture<'a, ()>;
}

/// Async WebSocket dialer abstraction enabling deterministic offline simulation tests.
pub trait WsTransport: Send + Sync {
    /// Opens an authenticated WebSocket connection to `url` with `X-Auth-Token`.
    fn connect<'a>(&'a self, url: Url, token: AuthToken) -> WsFuture<'a, Box<dyn WsConnection>>;
}

/// Production [`WsTransport`] backed by `tokio-tungstenite` and `rustls` (zero OpenSSL).
///
/// Uses the `aws-lc-rs` crypto provider bundled with `reqwest`/`rustls`. External
/// downstream binaries that also enable `rustls/ring` in their dependency graph must
/// install a process-default `rustls::crypto::CryptoProvider` before opening connections.
#[derive(Debug, Clone)]
pub struct TungsteniteTransport {
    connect_timeout: Duration,
}

impl Default for TungsteniteTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl TungsteniteTransport {
    /// Creates a new [`TungsteniteTransport`] with [`DEFAULT_WS_CONNECT_TIMEOUT`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            connect_timeout: DEFAULT_WS_CONNECT_TIMEOUT,
        }
    }

    /// Creates a [`TungsteniteTransport`] with an explicit TCP/TLS/handshake timeout.
    #[must_use]
    pub const fn with_connect_timeout(connect_timeout: Duration) -> Self {
        Self { connect_timeout }
    }

    /// Returns the configured connect timeout.
    #[must_use]
    pub const fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }
}

impl WsTransport for TungsteniteTransport {
    fn connect<'a>(&'a self, url: Url, token: AuthToken) -> WsFuture<'a, Box<dyn WsConnection>> {
        let connect_timeout = self.connect_timeout;
        Box::pin(async move {
            if url.scheme() != "wss" || !url.username().is_empty() || url.password().is_some() {
                return Err(WsTransportError::InvalidUrl);
            }
            if url.host_str().is_none_or(str::is_empty) {
                return Err(WsTransportError::InvalidUrl);
            }

            let mut request = url
                .as_str()
                .into_client_request()
                .map_err(|_| WsTransportError::InvalidUrl)?;
            let token_header = HeaderValue::from_str(token.expose_secret())
                .map_err(|_| WsTransportError::InvalidHeader)?;
            request.headers_mut().insert("X-Auth-Token", token_header);

            let (stream, _response) = tokio::time::timeout(
                connect_timeout,
                connect_async_tls_with_config(request, None, false, None),
            )
            .await
            .map_err(|_| WsTransportError::Timeout)?
            .map_err(classify_tungstenite_connect_error)?;

            Ok(Box::new(TungsteniteConnection { stream }) as Box<dyn WsConnection>)
        })
    }
}

struct TungsteniteConnection {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl WsConnection for TungsteniteConnection {
    fn send<'a>(&'a mut self, message: WsMessage) -> WsFuture<'a, ()> {
        Box::pin(async move {
            let wire = match message {
                WsMessage::Text(text) => Message::text(text),
                WsMessage::Ping(payload) => Message::Ping(payload.into()),
                WsMessage::Pong(payload) => Message::Pong(payload.into()),
                WsMessage::Close => Message::Close(None),
            };
            self.stream
                .send(wire)
                .await
                .map_err(|_| WsTransportError::Send)
        })
    }

    fn next_message<'a>(&'a mut self) -> WsFuture<'a, Option<WsMessage>> {
        Box::pin(async move {
            while let Some(item) = self.stream.next().await {
                match item {
                    Ok(Message::Text(text)) => return Ok(Some(WsMessage::Text(text.to_string()))),
                    Ok(Message::Binary(bytes)) => {
                        let text = std::str::from_utf8(&bytes)
                            .map_err(|_| WsTransportError::Receive)?
                            .to_owned();
                        return Ok(Some(WsMessage::Text(text)));
                    }
                    Ok(Message::Ping(payload)) => {
                        return Ok(Some(WsMessage::Ping(payload.to_vec())));
                    }
                    Ok(Message::Pong(payload)) => {
                        return Ok(Some(WsMessage::Pong(payload.to_vec())));
                    }
                    Ok(Message::Close(_)) => return Ok(None),
                    Ok(Message::Frame(_)) => continue,
                    Err(TungsteniteError::ConnectionClosed | TungsteniteError::AlreadyClosed) => {
                        return Ok(None)
                    }
                    Err(err) => return Err(classify_tungstenite_receive_error(&err)),
                }
            }
            Ok(None)
        })
    }

    fn close<'a>(&'a mut self) -> WsFuture<'a, ()> {
        Box::pin(async move {
            match self.stream.close(None).await {
                Ok(())
                | Err(TungsteniteError::ConnectionClosed | TungsteniteError::AlreadyClosed) => {
                    Ok(())
                }
                Err(_) => Err(WsTransportError::Closed),
            }
        })
    }
}

fn classify_tungstenite_connect_error(err: TungsteniteError) -> WsTransportError {
    match err {
        TungsteniteError::Http(resp) => {
            let status = resp.status().as_u16();
            if status == 401 {
                WsTransportError::Unauthorized
            } else {
                WsTransportError::HttpStatus(status)
            }
        }
        TungsteniteError::Tls(_) => WsTransportError::Tls,
        TungsteniteError::Url(_) => WsTransportError::InvalidUrl,
        TungsteniteError::HttpFormat(_) => WsTransportError::InvalidHeader,
        TungsteniteError::Io(ref io_err) if is_tls_error_chain(io_err) => WsTransportError::Tls,
        _ => WsTransportError::Connect,
    }
}

fn classify_tungstenite_receive_error(err: &TungsteniteError) -> WsTransportError {
    match err {
        TungsteniteError::Tls(_) => WsTransportError::Tls,
        TungsteniteError::Io(io_err) if is_tls_error_chain(io_err) => WsTransportError::Tls,
        _ => WsTransportError::Receive,
    }
}

/// Scripted step emitted by a synthetic [`FakeWsConnectionScript`].
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeWsStep {
    /// Immediately deliver a message result (`Ok(None)` simulates clean EOF).
    Message(Result<Option<WsMessage>, WsTransportError>),
    /// Yield `Poll::Pending` once so heartbeat/idle `select!` branches can fire deterministically.
    PendingOnce,
}

/// Pre-scripted inbound message sequence for one synthetic [`FakeWsTransport`] connection.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, Default)]
pub struct FakeWsConnectionScript {
    steps: VecDeque<FakeWsStep>,
    fail_on_send: Option<WsTransportError>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeWsConnectionScript {
    /// Creates a script from explicit [`FakeWsStep`] items.
    #[must_use]
    pub fn new<I>(steps: I) -> Self
    where
        I: IntoIterator<Item = FakeWsStep>,
    {
        Self {
            steps: steps.into_iter().collect(),
            fail_on_send: None,
        }
    }

    /// Creates a script yielding UTF-8 text frames in sequence followed by clean closure.
    #[must_use]
    pub fn from_text_frames<I, S>(frames: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let steps = frames
            .into_iter()
            .map(|s| FakeWsStep::Message(Ok(Some(WsMessage::Text(s.into())))));
        Self::new(steps)
    }

    /// Configures outbound `send` calls on this connection to fail with `err`.
    #[must_use]
    pub fn with_send_error(mut self, err: WsTransportError) -> Self {
        self.fail_on_send = Some(err);
        self
    }
}

/// Recorded connection attempt captured by [`FakeWsTransport`] with redacted `Debug`.
#[cfg(any(test, feature = "testing"))]
#[derive(Clone)]
pub struct FakeConnectAttempt {
    url: Url,
    token: AuthToken,
}

#[cfg(any(test, feature = "testing"))]
impl FakeConnectAttempt {
    /// Returns the dialed WebSocket URL.
    #[must_use]
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Returns the [`AuthToken`] supplied to `WsTransport::connect`.
    #[must_use]
    pub fn token(&self) -> &AuthToken {
        &self.token
    }
}

#[cfg(any(test, feature = "testing"))]
impl fmt::Debug for FakeConnectAttempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeConnectAttempt")
            .field("url", &self.url.as_str())
            .field("token", &self.token)
            .finish()
    }
}

#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone)]
struct FakeConnectionRecord {
    sent: Arc<StdMutex<Vec<WsMessage>>>,
    closed: Arc<AtomicBool>,
}

/// Deterministic in-memory [`WsTransport`] for offline tests and stateful simulation.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Default)]
pub struct FakeWsTransport {
    outcomes: StdMutex<VecDeque<Result<FakeWsConnectionScript, WsTransportError>>>,
    attempts: StdMutex<Vec<FakeConnectAttempt>>,
    connections: StdMutex<Vec<FakeConnectionRecord>>,
}

#[cfg(any(test, feature = "testing"))]
impl FakeWsTransport {
    /// Creates an empty [`FakeWsTransport`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`FakeWsTransport`] pre-seeded with scripted connection outcomes.
    #[must_use]
    pub fn with_outcomes<I>(outcomes: I) -> Self
    where
        I: IntoIterator<Item = Result<FakeWsConnectionScript, WsTransportError>>,
    {
        Self {
            outcomes: StdMutex::new(outcomes.into_iter().collect()),
            attempts: StdMutex::new(Vec::new()),
            connections: StdMutex::new(Vec::new()),
        }
    }

    /// Appends another connection outcome (`Ok(script)` or `Err(WsTransportError)`).
    pub fn push_outcome(&self, outcome: Result<FakeWsConnectionScript, WsTransportError>) {
        self.outcomes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(outcome);
    }

    /// Returns all recorded dial attempts in chronological order.
    #[must_use]
    pub fn connect_attempts(&self) -> Vec<FakeConnectAttempt> {
        self.attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Returns outbound messages sent on every accepted fake connection, grouped by connection index.
    #[must_use]
    pub fn all_sent_messages(&self) -> Vec<Vec<WsMessage>> {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|rec| {
                rec.sent
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            })
            .collect()
    }

    /// Returns outbound messages sent on `connection_idx`, if that connection existed.
    #[must_use]
    pub fn sent_messages(&self, connection_idx: usize) -> Option<Vec<WsMessage>> {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(connection_idx)
            .map(|rec| {
                rec.sent
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            })
    }

    /// Returns whether `close` was invoked on `connection_idx`.
    #[must_use]
    pub fn was_closed(&self, connection_idx: usize) -> bool {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(connection_idx)
            .is_some_and(|rec| rec.closed.load(Ordering::SeqCst))
    }
}

#[cfg(any(test, feature = "testing"))]
impl WsTransport for FakeWsTransport {
    fn connect<'a>(&'a self, url: Url, token: AuthToken) -> WsFuture<'a, Box<dyn WsConnection>> {
        self.attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(FakeConnectAttempt { url, token });

        let next = self
            .outcomes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Err(WsTransportError::Connect));

        Box::pin(async move {
            let script = next?;
            let sent = Arc::new(StdMutex::new(Vec::new()));
            let closed = Arc::new(AtomicBool::new(false));
            self.connections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(FakeConnectionRecord {
                    sent: Arc::clone(&sent),
                    closed: Arc::clone(&closed),
                });
            Ok(Box::new(FakeWsConnection {
                steps: script.steps,
                fail_on_send: script.fail_on_send,
                sent,
                closed,
            }) as Box<dyn WsConnection>)
        })
    }
}

#[cfg(any(test, feature = "testing"))]
struct FakeWsConnection {
    steps: VecDeque<FakeWsStep>,
    fail_on_send: Option<WsTransportError>,
    sent: Arc<StdMutex<Vec<WsMessage>>>,
    closed: Arc<AtomicBool>,
}

#[cfg(any(test, feature = "testing"))]
struct PendingOnceFuture(bool);

#[cfg(any(test, feature = "testing"))]
impl Future for PendingOnceFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.0 {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

#[cfg(any(test, feature = "testing"))]
impl WsConnection for FakeWsConnection {
    fn send<'a>(&'a mut self, message: WsMessage) -> WsFuture<'a, ()> {
        if let Some(err) = self.fail_on_send.clone() {
            return Box::pin(async move { Err(err) });
        }
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(message);
        Box::pin(async { Ok(()) })
    }

    fn next_message<'a>(&'a mut self) -> WsFuture<'a, Option<WsMessage>> {
        let next = self.steps.pop_front();
        Box::pin(async move {
            match next {
                Some(FakeWsStep::Message(res)) => res,
                Some(FakeWsStep::PendingOnce) => {
                    PendingOnceFuture(false).await;
                    Ok(None)
                }
                None => Ok(None),
            }
        })
    }

    fn close<'a>(&'a mut self) -> WsFuture<'a, ()> {
        self.closed.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tungstenite_transport_rejects_insecure_or_userinfo_urls_before_io() {
        let transport = TungsteniteTransport::new();
        assert_eq!(transport.connect_timeout(), DEFAULT_WS_CONNECT_TIMEOUT);
        let token = AuthToken::new("tok-synth-ws-1").unwrap();

        let insecure = Url::parse("ws://api.remarkets.example.test/").unwrap();
        let err = match transport.connect(insecure, token.clone()).await {
            Ok(_) => panic!("expected InvalidUrl for ws://"),
            Err(err) => err,
        };
        assert_eq!(err, WsTransportError::InvalidUrl);

        let with_creds = Url::parse("wss://user:pass@api.remarkets.example.test/").unwrap();
        let err_creds = match transport.connect(with_creds, token).await {
            Ok(_) => panic!("expected InvalidUrl for embedded userinfo"),
            Err(err) => err,
        };
        assert_eq!(err_creds, WsTransportError::InvalidUrl);
    }

    #[tokio::test]
    async fn tungstenite_transport_enforces_connect_timeout_on_stalled_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            let _ = done_rx.await;
        });

        let transport = TungsteniteTransport::with_connect_timeout(Duration::from_millis(25));
        let url = Url::parse(&format!("wss://127.0.0.1:{}/", addr.port())).unwrap();
        let token = AuthToken::new("tok-timeout-1").unwrap();

        let err = match transport.connect(url, token).await {
            Ok(_) => panic!("expected Timeout on stalled TLS handshake"),
            Err(err) => err,
        };
        assert_eq!(err, WsTransportError::Timeout);
        let _ = done_tx.send(());
        let _ = server.await;
    }

    #[tokio::test]
    async fn fake_ws_transport_records_redacted_attempts_and_sent_frames() {
        let script = FakeWsConnectionScript::from_text_frames([r#"{"type":"hb"}"#]);
        let transport = FakeWsTransport::with_outcomes([Ok(script)]);
        let url = Url::parse("wss://api.remarkets.example.test/").unwrap();
        let token = AuthToken::new("tok-secret-fake-ws").unwrap();

        let mut conn = transport.connect(url, token).await.unwrap();
        conn.send(WsMessage::Text("smd-payload".to_owned()))
            .await
            .unwrap();
        assert_eq!(
            conn.next_message().await.unwrap(),
            Some(WsMessage::Text(r#"{"type":"hb"}"#.to_owned()))
        );
        assert_eq!(conn.next_message().await.unwrap(), None);
        conn.close().await.unwrap();

        let attempts = transport.connect_attempts();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].token().expose_secret(), "tok-secret-fake-ws");
        assert!(!format!("{attempts:?}").contains("tok-secret-fake-ws"));
        assert_eq!(
            transport.sent_messages(0).unwrap(),
            vec![WsMessage::Text("smd-payload".to_owned())]
        );
        assert!(transport.was_closed(0));
    }
}
