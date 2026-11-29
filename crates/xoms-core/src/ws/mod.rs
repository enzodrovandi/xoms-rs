//! Sans-I/O WebSocket market data engine, `rustls` transport, and async [`WsClient`].

pub mod client;
pub mod config;
pub mod state;
pub mod transport;

pub use client::{WsClient, WsControl};
pub use config::{
    BackoffPolicy, DeterministicRng, WsConfig, DEFAULT_HEALTHY_SESSION_THRESHOLD,
    DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_IDLE_TIMEOUT, DEFAULT_INITIAL_BACKOFF,
    DEFAULT_JITTER_RATIO_PCT, DEFAULT_JITTER_SEED, DEFAULT_MAX_BACKOFF,
    DEFAULT_MAX_SYMBOLS_PER_BATCH,
};
pub use state::{
    WsCommand, WsEngine, WsEvent, WsFailureReason, WsNotification, WsState, WsStats, WsStepOutput,
};
#[cfg(any(test, feature = "testing"))]
pub use transport::{FakeConnectAttempt, FakeWsConnectionScript, FakeWsStep, FakeWsTransport};
pub use transport::{
    TungsteniteTransport, WsConnection, WsFuture, WsMessage, WsTransport, WsTransportError,
    DEFAULT_WS_CONNECT_TIMEOUT,
};
