//! Asynchronous REST client (`auth` + `catalog`) over `rustls`.

pub mod auth;
pub mod catalog;
pub mod client;
pub mod transport;

pub use auth::{AuthManager, TokenCache, AUTH_TOKEN_PATH, DEFAULT_TOKEN_TTL};
pub use catalog::{Instrument, InstrumentCatalog, INSTRUMENTS_ALL_PATH, INSTRUMENTS_DETAILS_PATH};
pub use client::{FakeSleeper, RestClient, RetryPolicy, SleepFuture, Sleeper, TokioSleeper};
pub use transport::{
    build_endpoint_url, HttpFuture, HttpMethod, HttpRequest, HttpResponse, HttpTransport,
    HttpTransportError, ReqwestTransport, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT,
};
