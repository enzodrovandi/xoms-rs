//! Private offline synthetic testing harness (`pyxoms._pyxoms._testing`, excluded from `__all__`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use tokio::sync::Notify;
use url::Url;

use xoms_core::clock::{Clock, Sleeper, SystemClock, TokioSleeper};
use xoms_core::config::{
    AuthToken, Credentials as CoreCredentials, Environment, XomsConfig as CoreXomsConfig,
};
use xoms_core::rest::{
    AuthManager, HttpFuture, HttpRequest, HttpResponse, HttpTransport, HttpTransportError,
    AUTH_TOKEN_PATH, INSTRUMENTS_ALL_PATH, INSTRUMENTS_DETAILS_PATH,
};
use xoms_core::types::ParsedSymbol as CoreParsedSymbol;
use xoms_core::ws::{WsConnection, WsFuture, WsMessage, WsTransport, WsTransportError};

use crate::client::MarketDataClient;
use crate::errors::{config_err, protocol_err};
use crate::stream::{MarketDataStream, StreamFactory};
use crate::types::{RetryPolicy, WsConfig, XomsConfig};

#[derive(Default)]
struct GateInner {
    released: AtomicBool,
    notify: Notify,
}

impl GateInner {
    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_released(&self) -> bool {
        self.released.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        loop {
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.notify.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// Deterministic async gate allowing Python tests to release gated Tokio futures on demand.
#[pyclass(frozen, module = "pyxoms._testing")]
#[derive(Clone)]
pub struct SyntheticGate {
    inner: Arc<GateInner>,
}

#[pymethods]
impl SyntheticGate {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(GateInner::default()),
        }
    }

    fn release(&self) {
        self.inner.release();
    }

    #[getter]
    fn is_released(&self) -> bool {
        self.inner.is_released()
    }
}

struct SyntheticHttpTransport {
    auth_status: u16,
    catalog_json: String,
    details_json: Option<String>,
    wait_gate: Option<Arc<GateInner>>,
}

impl HttpTransport for SyntheticHttpTransport {
    fn send<'a>(&'a self, request: HttpRequest) -> HttpFuture<'a> {
        let path = request.url().path().to_owned();
        let auth_status = self.auth_status;
        let catalog_json = self.catalog_json.clone();
        let details_json = self.details_json.clone();
        let wait_gate = self.wait_gate.clone();

        Box::pin(async move {
            if path.ends_with(AUTH_TOKEN_PATH) {
                if auth_status == 200 {
                    return Ok(HttpResponse::new(
                        200,
                        [("X-Auth-Token", "synth-stage4-token")],
                        Vec::new(),
                    ));
                }
                return Ok(HttpResponse::new(auth_status, [("", ""); 0], Vec::new()));
            }
            if let Some(gate) = wait_gate {
                gate.wait().await;
            }
            if path.ends_with(INSTRUMENTS_ALL_PATH) {
                return Ok(HttpResponse::new(
                    200,
                    [("", ""); 0],
                    catalog_json.into_bytes(),
                ));
            }
            if path.ends_with(INSTRUMENTS_DETAILS_PATH) {
                let body = details_json.unwrap_or_else(|| "[]".to_owned());
                return Ok(HttpResponse::new(200, [("", ""); 0], body.into_bytes()));
            }
            Err(HttpTransportError::Connect)
        })
    }
}

struct GatedConnSpec {
    frames: VecDeque<String>,
    wait_before_frames: Option<Arc<GateInner>>,
    hold_open_gate: Option<Arc<GateInner>>,
    disconnect_after_frames: bool,
}

struct GatedWsConnection {
    spec: GatedConnSpec,
    waited_before: bool,
}

impl WsConnection for GatedWsConnection {
    fn send<'a>(&'a mut self, _message: WsMessage) -> WsFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn next_message<'a>(&'a mut self) -> WsFuture<'a, Option<WsMessage>> {
        Box::pin(async move {
            if !self.waited_before {
                self.waited_before = true;
                if let Some(gate) = self.spec.wait_before_frames.as_ref() {
                    gate.wait().await;
                }
            }
            if let Some(frame) = self.spec.frames.pop_front() {
                return Ok(Some(WsMessage::Text(frame)));
            }
            if let Some(gate) = self.spec.hold_open_gate.as_ref() {
                gate.wait().await;
            }
            if self.spec.disconnect_after_frames {
                return Err(WsTransportError::Receive);
            }
            Ok(None)
        })
    }

    fn close<'a>(&'a mut self) -> WsFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

struct GatedWsTransport {
    conns: Mutex<VecDeque<GatedConnSpec>>,
}

impl WsTransport for GatedWsTransport {
    fn connect<'a>(&'a self, _url: Url, _token: AuthToken) -> WsFuture<'a, Box<dyn WsConnection>> {
        let next = self.conns.lock().unwrap().pop_front();
        Box::pin(async move {
            let Some(spec) = next else {
                return Err(WsTransportError::Connect);
            };
            Ok(Box::new(GatedWsConnection {
                spec,
                waited_before: false,
            }) as Box<dyn WsConnection>)
        })
    }
}

fn synthetic_core_config() -> PyResult<CoreXomsConfig> {
    let creds =
        CoreCredentials::new("synth-py-user", "synth-py-pass!", None).map_err(config_err)?;
    CoreXomsConfig::new(
        Environment::Remarket,
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    .map_err(config_err)
}

#[pyfunction]
#[pyo3(signature = (
    catalog_json,
    *,
    auth_status=200,
    details_json=None,
    wait_gate=None,
    max_retries=1,
))]
fn create_synthetic_client(
    catalog_json: String,
    auth_status: u16,
    details_json: Option<String>,
    wait_gate: Option<&SyntheticGate>,
    max_retries: u32,
) -> PyResult<MarketDataClient> {
    let py_cfg = XomsConfig::from_core(synthetic_core_config()?);
    let http: Arc<dyn HttpTransport> = Arc::new(SyntheticHttpTransport {
        auth_status,
        catalog_json,
        details_json,
        wait_gate: wait_gate.map(|g| Arc::clone(&g.inner)),
    });
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let sleeper: Arc<dyn Sleeper> = Arc::new(TokioSleeper);
    let ws_cfg = WsConfig::from(xoms_core::ws::WsConfig::default());
    let retry = RetryPolicy::from(xoms_core::rest::RetryPolicy {
        max_retries,
        ..xoms_core::rest::RetryPolicy::default()
    });

    Ok(MarketDataClient::from_custom(
        py_cfg, ws_cfg, retry, http, None, clock, sleeper,
    ))
}

#[pyfunction]
#[pyo3(signature = (
    frames,
    *,
    symbols=None,
    auth_status=200,
    ws_config=None,
    wait_gate_before_frames=None,
    hold_open_gate=None,
    reconnect_frames=None,
))]
#[allow(clippy::too_many_arguments)]
fn create_synthetic_stream(
    frames: Vec<String>,
    symbols: Option<Vec<String>>,
    auth_status: u16,
    ws_config: Option<&WsConfig>,
    wait_gate_before_frames: Option<&SyntheticGate>,
    hold_open_gate: Option<&SyntheticGate>,
    reconnect_frames: Option<Vec<String>>,
) -> PyResult<MarketDataStream> {
    let config = synthetic_core_config()?;
    let http: Arc<dyn HttpTransport> = Arc::new(SyntheticHttpTransport {
        auth_status,
        catalog_json: "[]".to_owned(),
        details_json: None,
        wait_gate: None,
    });
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let sleeper: Arc<dyn Sleeper> = Arc::new(TokioSleeper);
    let auth = Arc::new(AuthManager::new(config.clone(), http, Arc::clone(&clock)));

    let mut initial_products = Vec::new();
    if let Some(syms) = symbols {
        for sym in syms {
            initial_products.push(
                CoreParsedSymbol::parse(&sym)
                    .map_err(protocol_err)?
                    .to_product_id(),
            );
        }
    }

    let mut conns = VecDeque::new();
    let wait_before = wait_gate_before_frames.map(|g| Arc::clone(&g.inner));
    let hold_open = hold_open_gate.map(|g| Arc::clone(&g.inner));

    if let Some(second_frames) = reconnect_frames {
        conns.push_back(GatedConnSpec {
            frames: frames.into_iter().collect(),
            wait_before_frames: wait_before,
            hold_open_gate: None,
            disconnect_after_frames: true,
        });
        conns.push_back(GatedConnSpec {
            frames: second_frames.into_iter().collect(),
            wait_before_frames: None,
            hold_open_gate: hold_open,
            disconnect_after_frames: false,
        });
    } else {
        conns.push_back(GatedConnSpec {
            frames: frames.into_iter().collect(),
            wait_before_frames: wait_before,
            hold_open_gate: hold_open,
            disconnect_after_frames: false,
        });
    }

    let ws_transport: Arc<dyn WsTransport> = Arc::new(GatedWsTransport {
        conns: Mutex::new(conns),
    });

    let core_ws_config = ws_config.map(|cfg| cfg.to_core()).unwrap_or_default();

    Ok(MarketDataStream::from_factory(
        StreamFactory::Custom {
            config,
            ws_config: core_ws_config,
            auth,
            transport: ws_transport,
            clock,
            sleeper,
        },
        initial_products,
    ))
}

/// Registers the private `_testing` submodule inside `_pyxoms`.
pub fn register(py: Python<'_>, parent: &Bound<'_, PyModule>) -> PyResult<()> {
    let sub = PyModule::new(py, "_testing")?;
    sub.add_class::<SyntheticGate>()?;
    sub.add_function(wrap_pyfunction!(create_synthetic_client, &sub)?)?;
    sub.add_function(wrap_pyfunction!(create_synthetic_stream, &sub)?)?;
    parent.add_submodule(&sub)?;
    Ok(())
}
