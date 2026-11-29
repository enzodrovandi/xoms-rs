//! Background Tokio actor and cancel-safe `asyncio` conflated [`MarketDataStream`].

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use xoms_core::clock::{Clock, Sleeper};
use xoms_core::config::XomsConfig as CoreXomsConfig;
use xoms_core::conflation::Conflator as CoreConflator;
use xoms_core::error::WsError as CoreWsError;
use xoms_core::rest::AuthManager;
use xoms_core::types::{ParsedSymbol as CoreParsedSymbol, ProductId as CoreProductId};
use xoms_core::ws::{
    WsClient, WsConfig as CoreWsConfig, WsControl, WsNotification, WsState, WsStats as CoreWsStats,
    WsTransport,
};

use crate::convert::parse_caucion_currency;
use crate::errors::{protocol_err, ws_err};
use crate::runtime::{spawn_lazy_coro, tokio_runtime};
use crate::types::{
    BymaSettlementQuotes, CaucionCurve, ConflatedQuote, ProductId, StreamEvent, WsStats,
};

const MAX_STREAM_EVENTS: usize = 256;
const CONTROL_CHANNEL_CAPACITY: usize = 64;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
enum ReadyState {
    Pending,
    Connected,
    Failed(CoreWsError),
    Closed,
}

pub(crate) enum StreamFactory {
    Production {
        config: CoreXomsConfig,
        ws_config: CoreWsConfig,
        auth: Arc<AuthManager>,
    },
    Custom {
        config: CoreXomsConfig,
        ws_config: CoreWsConfig,
        auth: Arc<AuthManager>,
        transport: Arc<dyn WsTransport>,
        clock: Arc<dyn Clock>,
        sleeper: Arc<dyn Sleeper>,
    },
}

impl StreamFactory {
    fn build(self) -> Result<WsClient, CoreWsError> {
        match self {
            Self::Production {
                config,
                ws_config,
                auth,
            } => WsClient::new(config, ws_config, auth),
            Self::Custom {
                config,
                ws_config,
                auth,
                transport,
                clock,
                sleeper,
            } => WsClient::with_components(config, ws_config, auth, transport, clock, sleeper),
        }
    }
}

struct SharedStreamState {
    conflator: CoreConflator,
    state: WsState,
    stats: CoreWsStats,
    pruned_products: BTreeSet<CoreProductId>,
    events: VecDeque<StreamEvent>,
    fatal_error: Option<CoreWsError>,
    closed: bool,
}

impl Default for SharedStreamState {
    fn default() -> Self {
        Self {
            conflator: CoreConflator::new(),
            state: WsState::Disconnected,
            stats: CoreWsStats::default(),
            pruned_products: BTreeSet::new(),
            events: VecDeque::new(),
            fatal_error: None,
            closed: false,
        }
    }
}

impl SharedStreamState {
    fn push_event(&mut self, event: StreamEvent) {
        if self.events.len() >= MAX_STREAM_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(event);
    }

    fn sync_from_client(&mut self, client: &WsClient) {
        self.state = client.state().clone();
        self.stats = client.stats().clone();
        self.pruned_products = client.pruned_products().clone();
    }
}

struct PendingStart {
    factory: StreamFactory,
    initial_products: Vec<CoreProductId>,
}

enum ActorSlot {
    NotStarted(Option<Box<PendingStart>>),
    Running {
        control_tx: mpsc::Sender<WsControl>,
        handle: JoinHandle<()>,
    },
    Closed,
}

/// Async conflated WebSocket market data stream backed by a background Tokio actor.
///
/// The Tokio actor runs outside the Python GIL, continuously pumping the socket,
/// replying to heartbeats, handling reconnects and anti-batch-poisoning, and merging
/// partial deltas into a shared conflated quote table.
#[pyclass(module = "pyxoms")]
pub struct MarketDataStream {
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    ready_tx: Arc<watch::Sender<ReadyState>>,
    actor: Mutex<ActorSlot>,
}

impl MarketDataStream {
    pub(crate) fn from_factory(
        factory: StreamFactory,
        initial_products: Vec<CoreProductId>,
    ) -> Self {
        let (version_tx, _) = watch::channel(0u64);
        let (ready_tx, _) = watch::channel(ReadyState::Pending);
        Self {
            shared: Arc::new(RwLock::new(SharedStreamState::default())),
            version_tx: Arc::new(version_tx),
            ready_tx: Arc::new(ready_tx),
            actor: Mutex::new(ActorSlot::NotStarted(Some(Box::new(PendingStart {
                factory,
                initial_products,
            })))),
        }
    }

    fn ensure_started(&self) -> Result<watch::Receiver<ReadyState>, CoreWsError> {
        let mut guard = self
            .actor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *guard {
            ActorSlot::Running { .. } => Ok(self.ready_tx.subscribe()),
            ActorSlot::Closed => {
                let shared = self
                    .shared
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(err) = &shared.fatal_error {
                    Err(err.clone())
                } else {
                    Err(CoreWsError::Closed)
                }
            }
            ActorSlot::NotStarted(slot) => {
                let pending = slot.take().ok_or(CoreWsError::Closed)?;
                let rt = tokio_runtime().map_err(|err| CoreWsError::Config(err.to_string()))?;
                let client = pending.factory.build()?;
                let initial_products = pending.initial_products;
                let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
                let shared = Arc::clone(&self.shared);
                let version_tx = Arc::clone(&self.version_tx);
                let ready_tx = Arc::clone(&self.ready_tx);
                let ready_rx = self.ready_tx.subscribe();

                let handle = rt.spawn(run_stream_actor(
                    client_wrapper_init(client, initial_products),
                    control_rx,
                    shared,
                    version_tx,
                    ready_tx,
                ));
                *guard = ActorSlot::Running { control_tx, handle };
                Ok(ready_rx)
            }
        }
    }

    fn start_coro(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let ready_rx = self.ensure_started().map_err(ws_err)?;
        spawn_lazy_coro(
            py,
            async move { await_ready(ready_rx).await.map_err(ws_err) },
            |py, ()| Ok(py.None()),
        )
    }

    fn subscribe_products_inner(
        &self,
        py: Python<'_>,
        products: Vec<CoreProductId>,
    ) -> PyResult<Py<PyAny>> {
        let pending_send = {
            let mut guard = self
                .actor
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &mut *guard {
                ActorSlot::NotStarted(Some(pending)) => {
                    pending.initial_products.extend(products);
                    None
                }
                ActorSlot::NotStarted(None) | ActorSlot::Closed => {
                    return Err(ws_err(CoreWsError::Closed));
                }
                ActorSlot::Running { control_tx, .. } => Some((control_tx.clone(), products)),
            }
        };

        let shared = Arc::clone(&self.shared);
        spawn_lazy_coro(
            py,
            async move {
                if let Some((tx, products)) = pending_send {
                    if tx.send(WsControl::Subscribe(products)).await.is_err() {
                        let guard = shared
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if let Some(err) = &guard.fatal_error {
                            return Err(ws_err(err.clone()));
                        }
                        return Err(ws_err(CoreWsError::Closed));
                    }
                }
                Ok(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    fn close_coro(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let close_fut = self.begin_close();
        spawn_lazy_coro(
            py,
            async move {
                close_fut.await;
                Ok(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    fn begin_close(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let taken = {
            let mut guard = self
                .actor
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match std::mem::replace(&mut *guard, ActorSlot::Closed) {
                ActorSlot::Running { control_tx, handle } => Some((control_tx, handle)),
                ActorSlot::NotStarted(_) | ActorSlot::Closed => None,
            }
        };

        let shared = Arc::clone(&self.shared);
        let version_tx = Arc::clone(&self.version_tx);
        let ready_tx = Arc::clone(&self.ready_tx);

        async move {
            if let Some((control_tx, mut handle)) = taken {
                let _ = control_tx.send(WsControl::Shutdown).await;
                if tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut handle)
                    .await
                    .is_err()
                {
                    handle.abort();
                }
            }
            {
                let mut guard = shared
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.closed = true;
                guard.state = WsState::Closed;
            }
            ready_tx.send_if_modified(|state| {
                if matches!(state, ReadyState::Pending) {
                    *state = ReadyState::Closed;
                    true
                } else {
                    false
                }
            });
            bump_version(&version_tx);
        }
    }
}

impl Drop for MarketDataStream {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.actor.lock() {
            if let ActorSlot::Running { handle, .. } =
                std::mem::replace(&mut *guard, ActorSlot::Closed)
            {
                handle.abort();
            }
        }
    }
}

#[pymethods]
impl MarketDataStream {
    fn start(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.start_coro(py)
    }

    fn subscribe(&self, py: Python<'_>, symbols: Vec<String>) -> PyResult<Py<PyAny>> {
        let mut products = Vec::with_capacity(symbols.len());
        for sym in &symbols {
            products.push(
                CoreParsedSymbol::parse(sym)
                    .map_err(protocol_err)?
                    .to_product_id(),
            );
        }
        self.subscribe_products_inner(py, products)
    }

    fn subscribe_products(
        &self,
        py: Python<'_>,
        products: Vec<Py<ProductId>>,
    ) -> PyResult<Py<PyAny>> {
        let core_products: Vec<CoreProductId> = products
            .into_iter()
            .map(|p| p.borrow(py).as_core().clone())
            .collect();
        self.subscribe_products_inner(py, core_products)
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn wait_dirty(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Py<PyAny>> {
        let shared = Arc::clone(&self.shared);
        let version_rx = self.version_tx.subscribe();
        let timeout = timeout_ms.map(Duration::from_millis);
        spawn_lazy_coro(
            py,
            async move { wait_dirty_impl(shared, version_rx, timeout).await },
            |py, quotes| {
                let py_quotes: Vec<ConflatedQuote> =
                    quotes.into_iter().map(ConflatedQuote::from).collect();
                Ok(py_quotes.into_pyobject(py)?.unbind())
            },
        )
    }

    fn drain_dirty(&self) -> Vec<ConflatedQuote> {
        let mut guard = self
            .shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .conflator
            .drain_dirty()
            .into_iter()
            .map(ConflatedQuote::from)
            .collect()
    }

    fn snapshot(&self) -> Vec<ConflatedQuote> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .conflator
            .snapshot()
            .into_iter()
            .map(ConflatedQuote::from)
            .collect()
    }

    fn get_quote(&self, symbol: &str) -> Option<ConflatedQuote> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .conflator
            .get_by_symbol(symbol)
            .cloned()
            .map(ConflatedQuote::from)
    }

    fn byma_settlements(&self, py: Python<'_>, ticker: &str) -> PyResult<BymaSettlementQuotes> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let quotes = guard.conflator.byma_settlements(ticker);
        BymaSettlementQuotes::from_core_refs(py, &quotes, |py, quote| {
            Ok(Py::new(py, ConflatedQuote::from((*quote).clone()))?.into_any())
        })
    }

    fn caucion_curve(&self, py: Python<'_>, currency: &str) -> PyResult<CaucionCurve> {
        let cur = parse_caucion_currency(currency)?;
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let curve = guard.conflator.caucion_curve(cur);
        CaucionCurve::from_core_refs(py, &curve, |py, quote| {
            Ok(Py::new(py, ConflatedQuote::from((*quote).clone()))?.into_any())
        })
    }

    fn stats(&self) -> WsStats {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        WsStats::from_core(&guard.state, &guard.stats)
    }

    fn pruned_products(&self) -> Vec<ProductId> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .pruned_products
            .iter()
            .cloned()
            .map(ProductId::from)
            .collect()
    }

    fn drain_events(&self) -> Vec<StreamEvent> {
        let mut guard = self
            .shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.events.drain(..).collect()
    }

    #[getter]
    fn is_closed(&self) -> bool {
        self.shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.close_coro(py)
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let ready_rx = slf.borrow(py).ensure_started().map_err(ws_err)?;
        spawn_lazy_coro(
            py,
            async move {
                await_ready(ready_rx).await.map_err(ws_err)?;
                Ok(slf)
            },
            |_, stream| Ok(stream.into_any()),
        )
    }

    fn __aexit__(
        &self,
        py: Python<'_>,
        _exc_type: &Bound<'_, PyAny>,
        _exc_val: &Bound<'_, PyAny>,
        _exc_tb: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let close_fut = self.begin_close();
        spawn_lazy_coro(
            py,
            async move {
                close_fut.await;
                Ok(false)
            },
            |py, suppress| Ok(suppress.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let shared = Arc::clone(&self.shared);
        let version_rx = self.version_tx.subscribe();
        spawn_lazy_coro(
            py,
            async move {
                let batch = wait_dirty_impl(shared, version_rx, None).await?;
                if batch.is_empty() {
                    return Err(PyStopAsyncIteration::new_err(()));
                }
                Ok(batch)
            },
            |py, quotes| {
                let py_quotes: Vec<ConflatedQuote> =
                    quotes.into_iter().map(ConflatedQuote::from).collect();
                Ok(py_quotes.into_pyobject(py)?.unbind())
            },
        )
    }

    fn __repr__(&self) -> String {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        format!(
            "MarketDataStream(closed={}, instruments={}, dirty={})",
            guard.closed,
            guard.conflator.len(),
            guard.conflator.dirty_count()
        )
    }
}

struct ActorClientSeed {
    client: WsClient,
    initial_products: Vec<CoreProductId>,
}

fn client_wrapper_init(client: WsClient, initial_products: Vec<CoreProductId>) -> ActorClientSeed {
    ActorClientSeed {
        client,
        initial_products,
    }
}

async fn run_stream_actor(
    seed: ActorClientSeed,
    mut control_rx: mpsc::Receiver<WsControl>,
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    ready_tx: Arc<watch::Sender<ReadyState>>,
) {
    let mut client = seed.client;
    if !seed.initial_products.is_empty() {
        if let Err(err) = client.subscribe_products(seed.initial_products).await {
            finish_with_error(&shared, &version_tx, &ready_tx, err);
            return;
        }
    }

    loop {
        match client.next_event_with_control(&mut control_rx).await {
            Ok(Some(notif)) => {
                let should_break =
                    apply_notification(&client, notif, &shared, &version_tx, &ready_tx);
                if should_break {
                    break;
                }
            }
            Ok(None) => {
                finish_closed(&client, &shared, &version_tx, &ready_tx);
                break;
            }
            Err(err) => {
                finish_with_error(&shared, &version_tx, &ready_tx, err);
                break;
            }
        }
    }
}

fn apply_notification(
    client: &WsClient,
    notif: WsNotification,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
) -> bool {
    let mut closed = false;
    {
        let mut guard = shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.sync_from_client(client);

        match notif {
            WsNotification::Connected => {
                guard.push_event(StreamEvent::new("connected", None, None, None));
                ready_tx.send_if_modified(|state| {
                    if matches!(state, ReadyState::Pending) {
                        *state = ReadyState::Connected;
                        true
                    } else {
                        false
                    }
                });
            }
            WsNotification::Disconnected { reason } => {
                guard.push_event(StreamEvent::new(
                    "disconnected",
                    None,
                    None,
                    Some(reason.to_string()),
                ));
            }
            WsNotification::MarketData(msg) => {
                guard.conflator.ingest(&msg);
            }
            WsNotification::ProductPruned { product, reason } => {
                guard.push_event(StreamEvent::new(
                    "product_pruned",
                    Some(product.symbol),
                    Some(product.market_id),
                    Some(reason),
                ));
            }
            WsNotification::ServerError(frame) => {
                guard.push_event(StreamEvent::new(
                    "server_error",
                    None,
                    None,
                    Some(frame.description),
                ));
            }
            WsNotification::MalformedFrame(err) => {
                guard.push_event(StreamEvent::new(
                    "malformed_frame",
                    None,
                    None,
                    Some(err.to_string()),
                ));
            }
            WsNotification::Closed => {
                guard.closed = true;
                guard.push_event(StreamEvent::new("closed", None, None, None));
                ready_tx.send_if_modified(|state| {
                    if matches!(state, ReadyState::Pending) {
                        *state = ReadyState::Closed;
                        true
                    } else {
                        false
                    }
                });
                closed = true;
            }
            WsNotification::FatalError(err) => {
                guard.fatal_error = Some(err.clone());
                guard.closed = true;
                ready_tx.send_if_modified(|state| {
                    if matches!(state, ReadyState::Pending) {
                        *state = ReadyState::Failed(err);
                        true
                    } else {
                        false
                    }
                });
                closed = true;
            }
        }
    }
    bump_version(version_tx);
    closed
}

fn finish_closed(
    client: &WsClient,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
) {
    {
        let mut guard = shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.sync_from_client(client);
        guard.closed = true;
    }
    ready_tx.send_if_modified(|state| {
        if matches!(state, ReadyState::Pending) {
            *state = ReadyState::Closed;
            true
        } else {
            false
        }
    });
    bump_version(version_tx);
}

fn finish_with_error(
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
    err: CoreWsError,
) {
    {
        let mut guard = shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.fatal_error = Some(err.clone());
        guard.closed = true;
    }
    ready_tx.send_if_modified(|state| {
        if matches!(state, ReadyState::Pending) {
            *state = ReadyState::Failed(err);
            true
        } else {
            false
        }
    });
    bump_version(version_tx);
}

fn bump_version(version_tx: &watch::Sender<u64>) {
    version_tx.send_modify(|v| *v = v.wrapping_add(1));
}

async fn await_ready(mut ready_rx: watch::Receiver<ReadyState>) -> Result<(), CoreWsError> {
    loop {
        let current = ready_rx.borrow_and_update().clone();
        match current {
            ReadyState::Connected => return Ok(()),
            ReadyState::Failed(err) => return Err(err),
            ReadyState::Closed => return Err(CoreWsError::Closed),
            ReadyState::Pending => {
                if ready_rx.changed().await.is_err() {
                    return Err(CoreWsError::Closed);
                }
            }
        }
    }
}

async fn wait_dirty_impl(
    shared: Arc<RwLock<SharedStreamState>>,
    mut version_rx: watch::Receiver<u64>,
    timeout: Option<Duration>,
) -> Result<Vec<xoms_core::conflation::ConflatedQuote>, PyErr> {
    let start = Instant::now();
    loop {
        {
            let mut guard = shared
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.conflator.dirty_count() > 0 {
                return Ok(guard.conflator.drain_dirty());
            }
            if let Some(err) = &guard.fatal_error {
                return Err(ws_err(err.clone()));
            }
            if guard.closed {
                return Ok(Vec::new());
            }
        }

        if let Some(limit) = timeout {
            let Some(remaining) = limit.checked_sub(start.elapsed()) else {
                return Ok(Vec::new());
            };
            if remaining.is_zero() {
                return Ok(Vec::new());
            }
            match tokio::time::timeout(remaining, version_rx.changed()).await {
                Err(_) => return Ok(Vec::new()),
                Ok(Err(_)) => continue,
                Ok(Ok(())) => continue,
            }
        } else if version_rx.changed().await.is_err() {
            let mut guard = shared
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.conflator.dirty_count() > 0 {
                return Ok(guard.conflator.drain_dirty());
            }
            if let Some(err) = &guard.fatal_error {
                return Err(ws_err(err.clone()));
            }
            return Ok(Vec::new());
        }
    }
}
