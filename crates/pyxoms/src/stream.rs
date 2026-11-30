//! Background Tokio actor and cancel-safe `asyncio` [`MarketDataStream`] with conflated or
//! journal delivery.

use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

#[cfg(feature = "testing")]
use xoms_core::clock::{Clock, Sleeper};
use xoms_core::config::XomsConfig as CoreXomsConfig;
use xoms_core::conflation::{ConflatedQuote as CoreConflatedQuote, Conflator as CoreConflator};
use xoms_core::error::{JournalOverflow, WsError as CoreWsError};
use xoms_core::journal::{
    DeliveryMode as CoreDeliveryMode, Journal, JournalEntry as CoreJournalEntry,
    SessionBoundaryKind,
};
use xoms_core::rest::AuthManager;
use xoms_core::types::ProductId as CoreProductId;
#[cfg(feature = "testing")]
use xoms_core::ws::WsTransport;
use xoms_core::ws::{
    WsClient, WsConfig as CoreWsConfig, WsControl, WsNotification, WsState, WsStats as CoreWsStats,
    WsTransportError,
};

use crate::convert::parse_symbol_products;
use crate::errors::{ws_err, ConfigError};
use crate::journal::{entries_to_py, positive_count};
use crate::runtime::{await_then, spawn_lazy_coro, tokio_runtime, CatchUnwindFuture};
use crate::types::{
    conflator_byma_settlements, conflator_caucion_curve, BymaSettlementQuotes, CaucionCurve,
    ConflatedQuote, ProductId, StreamEvent, WsStats,
};

const MAX_STREAM_EVENTS: usize = 256;
const CONTROL_CHANNEL_CAPACITY: usize = 64;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_MAX_ENTRIES: i64 = 1024;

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
    #[cfg(feature = "testing")]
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
            #[cfg(feature = "testing")]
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

/// Delivery policy backing a stream; both variants keep the merged per-instrument state.
enum Delivery {
    Conflated(CoreConflator),
    Journal(Journal),
}

impl Delivery {
    fn new(mode: CoreDeliveryMode) -> Self {
        match mode {
            CoreDeliveryMode::Conflated => Self::Conflated(CoreConflator::new()),
            CoreDeliveryMode::Journal { capacity } => Self::Journal(Journal::new(capacity)),
        }
    }

    const fn conflator(&self) -> &CoreConflator {
        match self {
            Self::Conflated(conflator) => conflator,
            Self::Journal(journal) => journal.conflator(),
        }
    }

    /// Single source of truth for "a read of `kind` has data waiting", shared by the readiness
    /// wait and the drain so the retry loop cannot disagree with what a drain would return.
    fn has_pending(&self, kind: ReadKind) -> bool {
        match (kind, self) {
            (ReadKind::Dirty, Self::Conflated(conflator)) => conflator.dirty_count() > 0,
            (ReadKind::Journal(_), Self::Journal(journal)) => !journal.is_empty(),
            _ => false,
        }
    }

    const fn journal(&self) -> Option<&Journal> {
        match self {
            Self::Conflated(_) => None,
            Self::Journal(journal) => Some(journal),
        }
    }
}

struct SharedStreamState {
    delivery: Delivery,
    state: WsState,
    stats: CoreWsStats,
    pruned_products: BTreeSet<CoreProductId>,
    events: VecDeque<StreamEvent>,
    dropped_events: u64,
    fatal_error: Option<CoreWsError>,
    closed: bool,
}

impl SharedStreamState {
    fn new(mode: CoreDeliveryMode) -> Self {
        Self {
            delivery: Delivery::new(mode),
            state: WsState::Disconnected,
            stats: CoreWsStats::default(),
            pruned_products: BTreeSet::new(),
            events: VecDeque::new(),
            dropped_events: 0,
            fatal_error: None,
            closed: false,
        }
    }

    fn push_event(&mut self, event: StreamEvent) {
        if self.events.len() >= MAX_STREAM_EVENTS {
            self.events.pop_front();
            self.dropped_events = self.dropped_events.saturating_add(1);
        }
        self.events.push_back(event);
    }

    fn sync_from_client(&mut self, client: &WsClient) {
        self.state = client.state().clone();
        self.stats = *client.stats();
        self.pruned_products = client.pruned_products().clone();
    }

    /// Fatal error or clean close: reads return what is pending, then this terminal outcome.
    const fn is_terminal(&self) -> bool {
        self.fatal_error.is_some() || self.closed
    }

    /// Records a journal overflow as the stream's terminal error (ADR 0003, Decision 4).
    fn record_overflow(&mut self, ready_tx: &watch::Sender<ReadyState>, overflow: JournalOverflow) {
        let (symbol, market_id) = overflow.product.as_ref().map_or((None, None), |p| {
            (Some(p.symbol.clone()), Some(p.market_id.clone()))
        });
        self.push_event(StreamEvent::new(
            "journal_overflow",
            symbol,
            market_id,
            Some(overflow.to_string()),
        ));
        let err = CoreWsError::JournalOverflow(overflow);
        self.fatal_error = Some(err.clone());
        self.closed = true;
        self.state = WsState::Closed;
        transition_ready(ready_tx, ReadyState::Failed(err));
    }

    /// Records a session boundary in journal mode; returns `false` when it overflowed.
    fn mark_boundary(
        &mut self,
        client: &WsClient,
        ready_tx: &watch::Sender<ReadyState>,
        kind: SessionBoundaryKind,
    ) -> bool {
        let Delivery::Journal(journal) = &mut self.delivery else {
            return true;
        };
        match journal.mark_session_boundary(client.now_utc(), kind) {
            Ok(()) => true,
            Err(overflow) => {
                self.record_overflow(ready_tx, overflow);
                false
            }
        }
    }
}

/// Delivery family of a stream, fixed at construction (no lock needed to check it).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Conflated,
    Journal,
}

impl From<CoreDeliveryMode> for Mode {
    fn from(mode: CoreDeliveryMode) -> Self {
        match mode {
            CoreDeliveryMode::Conflated => Self::Conflated,
            CoreDeliveryMode::Journal { .. } => Self::Journal,
        }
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

/// Async WebSocket market data stream backed by a background Tokio actor.
///
/// The Tokio actor runs outside the Python GIL, continuously pumping the socket,
/// replying to heartbeats, handling reconnects and anti-batch-poisoning, and merging
/// partial deltas into a shared quote table. Delivery is conflated by default, or a bounded
/// lossless journal when created with `DeliveryMode.journal(capacity)`.
#[pyclass(module = "pyxoms")]
pub struct MarketDataStream {
    mode: Mode,
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    ready_tx: Arc<watch::Sender<ReadyState>>,
    actor: Arc<Mutex<ActorSlot>>,
}

impl MarketDataStream {
    pub(crate) fn from_factory(
        factory: StreamFactory,
        initial_products: Vec<CoreProductId>,
        delivery: CoreDeliveryMode,
    ) -> Self {
        let (version_tx, _) = watch::channel(0u64);
        let (ready_tx, _) = watch::channel(ReadyState::Pending);
        Self {
            mode: Mode::from(delivery),
            shared: Arc::new(RwLock::new(SharedStreamState::new(delivery))),
            version_tx: Arc::new(version_tx),
            ready_tx: Arc::new(ready_tx),
            actor: Arc::new(Mutex::new(ActorSlot::NotStarted(Some(Box::new(
                PendingStart {
                    factory,
                    initial_products,
                },
            ))))),
        }
    }

    /// Rejects a read method that belongs to the other delivery mode.
    fn require_mode(&self, expected: Mode, method: &str) -> PyResult<()> {
        match (expected, self.mode) {
            (Mode::Journal, Mode::Conflated) => Err(ConfigError::new_err(format!(
                "{method} requires delivery=DeliveryMode.journal(capacity); this stream uses \
                 conflated delivery"
            ))),
            (Mode::Conflated, Mode::Journal) => Err(ConfigError::new_err(format!(
                "{method} is not available with journal delivery; use drain_journal(), \
                 wait_journal(), or journal()"
            ))),
            _ => Ok(()),
        }
    }

    fn subscribe_products_inner(
        &self,
        py: Python<'_>,
        products: Vec<CoreProductId>,
    ) -> PyResult<Py<PyAny>> {
        let actor = Arc::clone(&self.actor);
        let shared = Arc::clone(&self.shared);
        spawn_lazy_coro(
            py,
            async move {
                let control_tx = {
                    let mut guard = actor
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match &mut *guard {
                        ActorSlot::NotStarted(Some(pending)) => {
                            pending.initial_products.extend(products);
                            return Ok(());
                        }
                        ActorSlot::NotStarted(None) | ActorSlot::Closed => {
                            return Err(ws_err(CoreWsError::Closed));
                        }
                        ActorSlot::Running { control_tx, .. } => control_tx.clone(),
                    }
                };

                if control_tx
                    .send(WsControl::Subscribe(products))
                    .await
                    .is_err()
                {
                    // Clone under the lock, convert after releasing it: `ws_err` may take the GIL.
                    let fatal = shared
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .fatal_error
                        .clone();
                    return Err(ws_err(fatal.unwrap_or(CoreWsError::Closed)));
                }
                Ok(())
            },
            |py, ()| Ok(py.None()),
        )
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
    #[pyo3(signature = (timeout_ms=None))]
    fn start(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Py<PyAny>> {
        let actor = Arc::clone(&self.actor);
        let shared = Arc::clone(&self.shared);
        let version_tx = Arc::clone(&self.version_tx);
        let ready_tx = Arc::clone(&self.ready_tx);
        let timeout = timeout_ms.map(Duration::from_millis);
        spawn_lazy_coro(
            py,
            async move {
                start_actor(&actor, &shared, &version_tx, &ready_tx, timeout)
                    .await
                    .map_err(ws_err)
            },
            |py, ()| Ok(py.None()),
        )
    }

    fn subscribe(&self, py: Python<'_>, symbols: Vec<String>) -> PyResult<Py<PyAny>> {
        let products = parse_symbol_products(&symbols)?;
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
        self.require_mode(Mode::Conflated, "wait_dirty()")?;
        let timeout = timeout_ms.map(Duration::from_millis);
        cancel_safe_read(
            py,
            &self.shared,
            &self.version_tx,
            ReadKind::Dirty,
            timeout,
            false,
        )
    }

    fn drain_dirty(&self) -> PyResult<Vec<ConflatedQuote>> {
        self.require_mode(Mode::Conflated, "drain_dirty()")?;
        let mut guard = self
            .shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Delivery::Conflated(conflator) = &mut guard.delivery else {
            unreachable!("delivery mode is fixed at construction");
        };
        Ok(conflator
            .drain_dirty()
            .into_iter()
            .map(ConflatedQuote::from)
            .collect())
    }

    #[pyo3(signature = (max_entries=DEFAULT_MAX_ENTRIES))]
    fn drain_journal(&self, py: Python<'_>, max_entries: i64) -> PyResult<Py<PyAny>> {
        self.require_mode(Mode::Journal, "drain_journal()")?;
        let max = positive_count("max_entries", max_entries)?;
        let entries = try_take(&self.shared, &|state| take_journal_or_terminal(state, max))
            .unwrap_or(Ok(Vec::new()))?;
        entries_to_py(py, entries)
    }

    #[pyo3(signature = (timeout_ms=None, max_entries=DEFAULT_MAX_ENTRIES))]
    fn wait_journal(
        &self,
        py: Python<'_>,
        timeout_ms: Option<u64>,
        max_entries: i64,
    ) -> PyResult<Py<PyAny>> {
        self.require_mode(Mode::Journal, "wait_journal()")?;
        let max = positive_count("max_entries", max_entries)?;
        let timeout = timeout_ms.map(Duration::from_millis);
        cancel_safe_read(
            py,
            &self.shared,
            &self.version_tx,
            ReadKind::Journal(max),
            timeout,
            false,
        )
    }

    #[pyo3(signature = (max_entries=DEFAULT_MAX_ENTRIES))]
    fn journal(&self, max_entries: i64) -> PyResult<JournalIterator> {
        self.require_mode(Mode::Journal, "journal()")?;
        Ok(JournalIterator {
            shared: Arc::clone(&self.shared),
            version_tx: Arc::clone(&self.version_tx),
            max_entries: positive_count("max_entries", max_entries)?,
        })
    }

    #[getter]
    fn journal_len(&self) -> Option<usize> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.delivery.journal().map(Journal::len)
    }

    #[getter]
    fn journal_high_watermark(&self) -> Option<usize> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.delivery.journal().map(Journal::high_watermark)
    }

    fn snapshot(&self) -> Vec<ConflatedQuote> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .delivery
            .conflator()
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
            .delivery
            .conflator()
            .get_by_symbol(symbol)
            .cloned()
            .map(ConflatedQuote::from)
    }

    fn byma_settlements(&self, py: Python<'_>, ticker: &str) -> PyResult<BymaSettlementQuotes> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        conflator_byma_settlements(py, guard.delivery.conflator(), ticker)
    }

    fn caucion_curve(&self, py: Python<'_>, currency: &str) -> PyResult<CaucionCurve> {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        conflator_caucion_curve(py, guard.delivery.conflator(), currency)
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
    fn dropped_events(&self) -> u64 {
        self.shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .dropped_events
    }

    #[getter]
    fn is_closed(&self) -> bool {
        self.shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let actor = Arc::clone(&self.actor);
        let shared = Arc::clone(&self.shared);
        let version_tx = Arc::clone(&self.version_tx);
        let ready_tx = Arc::clone(&self.ready_tx);
        spawn_lazy_coro(
            py,
            async move {
                close_actor(&actor, &shared, &version_tx, &ready_tx).await;
                Ok(())
            },
            |py, ()| Ok(py.None()),
        )
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let (actor, shared, version_tx, ready_tx) = {
            let borrowed = slf.borrow(py);
            (
                Arc::clone(&borrowed.actor),
                Arc::clone(&borrowed.shared),
                Arc::clone(&borrowed.version_tx),
                Arc::clone(&borrowed.ready_tx),
            )
        };
        spawn_lazy_coro(
            py,
            async move {
                start_actor(&actor, &shared, &version_tx, &ready_tx, None)
                    .await
                    .map_err(ws_err)?;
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
        let actor = Arc::clone(&self.actor);
        let shared = Arc::clone(&self.shared);
        let version_tx = Arc::clone(&self.version_tx);
        let ready_tx = Arc::clone(&self.ready_tx);
        spawn_lazy_coro(
            py,
            async move {
                close_actor(&actor, &shared, &version_tx, &ready_tx).await;
                Ok(false)
            },
            |py, suppress| Ok(suppress.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.require_mode(Mode::Conflated, "async iteration over the stream")?;
        cancel_safe_read(
            py,
            &self.shared,
            &self.version_tx,
            ReadKind::Dirty,
            None,
            true,
        )
    }

    fn __repr__(&self) -> String {
        let guard = self
            .shared
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &guard.delivery {
            Delivery::Conflated(conflator) => format!(
                "MarketDataStream(closed={}, instruments={}, dirty={})",
                guard.closed,
                conflator.len(),
                conflator.dirty_count()
            ),
            Delivery::Journal(journal) => format!(
                "MarketDataStream(closed={}, instruments={}, journal_len={}, capacity={})",
                guard.closed,
                journal.conflator().len(),
                journal.len(),
                journal.capacity()
            ),
        }
    }
}

/// Async iterator over journal batches returned by `MarketDataStream.journal()`.
#[pyclass(module = "pyxoms")]
pub struct JournalIterator {
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    max_entries: NonZeroUsize,
}

#[pymethods]
impl JournalIterator {
    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        cancel_safe_read(
            py,
            &self.shared,
            &self.version_tx,
            ReadKind::Journal(self.max_entries),
            None,
            true,
        )
    }
}

/// Which destructive read a cancel-safe wait performs once it is ready.
#[derive(Clone, Copy)]
enum ReadKind {
    Dirty,
    Journal(NonZeroUsize),
}

impl ReadKind {
    /// Non-draining readiness: data to read, a fatal error, or a closed stream.
    fn is_ready(self, state: &SharedStreamState) -> bool {
        state.delivery.has_pending(self) || state.is_terminal()
    }
}

/// Readiness half of a cancel-safe read, created only when the read actually starts.
///
/// Resolves to `True` when ready or `False` once the read's deadline has passed. The deadline is
/// fixed on the first call, so retries keep honoring the caller's `timeout_ms`.
#[pyclass(frozen, module = "pyxoms")]
struct ReadyWait {
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    kind: ReadKind,
    timeout: Option<Duration>,
    deadline: Mutex<Option<Instant>>,
}

#[pymethods]
impl ReadyWait {
    fn __call__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // An unrepresentable deadline (huge timeout) means "no deadline".
        let deadline = self.timeout.and_then(|timeout| {
            let mut slot = self
                .deadline
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_none() {
                *slot = Instant::now().checked_add(timeout);
            }
            *slot
        });
        let shared = Arc::clone(&self.shared);
        let version_rx = self.version_tx.subscribe();
        let kind = self.kind;
        spawn_lazy_coro(
            py,
            async move { Ok(wait_ready(&shared, version_rx, kind, deadline).await) },
            |py, ready| Ok(ready.into_pyobject(py)?.to_owned().into_any().unbind()),
        )
    }
}

/// Destructive half of a cancel-safe read, run on the event loop thread in the same step that
/// returns its result. Returns `None` to make the bridge wait again when another reader took the
/// data between readiness and this drain.
#[pyclass(frozen, module = "pyxoms")]
struct ReadDrain {
    shared: Arc<RwLock<SharedStreamState>>,
    kind: ReadKind,
    stop_when_empty: bool,
}

#[pymethods]
impl ReadDrain {
    fn __call__(&self, py: Python<'_>, ready: bool) -> PyResult<Py<PyAny>> {
        match (self.kind, ready) {
            (ReadKind::Dirty, false) => quotes_to_py(py, Vec::new()),
            (ReadKind::Journal(_), false) => entries_to_py(py, Vec::new()),
            (ReadKind::Dirty, true) => self.finish(
                py,
                try_take(&self.shared, &take_dirty_or_terminal),
                quotes_to_py,
            ),
            (ReadKind::Journal(max), true) => self.finish(
                py,
                try_take(&self.shared, &|state| take_journal_or_terminal(state, max)),
                entries_to_py,
            ),
        }
    }
}

impl ReadDrain {
    fn finish<T>(
        &self,
        py: Python<'_>,
        taken: Option<Result<Vec<T>, PyErr>>,
        convert: fn(Python<'_>, Vec<T>) -> PyResult<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let Some(batch) = taken else {
            return Ok(py.None());
        };
        let batch = batch?;
        if self.stop_when_empty && batch.is_empty() {
            return Err(PyStopAsyncIteration::new_err(()));
        }
        convert(py, batch)
    }
}

/// Builds a cancel-safe async read: Tokio only waits for readiness, and the destructive drain runs
/// on the event loop thread in the same step that returns the batch, so cancelling the caller
/// (or an `asyncio.wait_for` timeout) never discards data.
fn cancel_safe_read(
    py: Python<'_>,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    kind: ReadKind,
    timeout: Option<Duration>,
    stop_when_empty: bool,
) -> PyResult<Py<PyAny>> {
    let ready = Py::new(
        py,
        ReadyWait {
            shared: Arc::clone(shared),
            version_tx: Arc::clone(version_tx),
            kind,
            timeout,
            deadline: Mutex::new(None),
        },
    )?;
    let drain = Py::new(
        py,
        ReadDrain {
            shared: Arc::clone(shared),
            kind,
            stop_when_empty,
        },
    )?;
    await_then(py, ready.into_any(), drain.into_any())
}

fn quotes_to_py(py: Python<'_>, quotes: Vec<CoreConflatedQuote>) -> PyResult<Py<PyAny>> {
    let py_quotes: Vec<ConflatedQuote> = quotes.into_iter().map(ConflatedQuote::from).collect();
    Ok(py_quotes.into_pyobject(py)?.unbind())
}

async fn start_actor(
    actor: &Arc<Mutex<ActorSlot>>,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
    timeout: Option<Duration>,
) -> Result<(), CoreWsError> {
    let ready_rx = {
        let mut guard = actor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut *guard {
            ActorSlot::Running { .. } => ready_tx.subscribe(),
            ActorSlot::Closed => {
                let shared_guard = shared
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                return match &shared_guard.fatal_error {
                    Some(err) => Err(err.clone()),
                    None => Err(CoreWsError::Closed),
                };
            }
            ActorSlot::NotStarted(slot) => {
                let pending = slot.take().ok_or(CoreWsError::Closed)?;
                let rt = tokio_runtime().map_err(|err| CoreWsError::Config(err.to_string()))?;
                let client = pending.factory.build()?;
                let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
                let ready_rx = ready_tx.subscribe();

                let handle = rt.spawn(run_stream_actor(
                    client,
                    pending.initial_products,
                    control_rx,
                    Arc::clone(shared),
                    Arc::clone(version_tx),
                    Arc::clone(ready_tx),
                ));
                *guard = ActorSlot::Running { control_tx, handle };
                ready_rx
            }
        }
    };
    match timeout {
        Some(limit) => {
            if let Ok(res) = tokio::time::timeout(limit, await_ready(ready_rx)).await {
                res
            } else {
                close_actor(actor, shared, version_tx, ready_tx).await;
                Err(CoreWsError::Transport(WsTransportError::Timeout))
            }
        }
        None => await_ready(ready_rx).await,
    }
}

async fn close_actor(
    actor: &Arc<Mutex<ActorSlot>>,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
) {
    let taken = {
        let mut guard = actor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match std::mem::replace(&mut *guard, ActorSlot::Closed) {
            ActorSlot::Running { control_tx, handle } => Some((control_tx, handle)),
            ActorSlot::NotStarted(_) | ActorSlot::Closed => None,
        }
    };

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
    transition_ready(ready_tx, ReadyState::Closed);
    bump_version(version_tx);
}

async fn run_stream_actor(
    client: WsClient,
    initial_products: Vec<CoreProductId>,
    control_rx: mpsc::Receiver<WsControl>,
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    ready_tx: Arc<watch::Sender<ReadyState>>,
) {
    let shared_err = Arc::clone(&shared);
    let version_err = Arc::clone(&version_tx);
    let ready_err = Arc::clone(&ready_tx);
    let outcome = CatchUnwindFuture(AssertUnwindSafe(Box::pin(run_stream_actor_inner(
        client,
        initial_products,
        control_rx,
        shared,
        version_tx,
        ready_tx,
    ))))
    .await;
    if outcome.is_err() {
        finish_with_error(
            &shared_err,
            &version_err,
            &ready_err,
            CoreWsError::Config("internal Rust panic in WebSocket stream actor".to_owned()),
        );
    }
}

async fn run_stream_actor_inner(
    mut client: WsClient,
    initial_products: Vec<CoreProductId>,
    mut control_rx: mpsc::Receiver<WsControl>,
    shared: Arc<RwLock<SharedStreamState>>,
    version_tx: Arc<watch::Sender<u64>>,
    ready_tx: Arc<watch::Sender<ReadyState>>,
) {
    if !initial_products.is_empty() {
        if let Err(err) = client.subscribe_products(initial_products).await {
            finish_with_error(&shared, &version_tx, &ready_tx, err);
            return;
        }
    }

    loop {
        match client.next_event_with_control(&mut control_rx).await {
            Ok(Some(notif)) => {
                match apply_notification(&client, notif, &shared, &version_tx, &ready_tx) {
                    Flow::Continue => {}
                    Flow::Stop => break,
                    Flow::Shutdown => {
                        // Send a proper close frame instead of just dropping the client.
                        client.shutdown().await;
                        break;
                    }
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

/// What the actor loop does after applying one notification.
enum Flow {
    Continue,
    /// The engine itself reached a terminal state.
    Stop,
    /// The stream decided to stop (journal overflow); the client must be shut down.
    Shutdown,
}

fn apply_notification(
    client: &WsClient,
    notif: WsNotification,
    shared: &Arc<RwLock<SharedStreamState>>,
    version_tx: &Arc<watch::Sender<u64>>,
    ready_tx: &Arc<watch::Sender<ReadyState>>,
) -> Flow {
    let mut flow = Flow::Continue;
    {
        let mut guard = shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        match notif {
            WsNotification::MarketData(msg) => {
                guard.stats = *client.stats();
                let ingested = match &mut guard.delivery {
                    Delivery::Conflated(conflator) => {
                        conflator.ingest(&msg);
                        Ok(())
                    }
                    Delivery::Journal(journal) => {
                        journal.ingest(&msg, client.now_utc()).map(|_| ())
                    }
                };
                if let Err(overflow) = ingested {
                    guard.record_overflow(ready_tx, overflow);
                    flow = Flow::Shutdown;
                }
            }
            other => {
                guard.sync_from_client(client);
                match other {
                    WsNotification::Connected => {
                        guard.push_event(StreamEvent::new("connected", None, None, None));
                        if guard.mark_boundary(client, ready_tx, SessionBoundaryKind::Connected) {
                            transition_ready(ready_tx, ReadyState::Connected);
                        } else {
                            flow = Flow::Shutdown;
                        }
                    }
                    WsNotification::Disconnected { reason } => {
                        guard.push_event(StreamEvent::new(
                            "disconnected",
                            None,
                            None,
                            Some(reason.to_string()),
                        ));
                        if !guard.mark_boundary(client, ready_tx, SessionBoundaryKind::Disconnected)
                        {
                            flow = Flow::Shutdown;
                        }
                    }
                    WsNotification::MarketData(_) => unreachable!("handled above"),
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
                        transition_ready(ready_tx, ReadyState::Closed);
                        flow = Flow::Stop;
                    }
                    WsNotification::FatalError(err) => {
                        guard.fatal_error = Some(err.clone());
                        guard.closed = true;
                        transition_ready(ready_tx, ReadyState::Failed(err));
                        flow = Flow::Stop;
                    }
                }
            }
        }
    }
    bump_version(version_tx);
    flow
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
    transition_ready(ready_tx, ReadyState::Closed);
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
    transition_ready(ready_tx, ReadyState::Failed(err));
    bump_version(version_tx);
}

fn transition_ready(ready_tx: &watch::Sender<ReadyState>, next: ReadyState) {
    ready_tx.send_if_modified(|state| {
        if matches!(state, ReadyState::Pending) {
            *state = next;
            true
        } else {
            false
        }
    });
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

/// Returns pending data first, then the terminal error, then an empty batch on clean close.
fn take_dirty_or_terminal(
    state: &mut SharedStreamState,
) -> Option<Result<Vec<CoreConflatedQuote>, CoreWsError>> {
    if state.delivery.has_pending(ReadKind::Dirty) {
        if let Delivery::Conflated(conflator) = &mut state.delivery {
            return Some(Ok(conflator.drain_dirty()));
        }
    }
    terminal(state)
}

/// Journal read semantics (ADR 0003, Decision 5): pending entries first, even after overflow or
/// close; then the terminal error; then an empty batch on clean close.
fn take_journal_or_terminal(
    state: &mut SharedStreamState,
    max: NonZeroUsize,
) -> Option<Result<Vec<CoreJournalEntry>, CoreWsError>> {
    if state.delivery.has_pending(ReadKind::Journal(max)) {
        if let Delivery::Journal(journal) = &mut state.delivery {
            return Some(Ok(journal.drain(max)));
        }
    }
    terminal(state)
}

fn terminal<T>(state: &SharedStreamState) -> Option<Result<Vec<T>, CoreWsError>> {
    if !state.is_terminal() {
        return None;
    }
    Some(state.fatal_error.clone().map_or(Ok(Vec::new()), Err))
}

/// Runs `take` under the state lock and converts errors only after releasing it, so the GIL is
/// never requested while the lock is held.
fn try_take<T>(
    shared: &RwLock<SharedStreamState>,
    take: &impl Fn(&mut SharedStreamState) -> Option<Result<Vec<T>, CoreWsError>>,
) -> Option<Result<Vec<T>, PyErr>> {
    let taken = {
        let mut guard = shared
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        take(&mut guard)
    };
    taken.map(|result| result.map_err(ws_err))
}

/// Waits under a read lock until `kind` is ready; returns `false` once `deadline` has passed.
async fn wait_ready(
    shared: &RwLock<SharedStreamState>,
    mut version_rx: watch::Receiver<u64>,
    kind: ReadKind,
    deadline: Option<Instant>,
) -> bool {
    let ready_now = || {
        kind.is_ready(
            &shared
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    };
    loop {
        if ready_now() {
            return true;
        }
        let changed = match deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return false;
                }
                match tokio::time::timeout(remaining, version_rx.changed()).await {
                    Ok(changed) => changed,
                    Err(_) => return false,
                }
            }
            None => version_rx.changed().await,
        };
        if changed.is_err() {
            return ready_now();
        }
    }
}
