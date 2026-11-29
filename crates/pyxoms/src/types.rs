//! Frozen Python domain, configuration, catalog, and conflation types for `pyxoms`.

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::{PyTuple, PyType};

use xoms_core::caucion::{
    CaucionCurrency, CaucionCurve as CoreCaucionCurve, CaucionSymbol as CoreCaucionSymbol,
};
use xoms_core::config::{
    Credentials as CoreCredentials, Environment, XomsConfig as CoreXomsConfig,
};
use xoms_core::conflation::{ConflatedQuote as CoreConflatedQuote, Conflator as CoreConflator};
use xoms_core::error::{ProtocolError as CoreProtocolError, WsError as CoreWsError};
use xoms_core::protocol::md::MarketDataMessage;
use xoms_core::rest::{
    Instrument as CoreInstrument, InstrumentCatalog as CoreInstrumentCatalog,
    RetryPolicy as CoreRetryPolicy,
};
use xoms_core::types::{
    BymaSettlementQuotes as CoreBymaSettlementQuotes, MdEntry, ParsedSymbol as CoreParsedSymbol,
    ProductId as CoreProductId, QuoteLevel as CoreQuoteLevel, Settlement,
    TradePrint as CoreTradePrint,
};
use xoms_core::ws::{BackoffPolicy, WsConfig as CoreWsConfig, WsState, WsStats as CoreWsStats};

use crate::convert::{
    decimal_to_py, instrument_kind_label, opt_date_to_py, opt_decimal_to_py,
    parse_caucion_currency, parse_settlement, timestamp_to_py,
};
use crate::errors::{config_err, protocol_err, ws_err};

/// Redacted credentials wrapper (never exposes username or password to Python repr/str).
#[pyclass(frozen, module = "pyxoms")]
#[derive(Clone)]
pub struct Credentials {
    inner: CoreCredentials,
}

impl Credentials {
    /// Returns the underlying core credentials reference.
    #[must_use]
    pub fn as_core(&self) -> &CoreCredentials {
        &self.inner
    }
}

#[pymethods]
impl Credentials {
    #[new]
    #[pyo3(signature = (username, password, account=None))]
    fn new(username: &str, password: &str, account: Option<String>) -> PyResult<Self> {
        let inner = CoreCredentials::new(username, password, account).map_err(config_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn has_account(&self) -> bool {
        self.inner.expose_account().is_some()
    }

    fn __repr__(&self) -> &'static str {
        "Credentials([REDACTED])"
    }

    fn __str__(&self) -> &'static str {
        "Credentials([REDACTED])"
    }
}

/// Validated client configuration enforcing HTTPS/WSS schemes and environment host guards.
#[pyclass(frozen, module = "pyxoms")]
#[derive(Clone)]
pub struct XomsConfig {
    inner: CoreXomsConfig,
}

impl XomsConfig {
    /// Wraps an already-validated [`CoreXomsConfig`].
    #[cfg(feature = "testing")]
    #[must_use]
    pub(crate) fn from_core(inner: CoreXomsConfig) -> Self {
        Self { inner }
    }

    /// Returns the underlying validated core configuration.
    #[must_use]
    pub fn as_core(&self) -> &CoreXomsConfig {
        &self.inner
    }
}

#[pymethods]
impl XomsConfig {
    #[new]
    fn new(env: &str, api_url: &str, ws_url: &str, credentials: &Credentials) -> PyResult<Self> {
        let parsed_env = env.parse::<Environment>().map_err(config_err)?;
        let inner = CoreXomsConfig::new(parsed_env, api_url, ws_url, credentials.as_core().clone())
            .map_err(config_err)?;
        Ok(Self { inner })
    }

    #[classmethod]
    fn from_env(_cls: &Bound<'_, PyType>) -> PyResult<Self> {
        let inner = CoreXomsConfig::from_env().map_err(config_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn env(&self) -> String {
        self.inner.env().to_string()
    }

    #[getter]
    fn api_url(&self) -> &str {
        self.inner.api_url().as_str()
    }

    #[getter]
    fn ws_url(&self) -> &str {
        self.inner.ws_url().as_str()
    }

    #[getter]
    fn is_remarket(&self) -> bool {
        self.inner.env().is_remarket()
    }

    #[getter]
    fn is_live(&self) -> bool {
        self.inner.env().is_live()
    }

    fn __repr__(&self) -> String {
        format!(
            "XomsConfig(env='{}', api_url='{}', ws_url='{}', credentials=Credentials([REDACTED]))",
            self.inner.env(),
            self.inner.api_url(),
            self.inner.ws_url(),
        )
    }
}

/// Exponential backoff policy for transient REST failures (`429`, `5xx`, transport errors).
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    inner: CoreRetryPolicy,
}

impl RetryPolicy {
    /// Returns the underlying core [`CoreRetryPolicy`].
    #[must_use]
    pub fn as_core(&self) -> CoreRetryPolicy {
        self.inner
    }
}

impl From<CoreRetryPolicy> for RetryPolicy {
    fn from(inner: CoreRetryPolicy) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl RetryPolicy {
    #[new]
    #[pyo3(signature = (max_retries=2, base_delay_ms=200, max_delay_ms=5000))]
    fn new(max_retries: u32, base_delay_ms: u64, max_delay_ms: u64) -> Self {
        Self {
            inner: CoreRetryPolicy {
                max_retries,
                base_delay: Duration::from_millis(base_delay_ms),
                max_delay: Duration::from_millis(max_delay_ms),
            },
        }
    }

    #[getter]
    fn max_retries(&self) -> u32 {
        self.inner.max_retries
    }

    #[getter]
    fn base_delay_ms(&self) -> u64 {
        u64::try_from(self.inner.base_delay.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn max_delay_ms(&self) -> u64 {
        u64::try_from(self.inner.max_delay.as_millis()).unwrap_or(u64::MAX)
    }

    fn __repr__(&self) -> String {
        format!(
            "RetryPolicy(max_retries={}, base_delay_ms={}, max_delay_ms={})",
            self.max_retries(),
            self.base_delay_ms(),
            self.max_delay_ms(),
        )
    }
}

/// Validated WebSocket engine configuration (batch size, heartbeats, and reconnect backoff).
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct WsConfig {
    inner: CoreWsConfig,
}

impl WsConfig {
    /// Returns a cloned core [`CoreWsConfig`].
    #[must_use]
    pub fn to_core(&self) -> CoreWsConfig {
        self.inner.clone()
    }
}

fn parse_subscription_entries(raw: Option<Vec<String>>) -> PyResult<Option<Vec<MdEntry>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    let mut seen = HashSet::new();
    let mut parsed = Vec::with_capacity(items.len());
    for entry in items {
        let code = MdEntry::from_str(&entry)
            .map_err(|err| ws_err(CoreWsError::Config(err.to_string())))?;
        if seen.insert(code) {
            parsed.push(code);
        }
    }
    Ok(Some(parsed))
}

impl From<CoreWsConfig> for WsConfig {
    fn from(inner: CoreWsConfig) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl WsConfig {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        max_symbols_per_batch=50,
        subscription_level=1,
        subscription_depth=Some(1),
        heartbeat_interval_ms=30_000,
        idle_timeout_ms=90_000,
        healthy_session_threshold_ms=30_000,
        initial_backoff_ms=500,
        max_backoff_ms=30_000,
        jitter_ratio_pct=25,
        max_reconnect_attempts=None,
        subscription_entries=None,
    ))]
    fn new(
        max_symbols_per_batch: usize,
        subscription_level: u8,
        subscription_depth: Option<u8>,
        heartbeat_interval_ms: u64,
        idle_timeout_ms: u64,
        healthy_session_threshold_ms: u64,
        initial_backoff_ms: u64,
        max_backoff_ms: u64,
        jitter_ratio_pct: u8,
        max_reconnect_attempts: Option<u32>,
        subscription_entries: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let parsed_entries = parse_subscription_entries(subscription_entries)?;
        let inner = CoreWsConfig {
            max_symbols_per_batch,
            subscription_level,
            subscription_depth,
            subscription_entries: parsed_entries,
            heartbeat_interval: Duration::from_millis(heartbeat_interval_ms),
            idle_timeout: Duration::from_millis(idle_timeout_ms),
            healthy_session_threshold: Duration::from_millis(healthy_session_threshold_ms),
            backoff: BackoffPolicy {
                initial_delay: Duration::from_millis(initial_backoff_ms),
                max_delay: Duration::from_millis(max_backoff_ms),
                jitter_ratio_pct,
                max_reconnect_attempts,
            },
            ..CoreWsConfig::default()
        };
        inner.validate().map_err(ws_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn max_symbols_per_batch(&self) -> usize {
        self.inner.max_symbols_per_batch
    }

    #[getter]
    fn subscription_level(&self) -> u8 {
        self.inner.subscription_level
    }

    #[getter]
    fn subscription_depth(&self) -> Option<u8> {
        self.inner.subscription_depth
    }

    #[getter]
    fn heartbeat_interval_ms(&self) -> u64 {
        u64::try_from(self.inner.heartbeat_interval.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn idle_timeout_ms(&self) -> u64 {
        u64::try_from(self.inner.idle_timeout.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn healthy_session_threshold_ms(&self) -> u64 {
        u64::try_from(self.inner.healthy_session_threshold.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn initial_backoff_ms(&self) -> u64 {
        u64::try_from(self.inner.backoff.initial_delay.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn max_backoff_ms(&self) -> u64 {
        u64::try_from(self.inner.backoff.max_delay.as_millis()).unwrap_or(u64::MAX)
    }

    #[getter]
    fn jitter_ratio_pct(&self) -> u8 {
        self.inner.backoff.jitter_ratio_pct
    }

    #[getter]
    fn max_reconnect_attempts(&self) -> Option<u32> {
        self.inner.backoff.max_reconnect_attempts
    }

    #[getter]
    fn subscription_entries(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        self.inner
            .subscription_entries
            .as_ref()
            .map(|entries| {
                let labels: Vec<&'static str> =
                    entries.iter().map(|entry| entry.as_str()).collect();
                PyTuple::new(py, labels).map(Bound::unbind)
            })
            .transpose()
    }

    fn __repr__(&self) -> String {
        format!(
            "WsConfig(max_symbols_per_batch={}, subscription_level={}, subscription_depth={:?}, heartbeat_interval_ms={}, idle_timeout_ms={})",
            self.inner.max_symbols_per_batch,
            self.inner.subscription_level,
            self.inner.subscription_depth,
            self.heartbeat_interval_ms(),
            self.idle_timeout_ms(),
        )
    }
}

/// Wire instrument identifier (`symbol` + `market_id`, defaulting to `"ROFX"`).
#[pyclass(frozen, eq, hash, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ProductId {
    inner: CoreProductId,
}

impl ProductId {
    /// Returns the underlying core [`CoreProductId`].
    #[must_use]
    pub fn as_core(&self) -> &CoreProductId {
        &self.inner
    }
}

impl From<CoreProductId> for ProductId {
    fn from(inner: CoreProductId) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl ProductId {
    #[new]
    #[pyo3(signature = (symbol, market_id="ROFX"))]
    fn new(symbol: &str, market_id: &str) -> PyResult<Self> {
        let inner = CoreProductId::new(symbol, market_id).map_err(protocol_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn symbol(&self) -> &str {
        &self.inner.symbol
    }

    #[getter]
    fn market_id(&self) -> &str {
        &self.inner.market_id
    }

    fn __repr__(&self) -> String {
        format!(
            "ProductId(symbol={:?}, market_id={:?})",
            self.inner.symbol, self.inner.market_id
        )
    }
}

/// Single price/size level in a bid (`BI`) or offer (`OF`) book side.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct QuoteLevel {
    inner: CoreQuoteLevel,
}

impl From<CoreQuoteLevel> for QuoteLevel {
    fn from(inner: CoreQuoteLevel) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl QuoteLevel {
    #[getter]
    fn price(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        decimal_to_py(py, self.inner.price)
    }

    #[getter]
    fn size(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.size)
    }

    fn __repr__(&self) -> String {
        match self.inner.size {
            Some(sz) => format!(
                "QuoteLevel(price=Decimal('{}'), size=Decimal('{}'))",
                self.inner.price, sz
            ),
            None => format!(
                "QuoteLevel(price=Decimal('{}'), size=None)",
                self.inner.price
            ),
        }
    }
}

/// Last trade or index print with exact `Decimal` fields and optional UTC `datetime`.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct TradePrint {
    inner: CoreTradePrint,
}

impl From<CoreTradePrint> for TradePrint {
    fn from(inner: CoreTradePrint) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl TradePrint {
    #[getter]
    fn price(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        decimal_to_py(py, self.inner.price)
    }

    #[getter]
    fn size(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.size)
    }

    #[getter]
    fn date(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.inner
            .date
            .map(|ts| timestamp_to_py(py, ts))
            .transpose()
    }

    fn __repr__(&self) -> String {
        format!(
            "TradePrint(price=Decimal('{}'), size={:?}, date={:?})",
            self.inner.price,
            self.inner.size.map(|d| d.to_string()),
            self.inner.date.map(|ts| ts.to_string()),
        )
    }
}

/// Parsed BYMA caucion contract (`MERV - XMEV - <PESOS|DOLAR|CABLE> - <1..=365>D`).
#[pyclass(frozen, eq, hash, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CaucionSymbol {
    inner: CoreCaucionSymbol,
}

impl From<CoreCaucionSymbol> for CaucionSymbol {
    fn from(inner: CoreCaucionSymbol) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl CaucionSymbol {
    #[classmethod]
    fn parse(_cls: &Bound<'_, PyType>, raw: &str) -> PyResult<Self> {
        let inner = CoreCaucionSymbol::parse(raw).map_err(protocol_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn currency(&self) -> &'static str {
        self.inner.currency.as_wire_segment()
    }

    #[getter]
    fn iso_code(&self) -> &'static str {
        self.inner.currency.iso_code()
    }

    #[getter]
    fn term_days(&self) -> u16 {
        self.inner.term.days()
    }

    #[getter]
    fn wire_symbol(&self) -> String {
        self.inner.wire_symbol()
    }

    fn to_product_id(&self) -> ProductId {
        ProductId::from(self.inner.to_product_id())
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "CaucionSymbol(currency={:?}, term_days={})",
            self.currency(),
            self.term_days()
        )
    }
}

/// Normalized symbol classification distinguishing BYMA settlements, cauciones, indices, and futures.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct ParsedSymbol {
    inner: CoreParsedSymbol,
}

impl From<CoreParsedSymbol> for ParsedSymbol {
    fn from(inner: CoreParsedSymbol) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl ParsedSymbol {
    #[classmethod]
    fn parse(_cls: &Bound<'_, PyType>, raw: &str) -> PyResult<Self> {
        let inner = CoreParsedSymbol::parse(raw).map_err(protocol_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn raw(&self) -> &str {
        self.inner.raw()
    }

    #[getter]
    fn kind(&self) -> &'static str {
        instrument_kind_label(self.inner.kind())
    }

    #[getter]
    fn byma_ticker(&self) -> Option<&str> {
        self.inner.byma_ticker()
    }

    #[getter]
    fn settlement(&self) -> Option<&'static str> {
        self.inner.settlement().map(Settlement::as_str)
    }

    #[getter]
    fn caucion(&self) -> Option<CaucionSymbol> {
        self.inner.caucion().map(CaucionSymbol::from)
    }

    #[getter]
    fn is_index(&self) -> bool {
        self.inner.is_index()
    }

    fn to_product_id(&self) -> ProductId {
        ProductId::from(self.inner.to_product_id())
    }

    fn __repr__(&self) -> String {
        format!("ParsedSymbol(raw={:?}, kind={:?})", self.raw(), self.kind())
    }
}

/// Separate BYMA settlement slots (`CI`, `24hs`, `48hs`) never collapsing books across tenors.
#[pyclass(frozen, module = "pyxoms")]
pub struct BymaSettlementQuotes {
    ci: Option<Py<PyAny>>,
    t24h: Option<Py<PyAny>>,
    t48h: Option<Py<PyAny>>,
}

impl BymaSettlementQuotes {
    /// Builds a Python [`BymaSettlementQuotes`] by mapping each present core slot.
    pub fn from_core_refs<T, F>(
        py: Python<'_>,
        src: &CoreBymaSettlementQuotes<&T>,
        map: F,
    ) -> PyResult<Self>
    where
        F: Fn(Python<'_>, &T) -> PyResult<Py<PyAny>>,
    {
        Ok(Self {
            ci: src.ci().map(|item| map(py, item)).transpose()?,
            t24h: src.t24h().map(|item| map(py, item)).transpose()?,
            t48h: src.t48h().map(|item| map(py, item)).transpose()?,
        })
    }
}

#[pymethods]
impl BymaSettlementQuotes {
    #[getter]
    fn ci(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.ci.as_ref().map(|obj| obj.clone_ref(py))
    }

    #[getter]
    fn t24h(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.t24h.as_ref().map(|obj| obj.clone_ref(py))
    }

    #[getter]
    fn t48h(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.t48h.as_ref().map(|obj| obj.clone_ref(py))
    }

    fn get(&self, py: Python<'_>, settlement: &str) -> PyResult<Option<Py<PyAny>>> {
        let slot = match parse_settlement(settlement)? {
            Settlement::Ci => &self.ci,
            Settlement::T24h => &self.t24h,
            Settlement::T48h => &self.t48h,
        };
        Ok(slot.as_ref().map(|obj| obj.clone_ref(py)))
    }

    #[classmethod]
    fn __class_getitem__(cls: &Bound<'_, PyType>, _item: &Bound<'_, PyAny>) -> Py<PyType> {
        cls.clone().unbind()
    }

    fn __repr__(&self) -> String {
        format!(
            "BymaSettlementQuotes(has_ci={}, has_24hs={}, has_48hs={})",
            self.ci.is_some(),
            self.t24h.is_some(),
            self.t48h.is_some(),
        )
    }
}

/// Ordered caucion term curve for a single currency (`PESOS`, `DOLAR`, or `CABLE`), sorted shortest-to-longest.
#[pyclass(frozen, module = "pyxoms")]
pub struct CaucionCurve {
    currency: CaucionCurrency,
    entries: Vec<(u16, Py<PyAny>)>,
}

impl CaucionCurve {
    /// Builds a Python [`CaucionCurve`] from a core [`CoreCaucionCurve`].
    pub fn from_core_refs<T, F>(
        py: Python<'_>,
        curve: &CoreCaucionCurve<&T>,
        map: F,
    ) -> PyResult<Self>
    where
        F: Fn(Python<'_>, &T) -> PyResult<Py<PyAny>>,
    {
        let mut entries = Vec::with_capacity(curve.len());
        for (term, item) in curve.iter() {
            entries.push((term.days(), map(py, item)?));
        }
        Ok(Self {
            currency: curve.currency(),
            entries,
        })
    }
}

#[pymethods]
impl CaucionCurve {
    #[getter]
    fn currency(&self) -> &'static str {
        self.currency.as_wire_segment()
    }

    #[getter]
    fn iso_code(&self) -> &'static str {
        self.currency.iso_code()
    }

    fn __len__(&self) -> usize {
        self.entries.len()
    }

    #[getter]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn get(&self, py: Python<'_>, term_days: u16) -> Option<Py<PyAny>> {
        let idx = self
            .entries
            .binary_search_by_key(&term_days, |(days, _)| *days)
            .ok()?;
        Some(self.entries[idx].1.clone_ref(py))
    }

    fn shortest(&self, py: Python<'_>) -> Option<(u16, Py<PyAny>)> {
        self.entries
            .first()
            .map(|(days, obj)| (*days, obj.clone_ref(py)))
    }

    fn longest(&self, py: Python<'_>) -> Option<(u16, Py<PyAny>)> {
        self.entries
            .last()
            .map(|(days, obj)| (*days, obj.clone_ref(py)))
    }

    fn items(&self, py: Python<'_>) -> Vec<(u16, Py<PyAny>)> {
        self.entries
            .iter()
            .map(|(days, obj)| (*days, obj.clone_ref(py)))
            .collect()
    }

    #[classmethod]
    fn __class_getitem__(cls: &Bound<'_, PyType>, _item: &Bound<'_, PyAny>) -> Py<PyType> {
        cls.clone().unbind()
    }

    fn __repr__(&self) -> String {
        format!(
            "CaucionCurve(currency={:?}, len={})",
            self.currency(),
            self.entries.len()
        )
    }
}

/// Normalized instrument metadata entry decoded from `/rest/instruments/{all,details}`.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct Instrument {
    inner: CoreInstrument,
}

impl From<CoreInstrument> for Instrument {
    fn from(inner: CoreInstrument) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl Instrument {
    #[getter]
    fn symbol(&self) -> &str {
        &self.inner.symbol
    }

    #[getter]
    fn market_id(&self) -> &str {
        self.inner.market_id.as_str()
    }

    #[getter]
    fn parsed(&self) -> Option<ParsedSymbol> {
        self.inner.parsed.clone().map(ParsedSymbol::from)
    }

    #[getter]
    fn segment(&self) -> Option<&str> {
        self.inner.segment.as_deref()
    }

    #[getter]
    fn cfi_code(&self) -> Option<&str> {
        self.inner.cfi_code.as_deref()
    }

    #[getter]
    fn currency(&self) -> Option<&str> {
        self.inner.currency.as_deref()
    }

    #[getter]
    fn maturity_date(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_date_to_py(py, self.inner.maturity_date)
    }

    #[getter]
    fn min_price_increment(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.min_price_increment)
    }

    #[getter]
    fn tick_size(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.tick_size)
    }

    #[getter]
    fn min_trade_vol(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.min_trade_vol)
    }

    #[getter]
    fn max_trade_vol(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.max_trade_vol)
    }

    #[getter]
    fn contract_multiplier(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.contract_multiplier)
    }

    #[getter]
    fn round_lot(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.round_lot)
    }

    #[getter]
    fn security_description(&self) -> Option<&str> {
        self.inner.security_description.as_deref()
    }

    fn __repr__(&self) -> String {
        format!(
            "Instrument(symbol={:?}, market_id={:?}, segment={:?})",
            self.inner.symbol,
            self.inner.market_id.as_str(),
            self.inner.segment
        )
    }
}

/// Deduplicated, indexed instrument catalog preserving separate BYMA settlements.
#[pyclass(frozen, module = "pyxoms")]
#[derive(Clone)]
pub struct InstrumentCatalog {
    inner: Arc<CoreInstrumentCatalog>,
}

impl From<CoreInstrumentCatalog> for InstrumentCatalog {
    fn from(catalog: CoreInstrumentCatalog) -> Self {
        Self {
            inner: Arc::new(catalog),
        }
    }
}

#[pymethods]
impl InstrumentCatalog {
    #[classmethod]
    fn parse_json(cls: &Bound<'_, PyType>, payload: &str) -> PyResult<Self> {
        let catalog = cls
            .py()
            .detach(|| CoreInstrumentCatalog::parse_json_str(payload))
            .map_err(protocol_err)?;
        Ok(Self::from(catalog))
    }

    fn to_json(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| self.inner.to_json()).map_err(protocol_err)
    }

    fn __len__(&self) -> usize {
        self.inner.len()
    }

    #[getter]
    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[getter]
    fn skipped_count(&self) -> usize {
        self.inner.skipped_count()
    }

    fn instruments(&self) -> Vec<Instrument> {
        self.inner
            .instruments()
            .iter()
            .cloned()
            .map(Instrument::from)
            .collect()
    }

    fn get(&self, symbol: &str) -> Option<Instrument> {
        self.inner.get(symbol).cloned().map(Instrument::from)
    }

    fn contains(&self, symbol: &str) -> bool {
        self.inner.contains(symbol)
    }

    fn symbols(&self) -> Vec<String> {
        self.inner.symbols().map(str::to_owned).collect()
    }

    fn byma_settlements(&self, py: Python<'_>, ticker: &str) -> PyResult<BymaSettlementQuotes> {
        let quotes = self.inner.byma_settlements(ticker);
        BymaSettlementQuotes::from_core_refs(py, &quotes, |py, inst| {
            Ok(Py::new(py, Instrument::from((*inst).clone()))?.into_any())
        })
    }

    fn caucion_curve(&self, py: Python<'_>, currency: &str) -> PyResult<CaucionCurve> {
        let cur = parse_caucion_currency(currency)?;
        let curve = self.inner.caucion_curve(cur);
        CaucionCurve::from_core_refs(py, &curve, |py, inst| {
            Ok(Py::new(py, Instrument::from((*inst).clone()))?.into_any())
        })
    }

    fn filter_by_segment(&self, segment: &str) -> Vec<Instrument> {
        self.inner
            .filter_by_segment(segment)
            .into_iter()
            .cloned()
            .map(Instrument::from)
            .collect()
    }

    fn __repr__(&self) -> String {
        format!("InstrumentCatalog(len={})", self.inner.len())
    }
}

/// Latest conflated market-data state for a single instrument across snapshots and partial deltas.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct ConflatedQuote {
    inner: CoreConflatedQuote,
}

impl From<CoreConflatedQuote> for ConflatedQuote {
    fn from(inner: CoreConflatedQuote) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl ConflatedQuote {
    #[getter]
    fn instrument(&self) -> ProductId {
        ProductId::from(self.inner.instrument.clone())
    }

    #[getter]
    fn parsed_symbol(&self) -> Option<ParsedSymbol> {
        self.inner.parsed_symbol.clone().map(ParsedSymbol::from)
    }

    #[getter]
    fn timestamp(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        timestamp_to_py(py, self.inner.timestamp)
    }

    #[getter]
    fn bids(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let items: Vec<QuoteLevel> = self
            .inner
            .bids
            .iter()
            .cloned()
            .map(QuoteLevel::from)
            .collect();
        Ok(PyTuple::new(py, items)?.unbind())
    }

    #[getter]
    fn offers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let items: Vec<QuoteLevel> = self
            .inner
            .offers
            .iter()
            .cloned()
            .map(QuoteLevel::from)
            .collect();
        Ok(PyTuple::new(py, items)?.unbind())
    }

    #[getter]
    fn best_bid(&self) -> Option<QuoteLevel> {
        self.inner.best_bid().cloned().map(QuoteLevel::from)
    }

    #[getter]
    fn best_offer(&self) -> Option<QuoteLevel> {
        self.inner.best_offer().cloned().map(QuoteLevel::from)
    }

    #[getter]
    fn last(&self) -> Option<TradePrint> {
        self.inner.last.clone().map(TradePrint::from)
    }

    #[getter]
    fn index_value(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.index_value)
    }

    #[getter]
    fn open(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.open)
    }

    #[getter]
    fn close(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.close)
    }

    #[getter]
    fn settlement_price(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.settlement_price)
    }

    #[getter]
    fn open_interest(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.open_interest)
    }

    #[getter]
    fn effective_volume(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.effective_volume)
    }

    #[getter]
    fn nominal_volume(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.nominal_volume)
    }

    #[getter]
    fn trade_volume(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.trade_volume)
    }

    #[getter]
    fn high(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.high)
    }

    #[getter]
    fn low(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        opt_decimal_to_py(py, self.inner.low)
    }

    #[getter]
    fn settlement(&self) -> Option<&'static str> {
        self.inner.settlement().map(Settlement::as_str)
    }

    #[getter]
    fn caucion(&self) -> Option<CaucionSymbol> {
        self.inner.caucion().map(CaucionSymbol::from)
    }

    #[getter]
    fn update_count(&self) -> u64 {
        self.inner.update_count
    }

    #[getter]
    fn sequence(&self) -> u64 {
        self.inner.sequence
    }

    fn __repr__(&self) -> String {
        format!(
            "ConflatedQuote(symbol={:?}, update_count={}, sequence={})",
            self.inner.instrument.symbol, self.inner.update_count, self.inner.sequence
        )
    }
}

/// Maps a core [`WsState`] to a stable lowercase string identifier.
#[must_use]
pub fn ws_state_label(state: &WsState) -> &'static str {
    match state {
        WsState::Disconnected => "disconnected",
        WsState::Authenticating => "authenticating",
        WsState::Connecting => "connecting",
        WsState::Connected => "connected",
        WsState::BackoffWaiting { .. } => "backoff_waiting",
        WsState::Failed(_) => "failed",
        WsState::Closed => "closed",
    }
}

/// Cumulative counters and lifecycle state for a [`crate::stream::MarketDataStream`].
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct WsStats {
    #[pyo3(get)]
    state: String,
    #[pyo3(get)]
    connections_established: u64,
    #[pyo3(get)]
    reconnects_scheduled: u64,
    #[pyo3(get)]
    frames_received: u64,
    #[pyo3(get)]
    md_frames_processed: u64,
    #[pyo3(get)]
    malformed_frames: u64,
    #[pyo3(get)]
    products_pruned: u64,
    #[pyo3(get)]
    batches_sent: u64,
}

impl WsStats {
    /// Constructs a Python [`WsStats`] snapshot from core state and counters.
    #[must_use]
    pub fn from_core(state: &WsState, stats: &CoreWsStats) -> Self {
        Self {
            state: ws_state_label(state).to_owned(),
            connections_established: stats.connections_established,
            reconnects_scheduled: stats.reconnects_scheduled,
            frames_received: stats.frames_received,
            md_frames_processed: stats.md_frames_processed,
            malformed_frames: stats.malformed_frames,
            products_pruned: stats.products_pruned,
            batches_sent: stats.batches_sent,
        }
    }
}

#[pymethods]
impl WsStats {
    fn __repr__(&self) -> String {
        format!(
            "WsStats(state={:?}, connections={}, md_frames={}, pruned={})",
            self.state,
            self.connections_established,
            self.md_frames_processed,
            self.products_pruned,
        )
    }
}

/// Bounded lifecycle event emitted by [`crate::stream::MarketDataStream`].
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct StreamEvent {
    #[pyo3(get)]
    kind: String,
    #[pyo3(get)]
    symbol: Option<String>,
    #[pyo3(get)]
    market_id: Option<String>,
    #[pyo3(get)]
    detail: Option<String>,
}

impl StreamEvent {
    /// Creates a new lifecycle [`StreamEvent`].
    #[must_use]
    pub fn new(
        kind: impl Into<String>,
        symbol: Option<String>,
        market_id: Option<String>,
        detail: Option<String>,
    ) -> Self {
        Self {
            kind: kind.into(),
            symbol,
            market_id,
            detail,
        }
    }
}

#[pymethods]
impl StreamEvent {
    fn __repr__(&self) -> String {
        format!(
            "StreamEvent(kind={:?}, symbol={:?}, market_id={:?}, detail={:?})",
            self.kind, self.symbol, self.market_id, self.detail
        )
    }
}

/// Stateful per-instrument market data conflator usable offline and in benchmarks.
#[pyclass(module = "pyxoms")]
pub struct Conflator {
    inner: Mutex<CoreConflator>,
}

#[pymethods]
impl Conflator {
    #[new]
    fn new() -> Self {
        Self {
            inner: Mutex::new(CoreConflator::new()),
        }
    }

    fn ingest_json(&self, py: Python<'_>, payload: &str) -> PyResult<ConflatedQuote> {
        let quote = py
            .detach(|| -> Result<CoreConflatedQuote, CoreProtocolError> {
                let msg = MarketDataMessage::from_json(payload)?;
                let mut guard = self
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                Ok(guard.ingest(&msg).clone())
            })
            .map_err(protocol_err)?;
        Ok(ConflatedQuote::from(quote))
    }

    fn ingest_json_batch(&self, py: Python<'_>, payloads: Vec<String>) -> PyResult<usize> {
        let count = py
            .detach(|| -> Result<usize, CoreProtocolError> {
                let mut parsed = Vec::with_capacity(payloads.len());
                for payload in &payloads {
                    parsed.push(MarketDataMessage::from_json(payload)?);
                }
                let mut guard = self
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for msg in &parsed {
                    guard.ingest(msg);
                }
                Ok(parsed.len())
            })
            .map_err(protocol_err)?;
        Ok(count)
    }

    fn get(&self, product: &ProductId) -> Option<ConflatedQuote> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .get(product.as_core())
            .cloned()
            .map(ConflatedQuote::from)
    }

    fn get_by_symbol(&self, symbol: &str) -> Option<ConflatedQuote> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .get_by_symbol(symbol)
            .cloned()
            .map(ConflatedQuote::from)
    }

    fn snapshot(&self) -> Vec<ConflatedQuote> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .snapshot()
            .into_iter()
            .map(ConflatedQuote::from)
            .collect()
    }

    fn drain_dirty(&self) -> Vec<ConflatedQuote> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .drain_dirty()
            .into_iter()
            .map(ConflatedQuote::from)
            .collect()
    }

    fn byma_settlements(&self, py: Python<'_>, ticker: &str) -> PyResult<BymaSettlementQuotes> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        conflator_byma_settlements(py, &guard, ticker)
    }

    fn caucion_curve(&self, py: Python<'_>, currency: &str) -> PyResult<CaucionCurve> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        conflator_caucion_curve(py, &guard, currency)
    }

    #[getter]
    fn dirty_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .dirty_count()
    }

    fn __len__(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    #[getter]
    fn is_empty(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    #[getter]
    fn total_ingested(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total_ingested()
    }

    #[getter]
    fn sequence(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sequence()
    }

    fn remove(&self, product: &ProductId) -> Option<ConflatedQuote> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(product.as_core())
            .map(ConflatedQuote::from)
    }

    fn clear(&self) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    fn __repr__(&self) -> String {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        format!(
            "Conflator(instruments={}, dirty={}, total_ingested={})",
            guard.len(),
            guard.dirty_count(),
            guard.total_ingested()
        )
    }
}

/// Converts BYMA settlement quotes from a [`CoreConflator`] into a Python [`BymaSettlementQuotes`].
pub(crate) fn conflator_byma_settlements(
    py: Python<'_>,
    conflator: &CoreConflator,
    ticker: &str,
) -> PyResult<BymaSettlementQuotes> {
    let quotes = conflator.byma_settlements(ticker);
    BymaSettlementQuotes::from_core_refs(py, &quotes, |py, quote| {
        Ok(Py::new(py, ConflatedQuote::from((*quote).clone()))?.into_any())
    })
}

/// Converts a caucion term curve from a [`CoreConflator`] into a Python [`CaucionCurve`].
pub(crate) fn conflator_caucion_curve(
    py: Python<'_>,
    conflator: &CoreConflator,
    currency: &str,
) -> PyResult<CaucionCurve> {
    let cur = parse_caucion_currency(currency)?;
    let curve = conflator.caucion_curve(cur);
    CaucionCurve::from_core_refs(py, &curve, |py, quote| {
        Ok(Py::new(py, ConflatedQuote::from((*quote).clone()))?.into_any())
    })
}
