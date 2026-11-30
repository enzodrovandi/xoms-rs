//! Python value objects for the opt-in journal delivery mode (ADR 0003).

use std::num::NonZeroUsize;

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use xoms_core::journal::{
    DeliveryMode as CoreDeliveryMode, JournalEntry as CoreJournalEntry,
    MarketDataEntry as CoreMarketDataEntry, SessionBoundary as CoreSessionBoundary,
    SessionBoundaryKind,
};
use xoms_core::protocol::md::MarketDataMessage;
use xoms_core::types::QuoteLevel as CoreQuoteLevel;

use crate::convert::{opt_decimal_to_py, timestamp_to_py};
use crate::errors::ConfigError;
use crate::types::{ConflatedQuote, ParsedSymbol, ProductId, QuoteLevel, TradePrint};

/// Validates a positive Python integer argument as a [`NonZeroUsize`].
pub(crate) fn positive_count(name: &str, value: i64) -> PyResult<NonZeroUsize> {
    usize::try_from(value)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| ConfigError::new_err(format!("{name} must be >= 1, got {value}")))
}

/// How a [`crate::stream::MarketDataStream`] delivers market data updates.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DeliveryMode {
    inner: CoreDeliveryMode,
}

impl DeliveryMode {
    pub(crate) const fn to_core(self) -> CoreDeliveryMode {
        self.inner
    }
}

#[pymethods]
impl DeliveryMode {
    /// Latest merged state per instrument; intermediate updates are coalesced (default).
    #[staticmethod]
    fn conflated() -> Self {
        Self {
            inner: CoreDeliveryMode::Conflated,
        }
    }

    /// Every update retained in arrival order in a bounded journal of `capacity` entries.
    #[staticmethod]
    fn journal(capacity: i64) -> PyResult<Self> {
        Ok(Self {
            inner: CoreDeliveryMode::Journal {
                capacity: positive_count("capacity", capacity)?,
            },
        })
    }

    #[getter]
    const fn kind(&self) -> &'static str {
        match self.inner {
            CoreDeliveryMode::Conflated => "conflated",
            CoreDeliveryMode::Journal { .. } => "journal",
        }
    }

    #[getter]
    fn capacity(&self) -> Option<usize> {
        match self.inner {
            CoreDeliveryMode::Conflated => None,
            CoreDeliveryMode::Journal { capacity } => Some(capacity.get()),
        }
    }

    fn __repr__(&self) -> String {
        match self.inner {
            CoreDeliveryMode::Conflated => "DeliveryMode.conflated()".to_owned(),
            CoreDeliveryMode::Journal { capacity } => {
                format!("DeliveryMode.journal(capacity={capacity})")
            }
        }
    }
}

fn book_side(
    py: Python<'_>,
    present: bool,
    levels: &[CoreQuoteLevel],
) -> PyResult<Option<Py<PyTuple>>> {
    if !present {
        return Ok(None);
    }
    let items: Vec<QuoteLevel> = levels.iter().cloned().map(QuoteLevel::from).collect();
    Ok(Some(PyTuple::new(py, items)?.unbind()))
}

/// One `Md` update exactly as decoded from the wire.
///
/// `bids` / `offers` are `None` when the frame omitted that book side and `()` when the frame
/// explicitly cleared it (`"BI": []` / `"OF": []`).
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct MarketDataDelta {
    inner: MarketDataMessage,
}

#[pymethods]
impl MarketDataDelta {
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
    fn bids(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        book_side(py, self.inner.has_bids, &self.inner.bids)
    }

    #[getter]
    fn offers(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        book_side(py, self.inner.has_offers, &self.inner.offers)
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

    fn __repr__(&self) -> String {
        format!(
            "MarketDataDelta(symbol={:?}, has_bids={}, has_offers={})",
            self.inner.instrument.symbol, self.inner.has_bids, self.inner.has_offers
        )
    }
}

/// A journaled `Md` update with the merged instrument state after applying it.
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, PartialEq, Eq)]
pub struct MarketDataEntry {
    inner: Box<CoreMarketDataEntry>,
}

#[pymethods]
impl MarketDataEntry {
    #[getter]
    fn sequence(&self) -> u64 {
        self.inner.sequence
    }

    #[getter]
    fn received_at(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        timestamp_to_py(py, self.inner.received_at)
    }

    #[getter]
    fn delta(&self) -> MarketDataDelta {
        MarketDataDelta {
            inner: self.inner.delta.clone(),
        }
    }

    #[getter]
    fn state(&self) -> ConflatedQuote {
        ConflatedQuote::from(self.inner.state.clone())
    }

    fn __repr__(&self) -> String {
        format!(
            "MarketDataEntry(sequence={}, symbol={:?})",
            self.inner.sequence, self.inner.delta.instrument.symbol
        )
    }
}

/// A journaled WebSocket session boundary (`"connected"` or `"disconnected"`).
#[pyclass(frozen, eq, module = "pyxoms")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SessionBoundary {
    inner: CoreSessionBoundary,
}

#[pymethods]
impl SessionBoundary {
    #[getter]
    const fn sequence(&self) -> u64 {
        self.inner.sequence
    }

    #[getter]
    fn at(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        timestamp_to_py(py, self.inner.at)
    }

    #[getter]
    const fn kind(&self) -> &'static str {
        match self.inner.kind {
            SessionBoundaryKind::Connected => "connected",
            SessionBoundaryKind::Disconnected => "disconnected",
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "SessionBoundary(sequence={}, kind={:?})",
            self.inner.sequence,
            self.kind()
        )
    }
}

/// Converts drained core journal entries into a Python `list[MarketDataEntry | SessionBoundary]`.
pub(crate) fn entries_to_py(py: Python<'_>, entries: Vec<CoreJournalEntry>) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for entry in entries {
        match entry {
            CoreJournalEntry::MarketData(inner) => list.append(MarketDataEntry { inner })?,
            CoreJournalEntry::SessionBoundary(inner) => list.append(SessionBoundary { inner })?,
        }
    }
    Ok(list.into_any().unbind())
}
