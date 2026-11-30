//! Python ABI3 extension module exposing [`xoms_core`] primitives, async REST client,
//! and the conflated or journal WebSocket stream to Python.

mod client;
mod convert;
mod errors;
mod journal;
mod runtime;
mod stream;
#[cfg(feature = "testing")]
mod testing;
mod types;

use pyo3::prelude::*;

use client::MarketDataClient;
use journal::{DeliveryMode, MarketDataDelta, MarketDataEntry, SessionBoundary};
use stream::{JournalIterator, MarketDataStream};
use types::{
    BymaSettlementQuotes, CaucionCurve, CaucionSymbol, ConflatedQuote, Conflator, Credentials,
    Instrument, InstrumentCatalog, ParsedSymbol, ProductId, QuoteLevel, RetryPolicy, StreamEvent,
    TradePrint, WsConfig, WsStats, XomsConfig,
};

/// Returns the semantic version of the underlying `xoms-core` Rust crate.
#[pyfunction]
fn core_version() -> &'static str {
    xoms_core::core_version()
}

/// Returns `false` because order routing is intentionally omitted until an explicit ADR.
#[pyfunction]
fn order_routing_enabled() -> bool {
    xoms_core::ORDER_ROUTING_ENABLED
}

/// Native extension module for `pyxoms`.
#[pymodule]
fn _pyxoms(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    errors::register(py, m)?;

    m.add_function(wrap_pyfunction!(core_version, m)?)?;
    m.add_function(wrap_pyfunction!(order_routing_enabled, m)?)?;

    m.add_class::<Credentials>()?;
    m.add_class::<XomsConfig>()?;
    m.add_class::<RetryPolicy>()?;
    m.add_class::<WsConfig>()?;
    m.add_class::<ProductId>()?;
    m.add_class::<QuoteLevel>()?;
    m.add_class::<TradePrint>()?;
    m.add_class::<CaucionSymbol>()?;
    m.add_class::<ParsedSymbol>()?;
    m.add_class::<BymaSettlementQuotes>()?;
    m.add_class::<CaucionCurve>()?;
    m.add_class::<Instrument>()?;
    m.add_class::<InstrumentCatalog>()?;
    m.add_class::<ConflatedQuote>()?;
    m.add_class::<WsStats>()?;
    m.add_class::<StreamEvent>()?;
    m.add_class::<Conflator>()?;
    m.add_class::<MarketDataClient>()?;
    m.add_class::<MarketDataStream>()?;
    m.add_class::<JournalIterator>()?;
    m.add_class::<DeliveryMode>()?;
    m.add_class::<MarketDataDelta>()?;
    m.add_class::<MarketDataEntry>()?;
    m.add_class::<SessionBoundary>()?;

    #[cfg(feature = "testing")]
    testing::register(py, m)?;
    Ok(())
}
