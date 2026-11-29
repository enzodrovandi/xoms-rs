//! ABI3-safe conversions between [`xoms_core`] domain types and Python stdlib objects.

use jiff::civil::Date;
use jiff::tz::Offset;
use jiff::Timestamp;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use rust_decimal::Decimal;

use xoms_core::caucion::CaucionCurrency;
use xoms_core::types::{InstrumentKind, ParsedSymbol, ProductId, Settlement};

use crate::errors::protocol_err;

struct DatetimeClasses {
    datetime_cls: Py<PyAny>,
    date_cls: Py<PyAny>,
    utc_tz: Py<PyAny>,
}

static DATETIME_CLASSES: PyOnceLock<DatetimeClasses> = PyOnceLock::new();

fn datetime_classes(py: Python<'_>) -> PyResult<&DatetimeClasses> {
    DATETIME_CLASSES.get_or_try_init(py, || {
        let dt_mod = PyModule::import(py, "datetime")?;
        let datetime_cls = dt_mod.getattr("datetime")?.unbind();
        let date_cls = dt_mod.getattr("date")?.unbind();
        let timezone_cls = dt_mod.getattr("timezone")?;
        let utc_tz = timezone_cls.getattr("utc")?.unbind();
        Ok(DatetimeClasses {
            datetime_cls,
            date_cls,
            utc_tz,
        })
    })
}

/// Converts a UTC [`Timestamp`] into a timezone-aware Python `datetime.datetime` (`UTC`)
/// using stdlib constructors safe under `abi3-py312`.
pub fn timestamp_to_py(py: Python<'_>, ts: Timestamp) -> PyResult<Py<PyAny>> {
    let classes = datetime_classes(py)?;
    let dt = Offset::UTC.to_datetime(ts);
    let micros = dt.subsec_nanosecond().rem_euclid(1_000_000_000) / 1_000;
    let obj = classes.datetime_cls.bind(py).call1((
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        micros,
        classes.utc_tz.bind(py),
    ))?;
    Ok(obj.unbind())
}

/// Converts a UTC [`Date`] into a Python `datetime.date` safe under `abi3-py312`.
pub fn date_to_py(py: Python<'_>, date: Date) -> PyResult<Py<PyAny>> {
    let classes = datetime_classes(py)?;
    let obj = classes
        .date_cls
        .bind(py)
        .call1((date.year(), date.month(), date.day()))?;
    Ok(obj.unbind())
}

/// Converts an optional [`Date`] into an optional Python `datetime.date`.
pub fn opt_date_to_py(py: Python<'_>, date: Option<Date>) -> PyResult<Option<Py<PyAny>>> {
    date.map(|d| date_to_py(py, d)).transpose()
}

/// Converts an exact [`Decimal`] into a Python `decimal.Decimal` (never `float`).
pub fn decimal_to_py(py: Python<'_>, value: Decimal) -> PyResult<Py<PyAny>> {
    Ok(value.into_pyobject(py)?.unbind())
}

/// Converts an optional [`Decimal`] into an optional Python `decimal.Decimal`.
pub fn opt_decimal_to_py(py: Python<'_>, value: Option<Decimal>) -> PyResult<Option<Py<PyAny>>> {
    value.map(|d| decimal_to_py(py, d)).transpose()
}

/// Parses `"PESOS"`/`"ARS"`, `"DOLAR"`/`"DOLARES"`/`"USD"`, or `"CABLE"` into [`CaucionCurrency`].
pub fn parse_caucion_currency(raw: &str) -> PyResult<CaucionCurrency> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("ARS") {
        return Ok(CaucionCurrency::Pesos);
    }
    if trimmed.eq_ignore_ascii_case("USD") {
        return Ok(CaucionCurrency::Dolar);
    }
    trimmed.parse::<CaucionCurrency>().map_err(protocol_err)
}

/// Parses `"CI"`, `"24hs"`, or `"48hs"` into [`Settlement`].
pub fn parse_settlement(raw: &str) -> PyResult<Settlement> {
    raw.parse::<Settlement>().map_err(protocol_err)
}

/// Parses raw symbol strings into wire [`ProductId`] values via [`ParsedSymbol::parse`].
pub fn parse_symbol_products(symbols: &[String]) -> PyResult<Vec<ProductId>> {
    let mut products = Vec::with_capacity(symbols.len());
    for sym in symbols {
        products.push(
            ParsedSymbol::parse(sym)
                .map_err(protocol_err)?
                .to_product_id(),
        );
    }
    Ok(products)
}

/// Returns the canonical lowercase string label for an [`InstrumentKind`].
#[must_use]
pub fn instrument_kind_label(kind: &InstrumentKind) -> &'static str {
    match kind {
        InstrumentKind::Byma { .. } => "byma",
        InstrumentKind::BymaOther { .. } => "byma_other",
        InstrumentKind::BymaCaucion(_) => "byma_caucion",
        InstrumentKind::Index => "index",
        InstrumentKind::Standard => "standard",
    }
}
