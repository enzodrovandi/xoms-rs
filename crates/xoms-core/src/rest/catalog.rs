//! Instrument catalog decoder and BYMA/ROFX query helpers.

use std::borrow::Cow;
use std::collections::BTreeMap;

use jiff::civil::Date;
use jiff::tz::Offset;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::caucion::{CaucionCurrency, CaucionCurve};
use crate::error::ProtocolError;
use crate::protocol::decimal::parse_optional_decimal_raw;
use crate::protocol::timestamp::{parse_epoch_i128, parse_timestamp_str};
use crate::types::{BymaSettlementQuotes, InstrumentKind, MarketId, ParsedSymbol};

/// Primary / xOMS REST path returning the full instrument catalog.
pub const INSTRUMENTS_ALL_PATH: &str = "/rest/instruments/all";

/// Primary / xOMS REST path returning detailed instrument metadata.
pub const INSTRUMENTS_DETAILS_PATH: &str = "/rest/instruments/details";

/// Normalized instrument entry decoded from `/rest/instruments/{all,details}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Instrument {
    /// Raw wire instrument symbol (e.g. `SYNFUT/MAR26` or `MERV - XMEV - SYNA - 24hs`).
    pub symbol: String,
    /// Market identifier (defaults to `"ROFX"` when omitted or blank).
    pub market_id: MarketId,
    /// Strict domain symbol classification when applicable (cauciones or non-standard rows remain `None`).
    pub parsed: Option<ParsedSymbol>,
    /// Market segment identifier (e.g. `DDF`, `DDA`, `DUAL`).
    pub segment: Option<String>,
    /// ISO 10962 CFI classification code, if provided.
    pub cfi_code: Option<String>,
    /// Settlement or trading currency code, if provided.
    pub currency: Option<String>,
    /// Instrument maturity date in UTC, if provided.
    pub maturity_date: Option<Date>,
    /// Minimum price increment (`minPriceIncrement`), decoded as exact [`Decimal`].
    pub min_price_increment: Option<Decimal>,
    /// Tick size (`tickSize`), decoded as exact [`Decimal`].
    pub tick_size: Option<Decimal>,
    /// Minimum trade volume (`minTradeVol`), decoded as exact [`Decimal`].
    pub min_trade_vol: Option<Decimal>,
    /// Maximum trade volume (`maxTradeVol`), decoded as exact [`Decimal`].
    pub max_trade_vol: Option<Decimal>,
    /// Contract multiplier (`contractMultiplier`), decoded as exact [`Decimal`].
    pub contract_multiplier: Option<Decimal>,
    /// Round lot size (`roundLot`), decoded as exact [`Decimal`].
    pub round_lot: Option<Decimal>,
    /// Optional human-readable security description.
    pub security_description: Option<String>,
}

/// Deduplicated, indexed instrument catalog preserving separate BYMA settlements.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InstrumentCatalog {
    instruments: Vec<Instrument>,
    by_symbol: BTreeMap<String, usize>,
    skipped_count: usize,
}

impl InstrumentCatalog {
    /// Builds an [`InstrumentCatalog`] from a vector of [`Instrument`] records.
    ///
    /// Duplicate symbols keep the first slot position while updating metadata with the latest entry.
    #[must_use]
    pub fn from_instruments(instruments: Vec<Instrument>) -> Self {
        let mut deduped = Vec::with_capacity(instruments.len());
        let mut by_symbol = BTreeMap::new();
        for inst in instruments {
            if let Some(&idx) = by_symbol.get(&inst.symbol) {
                deduped[idx] = inst;
            } else {
                let idx = deduped.len();
                by_symbol.insert(inst.symbol.clone(), idx);
                deduped.push(inst);
            }
        }
        Self {
            instruments: deduped,
            by_symbol,
            skipped_count: 0,
        }
    }

    fn with_skipped_count(mut self, skipped_count: usize) -> Self {
        self.skipped_count = skipped_count;
        self
    }

    /// Returns the number of malformed instrument rows skipped while decoding this catalog.
    #[must_use]
    pub const fn skipped_count(&self) -> usize {
        self.skipped_count
    }

    /// Parses an [`InstrumentCatalog`] from UTF-8 JSON bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidJson`] for invalid UTF-8 or malformed JSON, or
    /// [`ProtocolError::InvalidField`] / [`ProtocolError::InvalidDecimal`] on invalid payloads.
    pub fn parse_json_bytes(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let text = std::str::from_utf8(bytes)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        Self::parse_json_str(text)
    }

    /// Parses an [`InstrumentCatalog`] from a JSON string.
    ///
    /// Supports top-level arrays `[...]` and enveloped objects containing `instruments`,
    /// `data`, or `securities`. Rejects `status: "ERROR"` envelopes, and skips individual
    /// malformed rows (recording them in [`Self::skipped_count`]) so one bad instrument
    /// record does not poison the entire catalog.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] when top-level JSON syntax is invalid or the envelope reports `ERROR`.
    pub fn parse_json_str(input: &str) -> Result<Self, ProtocolError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(ProtocolError::InvalidJson(
                "empty catalog payload".to_owned(),
            ));
        }

        let raw_items: Vec<Option<&RawValue>> = if trimmed.starts_with('[') {
            serde_json::from_str(trimmed)
                .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?
        } else {
            let envelope: RawCatalogEnvelope<'_> = serde_json::from_str(trimmed)
                .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
            if envelope
                .status
                .as_deref()
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("ERROR"))
            {
                let reason = envelope.message.or(envelope.description).map_or_else(
                    || "catalog endpoint returned ERROR status".to_owned(),
                    Cow::into_owned,
                );
                return Err(ProtocolError::InvalidField {
                    field: "status",
                    reason,
                });
            }
            envelope
                .instruments
                .or(envelope.data)
                .or(envelope.securities)
                .unwrap_or_default()
        };

        let mut instruments = Vec::with_capacity(raw_items.len());
        let mut skipped_count = 0usize;
        for raw_opt in raw_items {
            let Some(raw) = raw_opt else {
                continue;
            };
            if raw.get().trim() == "null" {
                continue;
            }
            let Ok(item) = serde_json::from_str::<RawCatalogItem<'_>>(raw.get()) else {
                skipped_count = skipped_count.saturating_add(1);
                continue;
            };
            match parse_catalog_item(item) {
                Ok(Some(inst)) => instruments.push(inst),
                Ok(None) => {}
                Err(_) => {
                    skipped_count = skipped_count.saturating_add(1);
                }
            }
        }

        Ok(Self::from_instruments(instruments).with_skipped_count(skipped_count))
    }

    /// Returns the number of unique instruments in the catalog.
    #[must_use]
    pub fn len(&self) -> usize {
        self.instruments.len()
    }

    /// Returns `true` when the catalog contains zero instruments.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.instruments.is_empty()
    }

    /// Returns all unique instruments in insertion order.
    #[must_use]
    pub fn instruments(&self) -> &[Instrument] {
        &self.instruments
    }

    /// Looks up an instrument by exact wire symbol.
    #[must_use]
    pub fn get(&self, symbol: &str) -> Option<&Instrument> {
        self.by_symbol
            .get(symbol)
            .and_then(|&idx| self.instruments.get(idx))
    }

    /// Returns `true` if `symbol` is present in the catalog.
    #[must_use]
    pub fn contains(&self, symbol: &str) -> bool {
        self.by_symbol.contains_key(symbol)
    }

    /// Iterates over all symbol strings in the catalog.
    pub fn symbols(&self) -> impl Iterator<Item = &str> {
        self.instruments.iter().map(|inst| inst.symbol.as_str())
    }

    /// Serializes this catalog into a Primary-compatible JSON envelope (`status: "OK"`).
    ///
    /// Preserves instrument insertion order, exact `Decimal` fields, and ISO `YYYY-MM-DD`
    /// maturity dates so callers can persist catalogs and reload them losslessly via
    /// [`Self::parse_json_str`].
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidJson`] if JSON serialization fails.
    pub fn to_json(&self) -> Result<String, ProtocolError> {
        let instruments: Vec<SerializableCatalogItem<'_>> = self
            .instruments
            .iter()
            .map(SerializableCatalogItem::from_instrument)
            .collect();
        let envelope = SerializableCatalogEnvelope {
            status: "OK",
            instruments,
        };
        serde_json::to_string(&envelope).map_err(|err| ProtocolError::InvalidJson(err.to_string()))
    }

    /// Collects all listed BYMA settlements (`CI`, `24hs`, `48hs`) for `ticker` without collapsing them.
    #[must_use]
    pub fn byma_settlements(&self, ticker: &str) -> BymaSettlementQuotes<&Instrument> {
        let mut quotes = BymaSettlementQuotes::new();
        let target = ticker.trim();
        if target.is_empty() {
            return quotes;
        }
        for inst in &self.instruments {
            if let Some(parsed) = &inst.parsed {
                if let InstrumentKind::Byma {
                    ticker: inst_ticker,
                    settlement,
                } = parsed.kind()
                {
                    if inst_ticker.eq_ignore_ascii_case(target) {
                        quotes.insert(*settlement, inst);
                    }
                }
            }
        }
        quotes
    }

    /// Collects all listed BYMA caucion tenors for `currency` ordered from shortest to longest.
    #[must_use]
    pub fn caucion_curve(&self, currency: CaucionCurrency) -> CaucionCurve<&Instrument> {
        let mut curve = CaucionCurve::new(currency);
        for inst in &self.instruments {
            if let Some(caucion) = inst.parsed.as_ref().and_then(ParsedSymbol::caucion) {
                if caucion.currency == currency {
                    curve.insert(caucion.term, inst);
                }
            }
        }
        curve
    }

    /// Returns instruments matching `segment` case-insensitively.
    #[must_use]
    pub fn filter_by_segment(&self, segment: &str) -> Vec<&Instrument> {
        let target = segment.trim();
        if target.is_empty() {
            return Vec::new();
        }
        self.instruments
            .iter()
            .filter(|inst| {
                inst.segment
                    .as_deref()
                    .is_some_and(|seg| seg.eq_ignore_ascii_case(target))
            })
            .collect()
    }

    /// Returns instruments whose `cfi_code` starts with `prefix` (case-insensitive).
    #[must_use]
    pub fn filter_by_cfi_prefix(&self, prefix: &str) -> Vec<&Instrument> {
        let target = prefix.trim().to_ascii_uppercase();
        if target.is_empty() {
            return Vec::new();
        }
        self.instruments
            .iter()
            .filter(|inst| {
                inst.cfi_code
                    .as_deref()
                    .is_some_and(|cfi| cfi.trim().to_ascii_uppercase().starts_with(&target))
            })
            .collect()
    }
}

#[derive(Serialize)]
struct SerializableCatalogEnvelope<'a> {
    status: &'static str,
    instruments: Vec<SerializableCatalogItem<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SerializableInstrumentId<'a> {
    symbol: &'a str,
    market_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SerializableCatalogItem<'a> {
    instrument_id: SerializableInstrumentId<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    segment: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cfi_code: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    currency: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    maturity_date: Option<Date>,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_price_increment: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tick_size: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_trade_vol: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_trade_vol: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contract_multiplier: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    round_lot: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    security_description: Option<&'a str>,
}

impl<'a> SerializableCatalogItem<'a> {
    fn from_instrument(inst: &'a Instrument) -> Self {
        Self {
            instrument_id: SerializableInstrumentId {
                symbol: &inst.symbol,
                market_id: inst.market_id.as_str(),
            },
            segment: inst.segment.as_deref(),
            cfi_code: inst.cfi_code.as_deref(),
            currency: inst.currency.as_deref(),
            maturity_date: inst.maturity_date,
            min_price_increment: inst.min_price_increment,
            tick_size: inst.tick_size,
            min_trade_vol: inst.min_trade_vol,
            max_trade_vol: inst.max_trade_vol,
            contract_multiplier: inst.contract_multiplier,
            round_lot: inst.round_lot,
            security_description: inst.security_description.as_deref(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCatalogEnvelope<'a> {
    #[serde(borrow)]
    status: Option<Cow<'a, str>>,
    #[serde(borrow)]
    message: Option<Cow<'a, str>>,
    #[serde(borrow)]
    description: Option<Cow<'a, str>>,
    #[serde(borrow)]
    instruments: Option<Vec<Option<&'a RawValue>>>,
    #[serde(borrow)]
    data: Option<Vec<Option<&'a RawValue>>>,
    #[serde(borrow)]
    securities: Option<Vec<Option<&'a RawValue>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawInstrumentId<'a> {
    #[serde(borrow)]
    symbol: Option<Cow<'a, str>>,
    #[serde(borrow)]
    market_id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSegmentObj<'a> {
    #[serde(borrow)]
    market_segment_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCatalogItem<'a> {
    #[serde(borrow)]
    instrument_id: Option<RawInstrumentId<'a>>,
    #[serde(borrow)]
    symbol: Option<Cow<'a, str>>,
    #[serde(borrow)]
    market_id: Option<Cow<'a, str>>,
    #[serde(borrow)]
    segment: Option<&'a RawValue>,
    #[serde(borrow)]
    cfi_code: Option<Cow<'a, str>>,
    #[serde(borrow)]
    cficode: Option<Cow<'a, str>>,
    #[serde(borrow)]
    currency: Option<Cow<'a, str>>,
    #[serde(borrow)]
    maturity_date: Option<&'a RawValue>,
    #[serde(borrow)]
    min_price_increment: Option<&'a RawValue>,
    #[serde(borrow)]
    tick_size: Option<&'a RawValue>,
    #[serde(borrow)]
    min_trade_vol: Option<&'a RawValue>,
    #[serde(borrow)]
    max_trade_vol: Option<&'a RawValue>,
    #[serde(borrow)]
    contract_multiplier: Option<&'a RawValue>,
    #[serde(borrow)]
    round_lot: Option<&'a RawValue>,
    #[serde(borrow)]
    security_description: Option<Cow<'a, str>>,
}

fn parse_catalog_item(item: RawCatalogItem<'_>) -> Result<Option<Instrument>, ProtocolError> {
    let (raw_symbol, raw_market_id) = match item.instrument_id {
        Some(id) => (id.symbol.or(item.symbol), id.market_id.or(item.market_id)),
        None => (item.symbol, item.market_id),
    };

    let Some(symbol) = raw_symbol.and_then(|s| non_empty_trimmed(&s)) else {
        return Ok(None);
    };

    let market_id = match raw_market_id.and_then(|m| non_empty_trimmed(&m)) {
        Some(mkt) => MarketId::new(mkt)?,
        None => MarketId::rofx(),
    };

    let parsed = ParsedSymbol::parse(&symbol).ok();
    let segment = parse_segment(item.segment)?;
    let cfi_code = item
        .cfi_code
        .or(item.cficode)
        .and_then(|s| non_empty_trimmed(&s));
    let currency = item.currency.and_then(|s| non_empty_trimmed(&s));
    let maturity_date = parse_maturity_date(item.maturity_date)?;
    let min_price_increment =
        parse_catalog_optional_decimal("minPriceIncrement", item.min_price_increment)?;
    let tick_size = parse_catalog_optional_decimal("tickSize", item.tick_size)?;
    let min_trade_vol = parse_catalog_optional_decimal("minTradeVol", item.min_trade_vol)?;
    let max_trade_vol = parse_catalog_optional_decimal("maxTradeVol", item.max_trade_vol)?;
    let contract_multiplier =
        parse_catalog_optional_decimal("contractMultiplier", item.contract_multiplier)?;
    let round_lot = parse_catalog_optional_decimal("roundLot", item.round_lot)?;
    let security_description = item
        .security_description
        .and_then(|s| non_empty_trimmed(&s));

    Ok(Some(Instrument {
        symbol,
        market_id,
        parsed,
        segment,
        cfi_code,
        currency,
        maturity_date,
        min_price_increment,
        tick_size,
        min_trade_vol,
        max_trade_vol,
        contract_multiplier,
        round_lot,
        security_description,
    }))
}

fn non_empty_trimmed(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn parse_catalog_optional_decimal(
    field: &'static str,
    raw: Option<&RawValue>,
) -> Result<Option<Decimal>, ProtocolError> {
    let Some(rv) = raw else {
        return Ok(None);
    };
    let trimmed = rv.get().trim();
    if trimmed == "null" {
        return Ok(None);
    }
    if trimmed.starts_with('"') {
        let text: String =
            serde_json::from_str(trimmed).map_err(|err| ProtocolError::InvalidDecimal {
                field,
                reason: err.to_string(),
            })?;
        if text.trim().is_empty() {
            return Ok(None);
        }
    }
    parse_optional_decimal_raw(field, Some(rv))
}

fn parse_segment(raw: Option<&RawValue>) -> Result<Option<String>, ProtocolError> {
    let Some(rv) = raw else {
        return Ok(None);
    };
    let trimmed = rv.get().trim();
    if trimmed == "null" {
        return Ok(None);
    }
    if trimmed.starts_with('"') {
        let text: String = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        return Ok(non_empty_trimmed(&text));
    }
    if trimmed.starts_with('{') {
        let obj: RawSegmentObj<'_> = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        return Ok(obj
            .market_segment_id
            .or(obj.id)
            .and_then(|s| non_empty_trimmed(&s)));
    }
    Ok(None)
}

fn parse_maturity_date(raw: Option<&RawValue>) -> Result<Option<Date>, ProtocolError> {
    let Some(rv) = raw else {
        return Ok(None);
    };
    let trimmed = rv.get().trim();
    if trimmed == "null" {
        return Ok(None);
    }
    if trimmed.starts_with('"') {
        let text: String = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        return Ok(parse_maturity_str(&text));
    }
    if let Ok(epoch) = trimmed.parse::<i128>() {
        return Ok(parse_epoch_i128(epoch)
            .ok()
            .map(|ts| Offset::UTC.to_datetime(ts).date()));
    }
    Ok(None)
}

fn parse_maturity_str(raw: &str) -> Option<Date> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.len() == 8 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let year: i16 = trimmed[0..4].parse().ok()?;
        let month: i8 = trimmed[4..6].parse().ok()?;
        let day: i8 = trimmed[6..8].parse().ok()?;
        return Date::new(year, month, day).ok();
    }
    if let Ok(date) = trimmed.parse::<Date>() {
        return Some(date);
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(epoch) = trimmed.parse::<i128>() {
            return parse_epoch_i128(epoch)
                .ok()
                .map(|ts| Offset::UTC.to_datetime(ts).date());
        }
    }
    parse_timestamp_str(trimmed)
        .ok()
        .map(|ts| Offset::UTC.to_datetime(ts).date())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_instruments_envelope_with_exact_decimals_and_byma_separation() {
        let payload = r#"{
            "status": "OK",
            "instruments": [
                {
                    "instrumentId": {"symbol": "SYNFUT/MAR26", "marketId": "ROFX"},
                    "segment": {"marketSegmentId": "DDF"},
                    "cfiCode": "FXXXSX",
                    "currency": "ARS",
                    "maturityDate": "20260331",
                    "minPriceIncrement": 0.50,
                    "tickSize": "0.50",
                    "minTradeVol": 1,
                    "maxTradeVol": 10000,
                    "contractMultiplier": 1000.0,
                    "roundLot": 1,
                    "securityDescription": "Synthetic USD Future"
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX"},
                    "segment": "DDA",
                    "cfiCode": "ESVUFR",
                    "maturityDate": null,
                    "minPriceIncrement": "",
                    "tickSize": 0.05
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX"},
                    "segment": {"id": "DDA"},
                    "cfiCode": "ESVUFR",
                    "maturityDate": 1774915200000
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNPESOS - 1D", "marketId": "ROFX"},
                    "segment": "DDA"
                },
                null,
                {"instrumentId": {"symbol": "   "}}
            ]
        }"#;

        let catalog = InstrumentCatalog::parse_json_str(payload).unwrap();
        assert_eq!(catalog.len(), 4);

        let fut = catalog.get("SYNFUT/MAR26").unwrap();
        assert_eq!(fut.market_id.as_str(), "ROFX");
        assert_eq!(fut.segment.as_deref(), Some("DDF"));
        assert_eq!(fut.cfi_code.as_deref(), Some("FXXXSX"));
        assert_eq!(fut.currency.as_deref(), Some("ARS"));
        assert_eq!(fut.maturity_date, Some(Date::constant(2026, 3, 31)));
        assert_eq!(fut.min_price_increment, Some(Decimal::new(50, 2)));
        assert_eq!(fut.tick_size, Some(Decimal::new(50, 2)));
        assert_eq!(fut.min_trade_vol, Some(Decimal::new(1, 0)));
        assert_eq!(fut.max_trade_vol, Some(Decimal::new(10000, 0)));
        assert_eq!(fut.contract_multiplier, Some(Decimal::new(10000, 1)));
        assert_eq!(fut.round_lot, Some(Decimal::new(1, 0)));

        let byma = catalog.byma_settlements("syna");
        assert_eq!(
            byma.ci().map(|i| i.symbol.as_str()),
            Some("MERV - XMEV - SYNA - CI")
        );
        assert_eq!(
            byma.t24h().map(|i| i.symbol.as_str()),
            Some("MERV - XMEV - SYNA - 24hs")
        );
        assert_eq!(byma.t48h(), None);
        assert_eq!(
            byma.t24h().unwrap().maturity_date,
            Some(Date::constant(2026, 3, 31))
        );

        let caucion = catalog.get("MERV - XMEV - SYNPESOS - 1D").unwrap();
        assert!(caucion.parsed.is_none());
        assert_eq!(catalog.filter_by_segment("DDA").len(), 3);
        assert_eq!(catalog.filter_by_cfi_prefix("ESV").len(), 2);
    }

    #[test]
    fn supports_top_level_array_data_securities_and_iso_maturity_formats() {
        let array_payload = r#"[
            {"symbol": "DLR/SPOT", "maturityDate": "2026-04-30"},
            {"symbol": "SYNFUT/JUN26", "maturityDate": "2026-06-30T00:00:00Z"},
            {"symbol": "SYNFUT/JUN26", "segment": "DDF", "maturityDate": 1782777600}
        ]"#;
        let catalog = InstrumentCatalog::parse_json_str(array_payload).unwrap();
        assert_eq!(catalog.len(), 2);
        assert!(catalog
            .get("DLR/SPOT")
            .unwrap()
            .parsed
            .as_ref()
            .unwrap()
            .is_index());
        let jun = catalog.get("SYNFUT/JUN26").unwrap();
        assert_eq!(jun.segment.as_deref(), Some("DDF"));
        assert_eq!(jun.maturity_date, Some(Date::constant(2026, 6, 30)));

        let data_payload = r#"{"data":[{"symbol":"SYNA"}]}"#;
        assert!(InstrumentCatalog::parse_json_str(data_payload)
            .unwrap()
            .contains("SYNA"));

        let sec_payload = r#"{"securities":[{"symbol":"SYNB"}]}"#;
        assert!(InstrumentCatalog::parse_json_str(sec_payload)
            .unwrap()
            .contains("SYNB"));
    }

    #[test]
    fn rejects_error_status_and_skips_invalid_rows_resiliently() {
        let err_env = r#"{"status":"ERROR","message":"upstream unavailable"}"#;
        assert!(matches!(
            InstrumentCatalog::parse_json_str(err_env),
            Err(ProtocolError::InvalidField {
                field: "status",
                ..
            })
        ));

        let mixed = r#"[
            {"symbol":"SYNA","minPriceIncrement":"not-a-decimal"},
            {"symbol":"SYNB","minPriceIncrement":"0.50"}
        ]"#;
        let catalog = InstrumentCatalog::parse_json_str(mixed).unwrap();
        assert_eq!(catalog.len(), 1);
        assert_eq!(catalog.skipped_count(), 1);
        assert!(catalog.contains("SYNB"));
        assert!(!catalog.contains("SYNA"));
    }

    #[test]
    fn parses_byma_caucion_curve_and_keeps_exotic_merv_unparsed() {
        let payload = r#"[
            {"instrumentId": {"symbol": "MERV - XMEV - PESOS - 7D", "marketId": "ROFX"}},
            {"instrumentId": {"symbol": "MERV - XMEV - PESOS - 1D", "marketId": "ROFX"}},
            {"instrumentId": {"symbol": "MERV - XMEV - DOLAR - 14D", "marketId": "ROFX"}},
            {"instrumentId": {"symbol": "MERV - XMEV - SYNPESOS - 1D", "marketId": "ROFX"}}
        ]"#;
        let catalog = InstrumentCatalog::parse_json_str(payload).unwrap();

        let ars_curve = catalog.caucion_curve(CaucionCurrency::Pesos);
        assert_eq!(ars_curve.len(), 2);
        assert_eq!(
            ars_curve.iter().map(|(t, _)| t.days()).collect::<Vec<_>>(),
            vec![1, 7]
        );

        let usd_curve = catalog.caucion_curve(CaucionCurrency::Dolar);
        assert_eq!(usd_curve.len(), 1);
        assert_eq!(usd_curve.shortest().unwrap().0.days(), 14);

        assert!(catalog
            .get("MERV - XMEV - SYNPESOS - 1D")
            .unwrap()
            .parsed
            .is_none());
    }

    #[test]
    fn to_json_roundtrips_catalog_losslessly_including_cable_and_byma_other() {
        let payload = r#"{
            "status": "OK",
            "instruments": [
                {
                    "instrumentId": {"symbol": "SYNFUT/MAR26", "marketId": "ROFX"},
                    "segment": {"marketSegmentId": "DDF"},
                    "cfiCode": "FXXXSX",
                    "currency": "ARS",
                    "maturityDate": "20260331",
                    "minPriceIncrement": "0.50",
                    "tickSize": "0.25",
                    "minTradeVol": 1,
                    "maxTradeVol": 10000,
                    "contractMultiplier": "1000.0",
                    "roundLot": 1,
                    "securityDescription": "Synthetic USD Future"
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - SYNB30 - 72hs", "marketId": "ROFX"},
                    "segment": "DDA",
                    "currency": "USD"
                },
                {
                    "instrumentId": {"symbol": "MERV - XMEV - CABLE - 1D", "marketId": "ROFX"},
                    "segment": "DDA"
                }
            ]
        }"#;
        let catalog = InstrumentCatalog::parse_json_str(payload).unwrap();
        let exported = catalog.to_json().unwrap();
        let reloaded = InstrumentCatalog::parse_json_str(&exported).unwrap();

        assert_eq!(reloaded, catalog);
        assert_eq!(reloaded.caucion_curve(CaucionCurrency::Cable).len(), 1);
        assert_eq!(
            reloaded
                .get("MERV - XMEV - SYNB30 - 72hs")
                .unwrap()
                .parsed
                .as_ref()
                .unwrap()
                .byma_ticker(),
            Some("SYNB30")
        );
    }
}
