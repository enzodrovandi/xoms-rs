//! Dual-format `Md` (Market Data) inbound message parser using exact `Decimal` precision.

use std::borrow::Cow;
use std::str::FromStr;

use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::caucion::CaucionSymbol;
use crate::error::ProtocolError;
use crate::protocol::decimal::{is_raw_null, parse_decimal_raw, parse_optional_decimal_raw};
use crate::protocol::timestamp::parse_timestamp_raw;
use crate::types::{
    MdEntry, ParsedSymbol, ProductId, QuoteLevel, Settlement, TradePrint, DEFAULT_MARKET_ID,
};

/// Normalized inbound Primary API / xOMS `Md` snapshot or delta update.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MarketDataMessage {
    /// Wire instrument identifier.
    pub instrument: ProductId,
    /// Optional parsed symbol classification (non-standard wire symbols remain `None`).
    pub parsed_symbol: Option<ParsedSymbol>,
    /// UTC timestamp decoded from the frame.
    pub timestamp: Timestamp,
    /// Whether `BI` was explicitly present and non-null in this frame (distinguishes omitted from `[]`).
    pub has_bids: bool,
    /// Bid book levels (`BI`).
    pub bids: Vec<QuoteLevel>,
    /// Whether `OF` was explicitly present and non-null in this frame (distinguishes omitted from `[]`).
    pub has_offers: bool,
    /// Offer book levels (`OF`).
    pub offers: Vec<QuoteLevel>,
    /// Last trade (`LA`), falling back to `IV` when `LA` is absent.
    pub last: Option<TradePrint>,
    /// Explicit index value (`IV`), preserved alongside `last`.
    pub index_value: Option<Decimal>,
    /// Session opening price (`OP`).
    pub open: Option<Decimal>,
    /// Closing price (`CL`).
    pub close: Option<Decimal>,
    /// Settlement price (`SE`).
    pub settlement_price: Option<Decimal>,
    /// Open interest (`OI`).
    pub open_interest: Option<Decimal>,
    /// Effective volume (`EV`).
    pub effective_volume: Option<Decimal>,
    /// Nominal volume (`NV`).
    pub nominal_volume: Option<Decimal>,
    /// Trade volume (`TV`).
    pub trade_volume: Option<Decimal>,
    /// Session high (`HI`).
    pub high: Option<Decimal>,
    /// Session low (`LO`).
    pub low: Option<Decimal>,
}

impl MarketDataMessage {
    /// Decodes a JSON `Md` message in either current object format or legacy `entries[]` format.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] if JSON is malformed, required fields are missing,
    /// decimals or timestamps are invalid, or the symbol is malformed.
    pub fn from_json(payload: &str) -> Result<Self, ProtocolError> {
        let frame: RawMdFrame<'_> = serde_json::from_str(payload)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        Self::from_raw_frame(frame)
    }

    pub(crate) fn from_raw_frame<'a>(frame: RawMdFrame<'a>) -> Result<Self, ProtocolError> {
        let msg_type = frame.msg_type.ok_or(ProtocolError::MissingField("type"))?;
        if !msg_type.eq_ignore_ascii_case("Md") {
            return Err(ProtocolError::InvalidField {
                field: "type",
                reason: format!("expected 'Md', got '{msg_type}'"),
            });
        }

        let ts_raw = frame
            .timestamp
            .ok_or(ProtocolError::MissingField("timestamp"))?;
        let timestamp = parse_timestamp_raw(ts_raw)?;

        let inst_raw = frame
            .instrument_id
            .filter(|r| !is_raw_null(r))
            .ok_or(ProtocolError::MissingField("instrumentId"))?;
        let raw_inst: RawInstrumentId<'_> = serde_json::from_str(inst_raw.get())
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        let raw_symbol = raw_inst
            .symbol
            .ok_or(ProtocolError::MissingField("instrumentId.symbol"))?;
        let market_id = raw_inst
            .market_id
            .filter(|m| !m.trim().is_empty())
            .map_or_else(|| DEFAULT_MARKET_ID.to_owned(), Cow::into_owned);
        let instrument = ProductId::new(raw_symbol.into_owned(), market_id)?;
        let parsed_symbol = ParsedSymbol::parse(&instrument.symbol).ok();

        let mut msg = Self {
            instrument,
            parsed_symbol,
            timestamp,
            has_bids: false,
            bids: Vec::new(),
            has_offers: false,
            offers: Vec::new(),
            last: None,
            index_value: None,
            open: None,
            close: None,
            settlement_price: None,
            open_interest: None,
            effective_volume: None,
            nominal_volume: None,
            trade_volume: None,
            high: None,
            low: None,
        };

        let Some(md_raw) = frame.market_data.filter(|raw| !is_raw_null(raw)) else {
            return Ok(msg);
        };

        let md_obj: RawMarketDataObject<'_> = serde_json::from_str(md_raw.get())
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;

        if let Some(entries) = md_obj.entries {
            apply_legacy_entries(&mut msg, entries)?;
            return Ok(msg);
        }

        apply_object_fields(&mut msg, md_obj)?;
        Ok(msg)
    }

    /// Returns the top bid level, if any.
    #[must_use]
    pub fn best_bid(&self) -> Option<&QuoteLevel> {
        self.bids.first()
    }

    /// Returns the top offer level, if any.
    #[must_use]
    pub fn best_offer(&self) -> Option<&QuoteLevel> {
        self.offers.first()
    }

    /// Returns the BYMA settlement horizon if this message belongs to a BYMA equity/bond instrument.
    #[must_use]
    pub fn settlement(&self) -> Option<Settlement> {
        self.parsed_symbol
            .as_ref()
            .and_then(ParsedSymbol::settlement)
    }

    /// Returns the parsed [`CaucionSymbol`] if this message belongs to a BYMA caucion contract.
    #[must_use]
    pub fn caucion(&self) -> Option<CaucionSymbol> {
        self.parsed_symbol.as_ref().and_then(ParsedSymbol::caucion)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMdFrame<'a> {
    #[serde(rename = "type", borrow)]
    pub(crate) msg_type: Option<Cow<'a, str>>,
    #[serde(borrow)]
    pub(crate) timestamp: Option<&'a RawValue>,
    #[serde(borrow)]
    pub(crate) instrument_id: Option<&'a RawValue>,
    #[serde(borrow)]
    pub(crate) market_data: Option<&'a RawValue>,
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
struct RawMarketDataObject<'a> {
    #[serde(borrow)]
    entries: Option<Vec<RawLegacyEntry<'a>>>,
    #[serde(rename = "BI", borrow)]
    bi: Option<&'a RawValue>,
    #[serde(rename = "OF", borrow)]
    of: Option<&'a RawValue>,
    #[serde(rename = "LA", borrow)]
    la: Option<&'a RawValue>,
    #[serde(rename = "IV", borrow)]
    iv: Option<&'a RawValue>,
    #[serde(rename = "OP", borrow)]
    op: Option<&'a RawValue>,
    #[serde(rename = "CL", borrow)]
    cl: Option<&'a RawValue>,
    #[serde(rename = "SE", borrow)]
    se: Option<&'a RawValue>,
    #[serde(rename = "OI", borrow)]
    oi: Option<&'a RawValue>,
    #[serde(rename = "EV", borrow)]
    ev: Option<&'a RawValue>,
    #[serde(rename = "NV", borrow)]
    nv: Option<&'a RawValue>,
    #[serde(rename = "TV", borrow)]
    tv: Option<&'a RawValue>,
    #[serde(rename = "HI", borrow)]
    hi: Option<&'a RawValue>,
    #[serde(rename = "LO", borrow)]
    lo: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawLevel<'a> {
    #[serde(borrow)]
    price: Option<&'a RawValue>,
    #[serde(borrow)]
    size: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawTrade<'a> {
    #[serde(borrow)]
    price: Option<&'a RawValue>,
    #[serde(borrow)]
    size: Option<&'a RawValue>,
    #[serde(borrow)]
    date: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawMetric<'a> {
    #[serde(borrow)]
    price: Option<&'a RawValue>,
    #[serde(borrow)]
    size: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawLegacyEntry<'a> {
    #[serde(rename = "type", alias = "mdEntryType", borrow)]
    entry_type: Option<Cow<'a, str>>,
    #[serde(alias = "px", borrow)]
    price: Option<&'a RawValue>,
    #[serde(alias = "sz", borrow)]
    size: Option<&'a RawValue>,
    #[serde(borrow)]
    date: Option<&'a RawValue>,
}

fn apply_object_fields<'a>(
    msg: &mut MarketDataMessage,
    obj: RawMarketDataObject<'a>,
) -> Result<(), ProtocolError> {
    msg.has_bids = obj.bi.is_some_and(|rv| !is_raw_null(rv));
    msg.has_offers = obj.of.is_some_and(|rv| !is_raw_null(rv));
    msg.bids = parse_book_levels("BI", obj.bi)?;
    msg.offers = parse_book_levels("OF", obj.of)?;

    let la_trade = parse_trade_print("LA", obj.la)?;
    let iv_trade = parse_trade_print("IV", obj.iv)?;
    msg.index_value = iv_trade.as_ref().map(|t| t.price);
    msg.last = la_trade.or(iv_trade);

    msg.open = parse_scalar_metric("OP", false, obj.op)?;
    msg.close = parse_scalar_metric("CL", false, obj.cl)?;
    msg.settlement_price = parse_scalar_metric("SE", false, obj.se)?;
    msg.open_interest = parse_scalar_metric("OI", true, obj.oi)?;
    msg.effective_volume = parse_scalar_metric("EV", true, obj.ev)?;
    msg.nominal_volume = parse_scalar_metric("NV", true, obj.nv)?;
    msg.trade_volume = parse_scalar_metric("TV", true, obj.tv)?;
    msg.high = parse_scalar_metric("HI", false, obj.hi)?;
    msg.low = parse_scalar_metric("LO", false, obj.lo)?;
    Ok(())
}

fn apply_legacy_entries<'a>(
    msg: &mut MarketDataMessage,
    entries: Vec<RawLegacyEntry<'a>>,
) -> Result<(), ProtocolError> {
    let mut la_trade: Option<TradePrint> = None;
    let mut iv_trade: Option<TradePrint> = None;

    for entry in entries {
        let code_str = entry
            .entry_type
            .ok_or(ProtocolError::MissingField("entries[].type"))?;
        let kind = MdEntry::from_str(&code_str)?;
        let price_raw = entry.price.filter(|r| !is_raw_null(r));
        let size_raw = entry.size.filter(|r| !is_raw_null(r));
        let date_raw = entry.date.filter(|r| !is_raw_null(r));

        match kind {
            MdEntry::Bi => {
                msg.has_bids = true;
                if let Some(p_raw) = price_raw {
                    msg.bids.push(QuoteLevel {
                        price: parse_decimal_raw("BI.price", p_raw)?,
                        size: parse_optional_decimal_raw("BI.size", size_raw)?,
                    });
                }
            }
            MdEntry::Of => {
                msg.has_offers = true;
                if let Some(p_raw) = price_raw {
                    msg.offers.push(QuoteLevel {
                        price: parse_decimal_raw("OF.price", p_raw)?,
                        size: parse_optional_decimal_raw("OF.size", size_raw)?,
                    });
                }
            }
            MdEntry::La => {
                if let Some(p_raw) = price_raw {
                    la_trade = Some(TradePrint {
                        price: parse_decimal_raw("LA.price", p_raw)?,
                        size: parse_optional_decimal_raw("LA.size", size_raw)?,
                        date: date_raw.map(parse_timestamp_raw).transpose()?,
                    });
                }
            }
            MdEntry::Iv => {
                if let Some(p_raw) = price_raw {
                    iv_trade = Some(TradePrint {
                        price: parse_decimal_raw("IV.price", p_raw)?,
                        size: parse_optional_decimal_raw("IV.size", size_raw)?,
                        date: date_raw.map(parse_timestamp_raw).transpose()?,
                    });
                }
            }
            MdEntry::Op => {
                msg.open = price_raw.map(|r| parse_decimal_raw("OP", r)).transpose()?;
            }
            MdEntry::Cl => {
                msg.close = price_raw.map(|r| parse_decimal_raw("CL", r)).transpose()?;
            }
            MdEntry::Se => {
                msg.settlement_price = price_raw.map(|r| parse_decimal_raw("SE", r)).transpose()?;
            }
            MdEntry::Hi => {
                msg.high = price_raw.map(|r| parse_decimal_raw("HI", r)).transpose()?;
            }
            MdEntry::Lo => {
                msg.low = price_raw.map(|r| parse_decimal_raw("LO", r)).transpose()?;
            }
            MdEntry::Oi => {
                msg.open_interest = size_raw
                    .or(price_raw)
                    .map(|r| parse_decimal_raw("OI", r))
                    .transpose()?;
            }
            MdEntry::Ev => {
                msg.effective_volume = size_raw
                    .or(price_raw)
                    .map(|r| parse_decimal_raw("EV", r))
                    .transpose()?;
            }
            MdEntry::Nv => {
                msg.nominal_volume = size_raw
                    .or(price_raw)
                    .map(|r| parse_decimal_raw("NV", r))
                    .transpose()?;
            }
            MdEntry::Tv => {
                msg.trade_volume = size_raw
                    .or(price_raw)
                    .map(|r| parse_decimal_raw("TV", r))
                    .transpose()?;
            }
        }
    }

    msg.index_value = iv_trade.as_ref().map(|t| t.price);
    msg.last = la_trade.or(iv_trade);
    Ok(())
}

fn parse_book_levels(
    field: &'static str,
    raw: Option<&RawValue>,
) -> Result<Vec<QuoteLevel>, ProtocolError> {
    let Some(rv) = raw.filter(|r| !is_raw_null(r)) else {
        return Ok(Vec::new());
    };
    let trimmed = rv.get().trim();
    if trimmed.starts_with('[') {
        let levels: Vec<Option<RawLevel<'_>>> = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        let mut out = Vec::with_capacity(levels.len());
        for lvl in levels.into_iter().flatten() {
            if let Some(parsed) = convert_raw_level(field, lvl)? {
                out.push(parsed);
            }
        }
        return Ok(out);
    }
    if trimmed.starts_with('{') {
        let lvl: RawLevel<'_> = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        return Ok(convert_raw_level(field, lvl)?.into_iter().collect());
    }
    Err(ProtocolError::InvalidField {
        field,
        reason: "expected array or object".to_owned(),
    })
}

fn convert_raw_level<'a>(
    field: &'static str,
    lvl: RawLevel<'a>,
) -> Result<Option<QuoteLevel>, ProtocolError> {
    let Some(price_raw) = lvl.price.filter(|r| !is_raw_null(r)) else {
        return Ok(None);
    };
    Ok(Some(QuoteLevel {
        price: parse_decimal_raw(field, price_raw)?,
        size: parse_optional_decimal_raw(field, lvl.size)?,
    }))
}

fn parse_trade_print(
    field: &'static str,
    raw: Option<&RawValue>,
) -> Result<Option<TradePrint>, ProtocolError> {
    let Some(rv) = raw.filter(|r| !is_raw_null(r)) else {
        return Ok(None);
    };
    let trimmed = rv.get().trim();
    if trimmed.starts_with('{') {
        let trade: RawTrade<'_> = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        let Some(price_raw) = trade.price.filter(|r| !is_raw_null(r)) else {
            return Ok(None);
        };
        let date = trade
            .date
            .filter(|r| !is_raw_null(r))
            .map(parse_timestamp_raw)
            .transpose()?;
        return Ok(Some(TradePrint {
            price: parse_decimal_raw(field, price_raw)?,
            size: parse_optional_decimal_raw(field, trade.size)?,
            date,
        }));
    }
    Ok(Some(TradePrint {
        price: parse_decimal_raw(field, rv)?,
        size: None,
        date: None,
    }))
}

fn parse_scalar_metric(
    field: &'static str,
    prefer_size: bool,
    raw: Option<&RawValue>,
) -> Result<Option<Decimal>, ProtocolError> {
    let Some(rv) = raw.filter(|r| !is_raw_null(r)) else {
        return Ok(None);
    };
    let trimmed = rv.get().trim();
    if trimmed.starts_with('{') {
        let metric: RawMetric<'_> = serde_json::from_str(trimmed)
            .map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;
        let (primary, fallback) = if prefer_size {
            (metric.size, metric.price)
        } else {
            (metric.price, metric.size)
        };
        let chosen = primary
            .filter(|r| !is_raw_null(r))
            .or_else(|| fallback.filter(|r| !is_raw_null(r)));
        return chosen.map(|r| parse_decimal_raw(field, r)).transpose();
    }
    parse_decimal_raw(field, rv).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::BymaSettlementQuotes;

    #[test]
    fn parses_object_md_format_with_exact_decimal_precision() {
        let payload = r#"{
            "type": "Md",
            "timestamp": 1700000000123,
            "instrumentId": { "symbol": "SYNFUT/MAR26", "marketId": "ROFX" },
            "marketData": {
                "BI": [{ "price": 1000.5, "size": 10 }],
                "OF": [{ "price": 1001.25, "size": 5 }],
                "LA": { "price": "1000.75", "size": 2, "date": 1700000000000 },
                "OP": { "price": 999.0 },
                "CL": 998.125,
                "SE": { "price": "1.25e-2" },
                "OI": { "size": 5000 },
                "EV": { "size": 123456.78 },
                "NV": { "size": 120 },
                "TV": { "size": 120 },
                "HI": { "price": 1005.0 },
                "LO": { "price": 995.5 }
            }
        }"#;

        let msg = MarketDataMessage::from_json(payload).unwrap();
        assert_eq!(msg.instrument.symbol, "SYNFUT/MAR26");
        assert_eq!(msg.instrument.market_id, "ROFX");
        assert_eq!(
            msg.timestamp,
            Timestamp::from_millisecond(1_700_000_000_123).unwrap()
        );
        assert_eq!(msg.best_bid().unwrap().price, Decimal::new(10005, 1));
        assert_eq!(msg.best_bid().unwrap().size, Some(Decimal::new(10, 0)));
        assert_eq!(msg.best_offer().unwrap().price, Decimal::new(100125, 2));
        assert_eq!(msg.last.as_ref().unwrap().price, Decimal::new(100075, 2));
        assert_eq!(msg.settlement_price, Some(Decimal::new(125, 4)));
        assert_eq!(msg.open_interest, Some(Decimal::new(5000, 0)));
        assert_eq!(msg.effective_volume, Some(Decimal::new(12345678, 2)));
        assert_eq!(msg.high, Some(Decimal::new(1005, 0)));
        assert_eq!(msg.low, Some(Decimal::new(9955, 1)));
    }

    #[test]
    fn parses_legacy_entries_format_matching_object_format() {
        let obj_payload = r#"{
            "type": "Md",
            "timestamp": "2026-01-15T14:30:00Z",
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": {
                "BI": [{ "price": 250.5, "size": 100 }],
                "OF": [{ "price": 251.0, "size": 50 }],
                "LA": { "price": 250.75, "size": 10 },
                "CL": 249.0
            }
        }"#;
        let legacy_payload = r#"{
            "type": "Md",
            "timestamp": "2026-01-15T14:30:00Z",
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": {
                "entries": [
                    { "type": "BI", "price": 250.5, "size": 100 },
                    { "mdEntryType": "OF", "px": 251.0, "sz": 50 },
                    { "type": "LA", "price": 250.75, "size": 10 },
                    { "type": "CL", "price": 249.0 }
                ]
            }
        }"#;

        let obj_msg = MarketDataMessage::from_json(obj_payload).unwrap();
        let legacy_msg = MarketDataMessage::from_json(legacy_payload).unwrap();
        assert_eq!(obj_msg, legacy_msg);
    }

    #[test]
    fn handles_null_empty_and_single_object_fields() {
        let payload_null_md = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": null
        }"#;
        let msg_null = MarketDataMessage::from_json(payload_null_md).unwrap();
        assert!(msg_null.bids.is_empty());
        assert!(msg_null.last.is_none());

        let payload_single = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": {
                "BI": { "price": 100.25, "size": 5 },
                "OF": [],
                "LA": null,
                "CL": null
            }
        }"#;
        let msg_single = MarketDataMessage::from_json(payload_single).unwrap();
        assert_eq!(msg_single.bids.len(), 1);
        assert_eq!(msg_single.bids[0].price, Decimal::new(10025, 2));
        assert!(msg_single.offers.is_empty());
        assert!(msg_single.last.is_none());
    }

    #[test]
    fn falls_back_last_to_iv_when_la_is_absent_for_indices() {
        let iv_only = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "DLR/SPOT", "marketId": "ROFX" },
            "marketData": {
                "IV": { "price": 1185.40, "date": 1700000000 }
            }
        }"#;
        let msg = MarketDataMessage::from_json(iv_only).unwrap();
        assert_eq!(msg.index_value, Some(Decimal::new(118540, 2)));
        assert_eq!(msg.last.as_ref().unwrap().price, Decimal::new(118540, 2));

        let both = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "DOLAR/MTR", "marketId": "ROFX" },
            "marketData": {
                "IV": 1185.40,
                "LA": { "price": 1186.00 }
            }
        }"#;
        let msg_both = MarketDataMessage::from_json(both).unwrap();
        assert_eq!(msg_both.index_value, Some(Decimal::new(118540, 2)));
        assert_eq!(
            msg_both.last.as_ref().unwrap().price,
            Decimal::new(118600, 2)
        );
    }

    #[test]
    fn preserves_separate_byma_settlement_quotes() {
        let ci_json = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX" },
            "marketData": { "BI": [{ "price": 500.0, "size": 10 }] }
        }"#;
        let t24_json = r#"{
            "type": "Md",
            "timestamp": 1700000001,
            "instrumentId": { "symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX" },
            "marketData": { "BI": [{ "price": 502.5, "size": 20 }] }
        }"#;

        let ci = MarketDataMessage::from_json(ci_json).unwrap();
        let t24 = MarketDataMessage::from_json(t24_json).unwrap();

        let mut quotes = BymaSettlementQuotes::new();
        quotes.insert(ci.settlement().unwrap(), ci);
        quotes.insert(t24.settlement().unwrap(), t24);

        assert_eq!(
            quotes.ci().unwrap().best_bid().unwrap().price,
            Decimal::new(5000, 1)
        );
        assert_eq!(
            quotes.t24h().unwrap().best_bid().unwrap().price,
            Decimal::new(5025, 1)
        );
        assert!(quotes.t48h().is_none());
    }

    #[test]
    fn tolerates_null_elements_inside_book_arrays() {
        let payload = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": {
                "BI": [null, { "price": 100.5, "size": 2 }, { "price": null, "size": 1 }]
            }
        }"#;

        let msg = MarketDataMessage::from_json(payload).unwrap();
        assert_eq!(msg.bids.len(), 1);
        assert_eq!(msg.bids[0].price, Decimal::new(1005, 1));
        assert_eq!(msg.bids[0].size, Some(Decimal::new(2, 0)));
    }

    #[test]
    fn tracks_has_bids_and_has_offers_for_omitted_null_and_empty_books() {
        let omitted = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": { "LA": { "price": 100.0 } }
        }"#;
        let msg_omitted = MarketDataMessage::from_json(omitted).unwrap();
        assert!(!msg_omitted.has_bids);
        assert!(!msg_omitted.has_offers);

        let null_bi_empty_of = r#"{
            "type": "Md",
            "timestamp": 1700000001,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": { "BI": null, "OF": [] }
        }"#;
        let msg_mixed = MarketDataMessage::from_json(null_bi_empty_of).unwrap();
        assert!(!msg_mixed.has_bids);
        assert!(msg_mixed.has_offers);
        assert!(msg_mixed.offers.is_empty());
    }

    #[test]
    fn decodes_caucion_and_non_standard_merv_wire_symbols() {
        let caucion_json = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "MERV - XMEV - PESOS - 1D", "marketId": "ROFX" },
            "marketData": { "BI": [{ "price": 32.5, "size": 1000000 }] }
        }"#;
        let caucion = MarketDataMessage::from_json(caucion_json).unwrap();
        assert_eq!(caucion.caucion().unwrap().term.days(), 1);
        assert_eq!(caucion.settlement(), None);

        let exotic_json = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "MERV - XMEV - SYNPESOS - 1D", "marketId": "ROFX" },
            "marketData": { "LA": { "price": 33.0 } }
        }"#;
        let exotic = MarketDataMessage::from_json(exotic_json).unwrap();
        assert_eq!(exotic.instrument.symbol, "MERV - XMEV - SYNPESOS - 1D");
        assert!(exotic.parsed_symbol.is_none());
    }
}
