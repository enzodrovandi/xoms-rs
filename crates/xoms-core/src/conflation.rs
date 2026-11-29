//! Stateful field-merging market data conflator preserving books and session metrics across deltas.

use std::collections::{BTreeMap, BTreeSet};

use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::caucion::{CaucionCurrency, CaucionCurve, CaucionSymbol};
use crate::protocol::md::MarketDataMessage;
use crate::types::{
    BymaSettlementQuotes, InstrumentKind, ParsedSymbol, ProductId, QuoteLevel, Settlement,
    TradePrint, DEFAULT_MARKET_ID,
};

/// Latest merged market-data state for a single instrument across snapshots and partial deltas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConflatedQuote {
    /// Wire instrument identifier.
    pub instrument: ProductId,
    /// Optional parsed symbol classification.
    pub parsed_symbol: Option<ParsedSymbol>,
    /// UTC timestamp of the most recent ingested update.
    pub timestamp: Timestamp,
    /// Current bid book levels (`BI`).
    pub bids: Vec<QuoteLevel>,
    /// Current offer book levels (`OF`).
    pub offers: Vec<QuoteLevel>,
    /// Last trade (`LA`, or `IV` fallback when `LA` was absent on an update).
    pub last: Option<TradePrint>,
    /// Latest index value (`IV`).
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
    /// Number of inbound `Md` frames merged into this quote.
    pub update_count: u64,
    /// Monotonic conflator sequence number assigned on the latest update.
    pub sequence: u64,
}

impl ConflatedQuote {
    /// Initializes a [`ConflatedQuote`] from an initial [`MarketDataMessage`].
    #[must_use]
    pub fn from_message(msg: &MarketDataMessage, sequence: u64) -> Self {
        Self {
            instrument: msg.instrument.clone(),
            parsed_symbol: msg.parsed_symbol.clone(),
            timestamp: msg.timestamp,
            bids: if msg.has_bids {
                msg.bids.clone()
            } else {
                Vec::new()
            },
            offers: if msg.has_offers {
                msg.offers.clone()
            } else {
                Vec::new()
            },
            last: msg.last.clone(),
            index_value: msg.index_value,
            open: msg.open,
            close: msg.close,
            settlement_price: msg.settlement_price,
            open_interest: msg.open_interest,
            effective_volume: msg.effective_volume,
            nominal_volume: msg.nominal_volume,
            trade_volume: msg.trade_volume,
            high: msg.high,
            low: msg.low,
            update_count: 1,
            sequence,
        }
    }

    /// Merges a partial or full [`MarketDataMessage`] delta into this quote without losing
    /// previously observed fields that were omitted in `delta`.
    ///
    /// When `delta.has_bids` or `delta.has_offers` is `true`, the corresponding book side is
    /// replaced (allowing explicit `"BI": []` or `"OF": []` frames to clear an empty book side);
    /// when `false`, the prior book side is preserved intact.
    pub fn apply_delta(&mut self, delta: &MarketDataMessage, sequence: u64) {
        self.timestamp = delta.timestamp;
        if self.parsed_symbol.is_none() {
            self.parsed_symbol = delta.parsed_symbol.clone();
        }
        if delta.has_bids {
            self.bids.clone_from(&delta.bids);
        }
        if delta.has_offers {
            self.offers.clone_from(&delta.offers);
        }
        if let Some(last) = &delta.last {
            self.last = Some(last.clone());
        }
        merge_opt_copy(&mut self.index_value, delta.index_value);
        merge_opt_copy(&mut self.open, delta.open);
        merge_opt_copy(&mut self.close, delta.close);
        merge_opt_copy(&mut self.settlement_price, delta.settlement_price);
        merge_opt_copy(&mut self.open_interest, delta.open_interest);
        merge_opt_copy(&mut self.effective_volume, delta.effective_volume);
        merge_opt_copy(&mut self.nominal_volume, delta.nominal_volume);
        merge_opt_copy(&mut self.trade_volume, delta.trade_volume);
        merge_opt_copy(&mut self.high, delta.high);
        merge_opt_copy(&mut self.low, delta.low);
        self.update_count = self.update_count.saturating_add(1);
        self.sequence = sequence;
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

    /// Returns the BYMA settlement horizon if this quote belongs to a BYMA equity/bond instrument.
    #[must_use]
    pub fn settlement(&self) -> Option<Settlement> {
        self.parsed_symbol
            .as_ref()
            .and_then(ParsedSymbol::settlement)
    }

    /// Returns the parsed [`CaucionSymbol`] if this quote belongs to a BYMA caucion contract.
    #[must_use]
    pub fn caucion(&self) -> Option<CaucionSymbol> {
        self.parsed_symbol.as_ref().and_then(ParsedSymbol::caucion)
    }
}

fn merge_opt_copy<T: Copy>(slot: &mut Option<T>, incoming: Option<T>) {
    if let Some(val) = incoming {
        *slot = Some(val);
    }
}

/// Stateful per-instrument conflator that merges partial Primary / xOMS `Md` deltas and
/// tracks dirty instruments between downstream snapshot drains.
#[derive(Debug, Clone, Default)]
pub struct Conflator {
    quotes: BTreeMap<ProductId, ConflatedQuote>,
    dirty: BTreeSet<ProductId>,
    sequence: u64,
    total_ingested: u64,
}

impl Conflator {
    /// Creates an empty [`Conflator`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingests an inbound [`MarketDataMessage`], merging it into retained per-instrument state
    /// and marking the instrument dirty for the next [`Self::drain_dirty`] batch.
    pub fn ingest(&mut self, msg: &MarketDataMessage) -> &ConflatedQuote {
        self.sequence = self.sequence.saturating_add(1);
        self.total_ingested = self.total_ingested.saturating_add(1);
        let seq = self.sequence;
        if !self.dirty.contains(&msg.instrument) {
            self.dirty.insert(msg.instrument.clone());
        }

        if let Some(existing) = self.quotes.get_mut(&msg.instrument) {
            existing.apply_delta(msg, seq);
        } else {
            self.quotes.insert(
                msg.instrument.clone(),
                ConflatedQuote::from_message(msg, seq),
            );
        }

        self.quotes
            .get(&msg.instrument)
            .expect("instrument must exist after ingest")
    }

    /// Returns the latest conflated state for `product`, if any.
    #[must_use]
    pub fn get(&self, product: &ProductId) -> Option<&ConflatedQuote> {
        self.quotes.get(product)
    }

    /// Looks up the latest conflated state by symbol string, checking `"ROFX"` first.
    #[must_use]
    pub fn get_by_symbol(&self, symbol: &str) -> Option<&ConflatedQuote> {
        let trimmed = symbol.trim();
        if trimmed.is_empty() {
            return None;
        }
        let default_key = ProductId {
            symbol: trimmed.to_owned(),
            market_id: DEFAULT_MARKET_ID.to_owned(),
        };
        if let Some(quote) = self.quotes.get(&default_key) {
            return Some(quote);
        }
        self.quotes
            .values()
            .find(|quote| quote.instrument.symbol == trimmed)
    }

    /// Returns a deterministic snapshot of all retained instrument quotes.
    #[must_use]
    pub fn snapshot(&self) -> Vec<ConflatedQuote> {
        self.quotes.values().cloned().collect()
    }

    /// Drains and returns all quotes updated since the previous drain in deterministic order,
    /// while preserving full retained quote state for future delta merges.
    pub fn drain_dirty(&mut self) -> Vec<ConflatedQuote> {
        let dirty_keys = std::mem::take(&mut self.dirty);
        dirty_keys
            .into_iter()
            .filter_map(|key| self.quotes.get(&key).cloned())
            .collect()
    }

    /// Returns the number of instruments currently marked dirty.
    #[must_use]
    pub fn dirty_count(&self) -> usize {
        self.dirty.len()
    }

    /// Returns the number of distinct instruments held in the conflator.
    #[must_use]
    pub fn len(&self) -> usize {
        self.quotes.len()
    }

    /// Returns `true` when zero instruments have been ingested or retained.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.quotes.is_empty()
    }

    /// Returns the total number of `Md` messages ingested so far.
    #[must_use]
    pub const fn total_ingested(&self) -> u64 {
        self.total_ingested
    }

    /// Returns the latest conflator sequence number.
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Removes `product` from retained state and the dirty set, returning its last quote if present.
    pub fn remove(&mut self, product: &ProductId) -> Option<ConflatedQuote> {
        self.dirty.remove(product);
        self.quotes.remove(product)
    }

    /// Clears all retained quotes and pending dirty flags without resetting monotonic sequence counters.
    pub fn clear(&mut self) {
        self.quotes.clear();
        self.dirty.clear();
    }

    /// Collects separate BYMA settlement quotes (`CI`, `24hs`, `48hs`) for `ticker`.
    #[must_use]
    pub fn byma_settlements(&self, ticker: &str) -> BymaSettlementQuotes<&ConflatedQuote> {
        let mut quotes = BymaSettlementQuotes::new();
        let target = ticker.trim();
        if target.is_empty() {
            return quotes;
        }
        for quote in self.quotes.values() {
            if let Some(parsed) = &quote.parsed_symbol {
                if let InstrumentKind::Byma {
                    ticker: inst_ticker,
                    settlement,
                } = parsed.kind()
                {
                    if inst_ticker.eq_ignore_ascii_case(target) {
                        quotes.insert(*settlement, quote);
                    }
                }
            }
        }
        quotes
    }

    /// Collects the ordered caucion term curve for `currency` from retained quotes.
    #[must_use]
    pub fn caucion_curve(&self, currency: CaucionCurrency) -> CaucionCurve<&ConflatedQuote> {
        let mut curve = CaucionCurve::new(currency);
        for quote in self.quotes.values() {
            if let Some(caucion) = quote.caucion() {
                if caucion.currency == currency {
                    curve.insert(caucion.term, quote);
                }
            }
        }
        curve
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(m: i64, s: u32) -> Decimal {
        Decimal::new(m, s)
    }

    #[test]
    fn merges_partial_deltas_without_wiping_prior_book_and_clears_on_explicit_empty_array() {
        let mut conflator = Conflator::new();

        let snap = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000000,
                "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
                "marketData": {
                    "BI": [{ "price": 100.5, "size": 10 }],
                    "OF": [{ "price": 101.25, "size": 5 }],
                    "LA": { "price": 100.75, "size": 2 },
                    "OP": 99.0,
                    "CL": 98.5,
                    "HI": 102.0,
                    "LO": 98.0
                }
            }"#,
        )
        .unwrap();
        conflator.ingest(&snap);

        // Partial delta with only LA + EV must keep BI, OF, OP, CL, HI, LO intact.
        let trade_delta = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000001,
                "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
                "marketData": {
                    "LA": { "price": 101.0, "size": 4 },
                    "EV": { "size": 50000 }
                }
            }"#,
        )
        .unwrap();
        let merged = conflator.ingest(&trade_delta);
        assert_eq!(merged.best_bid().unwrap().price, dec(1005, 1));
        assert_eq!(merged.best_offer().unwrap().price, dec(10125, 2));
        assert_eq!(merged.last.as_ref().unwrap().price, dec(1010, 1));
        assert_eq!(merged.open, Some(dec(990, 1)));
        assert_eq!(merged.close, Some(dec(985, 1)));
        assert_eq!(merged.effective_volume, Some(dec(50000, 0)));
        assert_eq!(merged.update_count, 2);

        // Explicit BI: [] clears bids while retaining offers and last.
        let clear_bids = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000002,
                "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
                "marketData": { "BI": [] }
            }"#,
        )
        .unwrap();
        let cleared = conflator.ingest(&clear_bids);
        assert!(cleared.bids.is_empty());
        assert_eq!(cleared.best_offer().unwrap().price, dec(10125, 2));
        assert_eq!(cleared.last.as_ref().unwrap().price, dec(1010, 1));
        assert_eq!(cleared.update_count, 3);
    }

    #[test]
    fn drain_dirty_preserves_retained_state_and_tracks_byma_and_caucion_views() {
        let mut conflator = Conflator::new();

        let ci = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000000,
                "instrumentId": { "symbol": "MERV - XMEV - SYNA - CI", "marketId": "ROFX" },
                "marketData": { "BI": [{ "price": 500.0, "size": 10 }] }
            }"#,
        )
        .unwrap();
        let t24 = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000001,
                "instrumentId": { "symbol": "MERV - XMEV - SYNA - 24hs", "marketId": "ROFX" },
                "marketData": { "OF": [{ "price": 503.0, "size": 20 }] }
            }"#,
        )
        .unwrap();
        let c1 = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000002,
                "instrumentId": { "symbol": "MERV - XMEV - PESOS - 1D", "marketId": "ROFX" },
                "marketData": { "LA": { "price": 31.25 } }
            }"#,
        )
        .unwrap();
        let c7 = MarketDataMessage::from_json(
            r#"{
                "type": "Md",
                "timestamp": 1700000003,
                "instrumentId": { "symbol": "MERV - XMEV - PESOS - 7D", "marketId": "ROFX" },
                "marketData": { "LA": { "price": 32.50 } }
            }"#,
        )
        .unwrap();

        conflator.ingest(&ci);
        conflator.ingest(&t24);
        conflator.ingest(&c1);
        conflator.ingest(&c7);

        assert_eq!(conflator.dirty_count(), 4);
        let drained = conflator.drain_dirty();
        assert_eq!(drained.len(), 4);
        assert_eq!(conflator.dirty_count(), 0);
        assert!(conflator.drain_dirty().is_empty());

        // Retained state still exists after draining.
        assert_eq!(conflator.len(), 4);
        let byma = conflator.byma_settlements("SYNA");
        assert_eq!(byma.ci().unwrap().best_bid().unwrap().price, dec(5000, 1));
        assert_eq!(
            byma.t24h().unwrap().best_offer().unwrap().price,
            dec(5030, 1)
        );
        assert!(byma.t48h().is_none());

        let curve = conflator.caucion_curve(CaucionCurrency::Pesos);
        assert_eq!(curve.len(), 2);
        assert_eq!(
            curve.shortest().unwrap().1.last.as_ref().unwrap().price,
            dec(3125, 2)
        );
        assert_eq!(
            curve.longest().unwrap().1.last.as_ref().unwrap().price,
            dec(3250, 2)
        );
        assert_eq!(
            conflator
                .get_by_symbol("MERV - XMEV - PESOS - 1D")
                .unwrap()
                .sequence,
            3
        );
    }
}
