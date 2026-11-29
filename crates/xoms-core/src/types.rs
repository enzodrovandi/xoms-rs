//! Market domain types, BYMA settlement separation, and symbol classification.

use std::fmt;
use std::str::FromStr;

use jiff::Timestamp;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use crate::caucion::{CaucionCurrency, CaucionSymbol, CaucionTerm};
use crate::error::ProtocolError;

/// Default market identifier expected by Primary API / xOMS, including BYMA symbols.
pub const DEFAULT_MARKET_ID: &str = "ROFX";

/// Standard market data entry codes requested for futures, options, and equities.
pub const STANDARD_MD_ENTRIES: &[MdEntry] = &[
    MdEntry::Bi,
    MdEntry::Of,
    MdEntry::La,
    MdEntry::Op,
    MdEntry::Cl,
    MdEntry::Se,
    MdEntry::Oi,
    MdEntry::Ev,
    MdEntry::Nv,
    MdEntry::Tv,
    MdEntry::Hi,
    MdEntry::Lo,
];

/// Market data entry codes requested for index symbols (includes `IV` index value).
pub const INDEX_MD_ENTRIES: &[MdEntry] = &[
    MdEntry::Iv,
    MdEntry::La,
    MdEntry::Op,
    MdEntry::Cl,
    MdEntry::Hi,
    MdEntry::Lo,
];

/// Validated market identifier wrapper (defaults to `"ROFX"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct MarketId(String);

impl<'de> Deserialize<'de> for MarketId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl MarketId {
    /// Returns the default `"ROFX"` market identifier.
    #[must_use]
    pub fn rofx() -> Self {
        Self(DEFAULT_MARKET_ID.to_owned())
    }

    /// Creates a validated market identifier, rejecting empty strings.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidField`] if `id` is empty or whitespace-only.
    pub fn new(id: impl Into<String>) -> Result<Self, ProtocolError> {
        let raw = id.into();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProtocolError::InvalidField {
                field: "marketId",
                reason: "market identifier must not be empty".to_owned(),
            });
        }
        Ok(Self(trimmed.to_owned()))
    }

    /// Returns the market identifier string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for MarketId {
    fn default() -> Self {
        Self::rofx()
    }
}

impl fmt::Display for MarketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// BYMA settlement horizon parsed from `MERV - XMEV - <TICKER> - <SETTLEMENT>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Settlement {
    /// Contado Inmediato (`CI`).
    Ci,
    /// 24-hour settlement (`24hs`).
    T24h,
    /// 48-hour settlement (`48hs`).
    T48h,
}

impl Settlement {
    /// Returns the canonical Primary API / BYMA settlement token (`"CI"`, `"24hs"`, `"48hs"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ci => "CI",
            Self::T24h => "24hs",
            Self::T48h => "48hs",
        }
    }
}

impl fmt::Display for Settlement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Settlement {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("CI") {
            Ok(Self::Ci)
        } else if trimmed.eq_ignore_ascii_case("24hs") {
            Ok(Self::T24h)
        } else if trimmed.eq_ignore_ascii_case("48hs") {
            Ok(Self::T48h)
        } else {
            Err(ProtocolError::InvalidSymbol(s.to_owned()))
        }
    }
}

/// Recognized non-core BYMA settlement/modality suffixes accepted in `BymaOther`.
const BYMA_OTHER_SUFFIXES: &[&str] = &["72hs", "T0", "T1", "T2", "CN", "PL"];

fn is_supported_byma_other_suffix(raw: &str) -> bool {
    let trimmed = raw.trim();
    BYMA_OTHER_SUFFIXES
        .iter()
        .any(|suffix| trimmed.eq_ignore_ascii_case(suffix))
}

/// Classification of a Primary API / xOMS symbol string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub enum InstrumentKind {
    /// BYMA cash equity/bond instrument with explicit core settlement horizon (`CI`, `24hs`, `48hs`).
    Byma {
        /// Underlying BYMA ticker segment (e.g. `SYNA`).
        ticker: String,
        /// Settlement horizon (`CI`, `24hs`, or `48hs`).
        settlement: Settlement,
    },
    /// BYMA instrument with recognized non-core settlement/modality suffix (`72hs`, `T0`, `T1`, `T2`, `CN`, `PL`).
    BymaOther {
        /// Underlying BYMA ticker segment (e.g. `SYNB30`).
        ticker: String,
        /// Non-core settlement or modality suffix preserving trimmed wire text.
        suffix: String,
    },
    /// BYMA caucion (securities repo / money-market) contract (`PESOS` / `DOLAR` / `CABLE`, `1..=365` days).
    BymaCaucion(CaucionSymbol),
    /// Spot or reference index (e.g. `DLR/SPOT` or `DOLAR/MTR`).
    Index,
    /// Standard futures, options, or generic ROFX instrument.
    Standard,
}

/// Returns `true` for protocol index symbols requiring `IV` subscriptions.
#[must_use]
pub fn is_index_symbol(symbol: &str) -> bool {
    let trimmed = symbol.trim();
    trimmed.eq_ignore_ascii_case("DLR/SPOT") || trimmed.eq_ignore_ascii_case("DOLAR/MTR")
}

/// Normalized symbol representation preserving original text and parsed classification.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct ParsedSymbol {
    raw: String,
    kind: InstrumentKind,
}

impl ParsedSymbol {
    /// Parses and classifies a Primary / xOMS instrument symbol.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidSymbol`] if the symbol is blank or uses the
    /// `MERV - ...` BYMA prefix with missing segments or an unrecognized settlement.
    pub fn parse(raw: &str) -> Result<Self, ProtocolError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
        }

        let mut parts = trimmed.split(" - ").map(str::trim);
        if parts.next().is_some_and(|p| p.eq_ignore_ascii_case("MERV")) {
            let Some(market_seg) = parts.next() else {
                return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
            };
            let Some(ticker_seg) = parts.next() else {
                return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
            };
            let Some(tail_seg) = parts.next() else {
                return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
            };
            if parts.next().is_some()
                || !market_seg.eq_ignore_ascii_case("XMEV")
                || ticker_seg.is_empty()
            {
                return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
            }
            if let Ok(settlement) = tail_seg.parse::<Settlement>() {
                return Ok(Self {
                    raw: trimmed.to_owned(),
                    kind: InstrumentKind::Byma {
                        ticker: ticker_seg.to_owned(),
                        settlement,
                    },
                });
            }
            if let (Ok(currency), Ok(term)) = (
                ticker_seg.parse::<CaucionCurrency>(),
                tail_seg.parse::<CaucionTerm>(),
            ) {
                return Ok(Self {
                    raw: trimmed.to_owned(),
                    kind: InstrumentKind::BymaCaucion(CaucionSymbol::new(currency, term)),
                });
            }
            if ticker_seg.parse::<CaucionCurrency>().is_err()
                && is_supported_byma_other_suffix(tail_seg)
            {
                return Ok(Self {
                    raw: trimmed.to_owned(),
                    kind: InstrumentKind::BymaOther {
                        ticker: ticker_seg.to_owned(),
                        suffix: tail_seg.to_owned(),
                    },
                });
            }
            return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
        }

        let kind = if is_index_symbol(trimmed) {
            InstrumentKind::Index
        } else {
            InstrumentKind::Standard
        };

        Ok(Self {
            raw: trimmed.to_owned(),
            kind,
        })
    }

    /// Returns the trimmed original symbol string.
    #[must_use]
    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Returns the classified instrument kind.
    #[must_use]
    pub fn kind(&self) -> &InstrumentKind {
        &self.kind
    }

    /// Returns the BYMA settlement horizon when this symbol is a core BYMA instrument (`CI`, `24hs`, `48hs`).
    #[must_use]
    pub fn settlement(&self) -> Option<Settlement> {
        match &self.kind {
            InstrumentKind::Byma { settlement, .. } => Some(*settlement),
            InstrumentKind::BymaOther { .. }
            | InstrumentKind::BymaCaucion(_)
            | InstrumentKind::Index
            | InstrumentKind::Standard => None,
        }
    }

    /// Returns the BYMA ticker segment when this symbol is a BYMA equity/bond instrument.
    #[must_use]
    pub fn byma_ticker(&self) -> Option<&str> {
        match &self.kind {
            InstrumentKind::Byma { ticker, .. } | InstrumentKind::BymaOther { ticker, .. } => {
                Some(ticker)
            }
            InstrumentKind::BymaCaucion(_) | InstrumentKind::Index | InstrumentKind::Standard => {
                None
            }
        }
    }

    /// Returns the parsed [`CaucionSymbol`] when this symbol is a BYMA caucion contract.
    #[must_use]
    pub fn caucion(&self) -> Option<CaucionSymbol> {
        match &self.kind {
            InstrumentKind::BymaCaucion(sym) => Some(*sym),
            InstrumentKind::Byma { .. }
            | InstrumentKind::BymaOther { .. }
            | InstrumentKind::Index
            | InstrumentKind::Standard => None,
        }
    }

    /// Returns `true` if this symbol is a spot/reference index.
    #[must_use]
    pub fn is_index(&self) -> bool {
        matches!(self.kind, InstrumentKind::Index)
    }

    /// Converts this symbol into a [`ProductId`] using `"ROFX"` as `marketId`.
    #[must_use]
    pub fn to_product_id(&self) -> ProductId {
        ProductId {
            symbol: self.raw.clone(),
            market_id: DEFAULT_MARKET_ID.to_owned(),
        }
    }
}

/// Separate per-settlement slots for a BYMA instrument, never collapsing books.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BymaSettlementQuotes<T> {
    ci: Option<T>,
    t24h: Option<T>,
    t48h: Option<T>,
}

impl<T> Default for BymaSettlementQuotes<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> BymaSettlementQuotes<T> {
    /// Creates an empty container where `CI`, `24hs`, and `48hs` are all `None`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ci: None,
            t24h: None,
            t48h: None,
        }
    }

    /// Inserts or replaces the quote stored for `settlement`, returning any prior value.
    pub fn insert(&mut self, settlement: Settlement, value: T) -> Option<T> {
        let slot = match settlement {
            Settlement::Ci => &mut self.ci,
            Settlement::T24h => &mut self.t24h,
            Settlement::T48h => &mut self.t48h,
        };
        slot.replace(value)
    }

    /// Returns the quote stored for `settlement`, if present.
    #[must_use]
    pub fn get(&self, settlement: Settlement) -> Option<&T> {
        match settlement {
            Settlement::Ci => self.ci.as_ref(),
            Settlement::T24h => self.t24h.as_ref(),
            Settlement::T48h => self.t48h.as_ref(),
        }
    }

    /// Returns the `CI` settlement quote, if present.
    #[must_use]
    pub fn ci(&self) -> Option<&T> {
        self.ci.as_ref()
    }

    /// Returns the `24hs` settlement quote, if present.
    #[must_use]
    pub fn t24h(&self) -> Option<&T> {
        self.t24h.as_ref()
    }

    /// Returns the `48hs` settlement quote, if present.
    #[must_use]
    pub fn t48h(&self) -> Option<&T> {
        self.t48h.as_ref()
    }
}

/// Product identifier sent on Primary / xOMS wire frames.
///
/// Field declaration order is protocol-significant: `symbol` MUST serialize before `marketId`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct ProductId {
    /// Instrument symbol (serialized first).
    pub symbol: String,
    /// Market identifier (serialized second, `"ROFX"` for ROFX and BYMA instruments).
    #[serde(rename = "marketId")]
    pub market_id: String,
}

impl<'de> Deserialize<'de> for ProductId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RawProductId {
            symbol: String,
            market_id: String,
        }

        let raw = RawProductId::deserialize(deserializer)?;
        Self::new(raw.symbol, raw.market_id).map_err(serde::de::Error::custom)
    }
}

impl ProductId {
    /// Creates a [`ProductId`] with `"ROFX"` as `marketId`.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidSymbol`] if `symbol` is empty or whitespace-only.
    pub fn rofx(symbol: impl Into<String>) -> Result<Self, ProtocolError> {
        Self::new(symbol, DEFAULT_MARKET_ID)
    }

    /// Creates a [`ProductId`] with explicit `symbol` and `market_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidSymbol`] or [`ProtocolError::InvalidField`] if
    /// either value is empty or whitespace-only.
    pub fn new(
        symbol: impl Into<String>,
        market_id: impl Into<String>,
    ) -> Result<Self, ProtocolError> {
        let sym = symbol.into();
        let sym_trimmed = sym.trim();
        if sym_trimmed.is_empty() {
            return Err(ProtocolError::InvalidSymbol(sym));
        }
        let mkt = MarketId::new(market_id)?;
        Ok(Self {
            symbol: sym_trimmed.to_owned(),
            market_id: mkt.0,
        })
    }
}

/// Single price/size level in a bid (`BI`) or offer (`OF`) book side.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QuoteLevel {
    /// Exact decimal price.
    pub price: Decimal,
    /// Optional exact decimal size.
    pub size: Option<Decimal>,
}

/// Last trade or index print value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TradePrint {
    /// Exact decimal trade or index price.
    pub price: Decimal,
    /// Optional exact decimal trade size.
    pub size: Option<Decimal>,
    /// Optional UTC timestamp attached to the print.
    pub date: Option<Timestamp>,
}

/// Supported Primary API / xOMS market data entry codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MdEntry {
    /// Best bids (`BI`).
    Bi,
    /// Best offers (`OF`).
    Of,
    /// Last traded price (`LA`).
    La,
    /// Session opening price (`OP`).
    Op,
    /// Previous or session close price (`CL`).
    Cl,
    /// Settlement price (`SE`).
    Se,
    /// Open interest (`OI`).
    Oi,
    /// Effective volume (`EV`).
    Ev,
    /// Nominal volume (`NV`).
    Nv,
    /// Trade volume (`TV`).
    Tv,
    /// Session high (`HI`).
    Hi,
    /// Session low (`LO`).
    Lo,
    /// Index value (`IV`).
    Iv,
}

impl MdEntry {
    /// Returns the uppercase wire tag for this entry.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bi => "BI",
            Self::Of => "OF",
            Self::La => "LA",
            Self::Op => "OP",
            Self::Cl => "CL",
            Self::Se => "SE",
            Self::Oi => "OI",
            Self::Ev => "EV",
            Self::Nv => "NV",
            Self::Tv => "TV",
            Self::Hi => "HI",
            Self::Lo => "LO",
            Self::Iv => "IV",
        }
    }
}

impl fmt::Display for MdEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MdEntry {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "BI" => Ok(Self::Bi),
            "OF" => Ok(Self::Of),
            "LA" => Ok(Self::La),
            "OP" => Ok(Self::Op),
            "CL" => Ok(Self::Cl),
            "SE" => Ok(Self::Se),
            "OI" => Ok(Self::Oi),
            "EV" => Ok(Self::Ev),
            "NV" => Ok(Self::Nv),
            "TV" => Ok(Self::Tv),
            "HI" => Ok(Self::Hi),
            "LO" => Ok(Self::Lo),
            "IV" => Ok(Self::Iv),
            other => Err(ProtocolError::InvalidField {
                field: "entry",
                reason: format!("unknown MdEntry code '{other}'"),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byma_settlements_parse_independently_and_preserve_none_when_missing() {
        let ci = ParsedSymbol::parse("MERV - XMEV - SYNA - CI").unwrap();
        let t24 = ParsedSymbol::parse("MERV - XMEV - SYNA - 24hs").unwrap();
        let t48 = ParsedSymbol::parse("MERV - XMEV - SYNA - 48hs").unwrap();

        assert_eq!(ci.settlement(), Some(Settlement::Ci));
        assert_eq!(t24.settlement(), Some(Settlement::T24h));
        assert_eq!(t48.settlement(), Some(Settlement::T48h));
        assert_eq!(ci.byma_ticker(), Some("SYNA"));
        assert_eq!(ci.to_product_id().market_id, "ROFX");

        let mut quotes = BymaSettlementQuotes::new();
        quotes.insert(Settlement::Ci, Decimal::new(105050, 2));
        quotes.insert(Settlement::T24h, Decimal::new(105500, 2));

        assert_eq!(quotes.ci(), Some(&Decimal::new(105050, 2)));
        assert_eq!(quotes.t24h(), Some(&Decimal::new(105500, 2)));
        assert_eq!(quotes.t48h(), None);

        let t72 = ParsedSymbol::parse("MERV - XMEV - SYNA - 72hs").unwrap();
        assert_eq!(t72.settlement(), None);
        assert_eq!(t72.byma_ticker(), Some("SYNA"));
        assert!(matches!(
            t72.kind(),
            InstrumentKind::BymaOther { ticker, suffix } if ticker == "SYNA" && suffix == "72hs"
        ));

        for other in ["T0", "T1", "T2", "CN", "PL"] {
            let sym = ParsedSymbol::parse(&format!("MERV - XMEV - SYNA - {other}")).unwrap();
            assert_eq!(sym.settlement(), None);
            assert_eq!(sym.byma_ticker(), Some("SYNA"));
            assert!(matches!(sym.kind(), InstrumentKind::BymaOther { .. }));
        }

        for bad in [
            "MERV - XMEV - SYNA - BOGUS",
            "MERV - XMEV - SYNA - 1D",
            "MERV - XMEV - PESOS - 72hs",
            "MERV - XMEV - SYNPESOS - 1D",
        ] {
            let invalid = ParsedSymbol::parse(bad).unwrap_err();
            assert!(
                matches!(invalid, ProtocolError::InvalidSymbol(_)),
                "expected InvalidSymbol for {bad:?}"
            );
        }

        let caucion = ParsedSymbol::parse("MERV - XMEV - PESOS - 7D").unwrap();
        assert_eq!(
            caucion.caucion(),
            Some(CaucionSymbol::new(
                CaucionCurrency::Pesos,
                CaucionTerm::new(7).unwrap()
            ))
        );
        assert_eq!(caucion.settlement(), None);
        assert_eq!(caucion.byma_ticker(), None);

        let cable = ParsedSymbol::parse("MERV - XMEV - CABLE - 1D").unwrap();
        assert_eq!(
            cable.caucion(),
            Some(CaucionSymbol::new(
                CaucionCurrency::Cable,
                CaucionTerm::new(1).unwrap()
            ))
        );
    }

    #[test]
    fn index_and_standard_symbols_classify_correctly() {
        let spot = ParsedSymbol::parse("DLR/SPOT").unwrap();
        assert!(spot.is_index());

        let mtr = ParsedSymbol::parse("dolar/mtr").unwrap();
        assert!(mtr.is_index());

        let fut = ParsedSymbol::parse("SYNFUT/MAR26").unwrap();
        assert!(!fut.is_index());
        assert_eq!(fut.settlement(), None);

        assert!(matches!(
            ParsedSymbol::parse("   "),
            Err(ProtocolError::InvalidSymbol(_))
        ));
    }

    #[test]
    fn market_id_and_product_id_deserialize_enforce_validation() {
        let valid_mkt: MarketId = serde_json::from_str(r#"" ROFX ""#).unwrap();
        assert_eq!(valid_mkt.as_str(), "ROFX");
        assert!(serde_json::from_str::<MarketId>(r#""""#).is_err());
        assert!(serde_json::from_str::<MarketId>(r#""   ""#).is_err());

        let valid_prod: ProductId =
            serde_json::from_str(r#"{"symbol":" SYNA ","marketId":" ROFX "}"#).unwrap();
        assert_eq!(valid_prod, ProductId::rofx("SYNA").unwrap());
        assert!(serde_json::from_str::<ProductId>(r#"{"symbol":"","marketId":"ROFX"}"#).is_err());
        assert!(
            serde_json::from_str::<ProductId>(r#"{"symbol":"SYNA","marketId":"   "}"#).is_err()
        );
    }
}
