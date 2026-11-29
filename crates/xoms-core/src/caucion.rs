//! BYMA caucion (securities repo / money-market) domain types and term-curve container.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::ProtocolError;
use crate::types::{ProductId, DEFAULT_MARKET_ID};

/// Currency denomination of a BYMA caucion contract (`PESOS`, `DOLAR`, or `CABLE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum CaucionCurrency {
    /// Argentine peso caucion (`MERV - XMEV - PESOS - <N>D`).
    Pesos,
    /// US dollar (MEP/local) caucion (`MERV - XMEV - DOLAR - <N>D`).
    Dolar,
    /// US dollar cable (CCL) caucion (`MERV - XMEV - CABLE - <N>D`).
    Cable,
}

impl CaucionCurrency {
    /// Returns the Primary / BYMA wire ticker segment (`"PESOS"`, `"DOLAR"`, or `"CABLE"`).
    #[must_use]
    pub const fn as_wire_segment(self) -> &'static str {
        match self {
            Self::Pesos => "PESOS",
            Self::Dolar => "DOLAR",
            Self::Cable => "CABLE",
        }
    }

    /// Returns the ISO 4217 currency code (`"ARS"` or `"USD"`).
    #[must_use]
    pub const fn iso_code(self) -> &'static str {
        match self {
            Self::Pesos => "ARS",
            Self::Dolar | Self::Cable => "USD",
        }
    }
}

impl fmt::Display for CaucionCurrency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_wire_segment())
    }
}

impl FromStr for CaucionCurrency {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("PESOS") {
            Ok(Self::Pesos)
        } else if trimmed.eq_ignore_ascii_case("DOLAR") || trimmed.eq_ignore_ascii_case("DOLARES") {
            Ok(Self::Dolar)
        } else if trimmed.eq_ignore_ascii_case("CABLE") {
            Ok(Self::Cable)
        } else {
            Err(ProtocolError::InvalidSymbol(s.to_owned()))
        }
    }
}

/// Validated caucion tenor in calendar days (`1..=365`, formatted `<N>D`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct CaucionTerm(u16);

impl<'de> Deserialize<'de> for CaucionTerm {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let days = u16::deserialize(deserializer)?;
        Self::new(days).map_err(serde::de::Error::custom)
    }
}

impl CaucionTerm {
    /// Minimum supported caucion tenor in days (`1D`).
    pub const MIN_DAYS: u16 = 1;

    /// Maximum supported caucion tenor in days (`365D`).
    pub const MAX_DAYS: u16 = 365;

    /// Creates a validated [`CaucionTerm`] within [`Self::MIN_DAYS`]..=[`Self::MAX_DAYS`].
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidSymbol`] if `days` is `0` or exceeds `365`.
    pub fn new(days: u16) -> Result<Self, ProtocolError> {
        if !(Self::MIN_DAYS..=Self::MAX_DAYS).contains(&days) {
            return Err(ProtocolError::InvalidSymbol(format!("{days}D")));
        }
        Ok(Self(days))
    }

    /// Returns the number of calendar days (`1..=365`).
    #[must_use]
    pub const fn days(self) -> u16 {
        self.0
    }
}

impl fmt::Display for CaucionTerm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}D", self.0)
    }
}

impl FromStr for CaucionTerm {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        let num_part = trimmed
            .strip_suffix('D')
            .or_else(|| trimmed.strip_suffix('d'))
            .ok_or_else(|| ProtocolError::InvalidSymbol(s.to_owned()))?;
        if num_part.is_empty() || !num_part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ProtocolError::InvalidSymbol(s.to_owned()));
        }
        let days = num_part
            .parse::<u16>()
            .map_err(|_| ProtocolError::InvalidSymbol(s.to_owned()))?;
        Self::new(days).map_err(|_| ProtocolError::InvalidSymbol(s.to_owned()))
    }
}

/// Parsed BYMA caucion contract (`MERV - XMEV - <PESOS|DOLAR|CABLE> - <N>D`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CaucionSymbol {
    /// Contract currency (`PESOS`, `DOLAR`, or `CABLE`).
    pub currency: CaucionCurrency,
    /// Contract tenor in days (`1..=365`).
    pub term: CaucionTerm,
}

impl CaucionSymbol {
    /// Constructs a [`CaucionSymbol`] from validated currency and term.
    #[must_use]
    pub const fn new(currency: CaucionCurrency, term: CaucionTerm) -> Self {
        Self { currency, term }
    }

    /// Parses a BYMA caucion symbol such as `"MERV - XMEV - PESOS - 1D"`.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidSymbol`] if the segments do not match
    /// `MERV - XMEV - <PESOS|DOLAR|CABLE> - <1..=365>D`.
    pub fn parse(raw: &str) -> Result<Self, ProtocolError> {
        let trimmed = raw.trim();
        let parts: Vec<&str> = trimmed.split(" - ").map(str::trim).collect();
        if parts.len() != 4
            || !parts[0].eq_ignore_ascii_case("MERV")
            || !parts[1].eq_ignore_ascii_case("XMEV")
        {
            return Err(ProtocolError::InvalidSymbol(raw.to_owned()));
        }
        let currency = parts[2]
            .parse::<CaucionCurrency>()
            .map_err(|_| ProtocolError::InvalidSymbol(raw.to_owned()))?;
        let term = parts[3]
            .parse::<CaucionTerm>()
            .map_err(|_| ProtocolError::InvalidSymbol(raw.to_owned()))?;
        Ok(Self::new(currency, term))
    }

    /// Formats the canonical Primary / BYMA wire symbol string.
    #[must_use]
    pub fn wire_symbol(self) -> String {
        self.to_string()
    }

    /// Converts this caucion symbol into a [`ProductId`] with `"ROFX"` as `marketId`.
    #[must_use]
    pub fn to_product_id(self) -> ProductId {
        ProductId {
            symbol: self.wire_symbol(),
            market_id: DEFAULT_MARKET_ID.to_owned(),
        }
    }
}

impl fmt::Display for CaucionSymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MERV - XMEV - {} - {}", self.currency, self.term)
    }
}

/// Ordered term-structure curve of caucion quotes or instruments for a single currency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaucionCurve<T> {
    currency: CaucionCurrency,
    points: BTreeMap<CaucionTerm, T>,
}

impl<T> CaucionCurve<T> {
    /// Creates an empty [`CaucionCurve`] for `currency`.
    #[must_use]
    pub fn new(currency: CaucionCurrency) -> Self {
        Self {
            currency,
            points: BTreeMap::new(),
        }
    }

    /// Returns the currency associated with this curve.
    #[must_use]
    pub const fn currency(&self) -> CaucionCurrency {
        self.currency
    }

    /// Inserts or replaces the value at `term`, returning any prior value.
    pub fn insert(&mut self, term: CaucionTerm, value: T) -> Option<T> {
        self.points.insert(term, value)
    }

    /// Returns a reference to the value stored for `term`, if present.
    #[must_use]
    pub fn get(&self, term: CaucionTerm) -> Option<&T> {
        self.points.get(&term)
    }

    /// Removes and returns the value stored for `term`, if present.
    pub fn remove(&mut self, term: CaucionTerm) -> Option<T> {
        self.points.remove(&term)
    }

    /// Returns the number of populated tenors on the curve.
    #[must_use]
    pub fn len(&self) -> usize {
        self.points.len()
    }

    /// Returns `true` when the curve has zero populated tenors.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    /// Iterates over `(term, value)` pairs ordered from shortest to longest tenor.
    pub fn iter(&self) -> impl Iterator<Item = (CaucionTerm, &T)> {
        self.points.iter().map(|(&term, value)| (term, value))
    }

    /// Returns the shortest tenor entry on the curve, if non-empty.
    #[must_use]
    pub fn shortest(&self) -> Option<(CaucionTerm, &T)> {
        self.points
            .first_key_value()
            .map(|(&term, value)| (term, value))
    }

    /// Returns the longest tenor entry on the curve, if non-empty.
    #[must_use]
    pub fn longest(&self) -> Option<(CaucionTerm, &T)> {
        self.points
            .last_key_value()
            .map(|(&term, value)| (term, value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_caucion_symbols_and_rejects_invalid_terms_or_currencies() {
        let pesos = CaucionSymbol::parse("MERV - XMEV - PESOS - 1D").unwrap();
        assert_eq!(pesos.currency, CaucionCurrency::Pesos);
        assert_eq!(pesos.currency.iso_code(), "ARS");
        assert_eq!(pesos.term.days(), 1);
        assert_eq!(pesos.wire_symbol(), "MERV - XMEV - PESOS - 1D");
        assert_eq!(pesos.to_product_id().market_id, "ROFX");

        let usd = CaucionSymbol::parse("merv - xmev - dolares - 30d").unwrap();
        assert_eq!(usd.currency, CaucionCurrency::Dolar);
        assert_eq!(usd.currency.iso_code(), "USD");
        assert_eq!(usd.term.days(), 30);
        assert_eq!(usd.wire_symbol(), "MERV - XMEV - DOLAR - 30D");

        let cable = CaucionSymbol::parse("MERV - XMEV - CABLE - 1D").unwrap();
        assert_eq!(cable.currency, CaucionCurrency::Cable);
        assert_eq!(cable.currency.as_wire_segment(), "CABLE");
        assert_eq!(cable.currency.iso_code(), "USD");
        assert_eq!(cable.term.days(), 1);
        assert_eq!(cable.wire_symbol(), "MERV - XMEV - CABLE - 1D");
        assert_ne!(cable.currency, CaucionCurrency::Dolar);

        for bad in [
            "MERV - XMEV - PESOS - 0D",
            "MERV - XMEV - CABLE - 0D",
            "MERV - XMEV - PESOS - 366D",
            "MERV - XMEV - CABLE - 366D",
            "MERV - XMEV - PESOS - +7D",
            "MERV - XMEV - PESOS - -1D",
            "MERV - XMEV - PESOS - D",
            "MERV - XMEV - PESOS - 72hs",
            "MERV - XMEV - CABLE - 72hs",
            "MERV - XMEV - SYNPESOS - 1D",
            "MERV - XMEV - SYNA - 1D",
            "PESOS - 1D",
        ] {
            assert!(
                matches!(
                    CaucionSymbol::parse(bad),
                    Err(ProtocolError::InvalidSymbol(_))
                ),
                "expected InvalidSymbol for {bad:?}"
            );
        }
    }

    #[test]
    fn caucion_curve_maintains_sorted_tenor_order() {
        let mut curve = CaucionCurve::new(CaucionCurrency::Pesos);
        assert!(curve.is_empty());

        let d30 = CaucionTerm::new(30).unwrap();
        let d1 = CaucionTerm::new(1).unwrap();
        let d7 = CaucionTerm::new(7).unwrap();

        curve.insert(d30, "rate-30");
        curve.insert(d1, "rate-1");
        curve.insert(d7, "rate-7");

        assert_eq!(curve.len(), 3);
        assert_eq!(curve.shortest(), Some((d1, &"rate-1")));
        assert_eq!(curve.longest(), Some((d30, &"rate-30")));
        assert_eq!(
            curve.iter().map(|(t, _)| t.days()).collect::<Vec<_>>(),
            vec![1, 7, 30]
        );
        assert_eq!(curve.remove(d7), Some("rate-7"));
        assert_eq!(curve.get(d7), None);
        assert_eq!(curve.len(), 2);
    }

    #[test]
    fn caucion_term_deserialize_enforces_range_invariants() {
        assert_eq!(
            serde_json::from_str::<CaucionTerm>("1").unwrap(),
            CaucionTerm::new(1).unwrap()
        );
        assert_eq!(
            serde_json::from_str::<CaucionTerm>("365").unwrap(),
            CaucionTerm::new(365).unwrap()
        );
        assert!(serde_json::from_str::<CaucionTerm>("0").is_err());
        assert!(serde_json::from_str::<CaucionTerm>("366").is_err());
    }
}
