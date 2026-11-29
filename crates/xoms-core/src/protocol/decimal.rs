//! Exact `Decimal` parsing from `serde_json::value::RawValue` without `f64`.
//!
//! All numeric wire payloads are decoded directly from JSON source slices into
//! [`rust_decimal::Decimal`] without intermediate `f64` conversion. Values with
//! more than 28 fractional digits fall back to base-10 rounding via `Decimal::from_str`
//! (`Underflow` / `ScaleExceedsMaximumPrecision`) while integer-part overflows still
//! fail with `ProtocolError::InvalidDecimal`.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde_json::value::RawValue;

use crate::error::ProtocolError;

pub(crate) fn parse_decimal_raw(
    field: &'static str,
    raw: &RawValue,
) -> Result<Decimal, ProtocolError> {
    let raw_str = raw.get().trim();
    if raw_str == "null" {
        return Err(ProtocolError::MissingField(field));
    }
    if raw_str.starts_with('"') {
        let s: String =
            serde_json::from_str(raw_str).map_err(|err| ProtocolError::InvalidDecimal {
                field,
                reason: err.to_string(),
            })?;
        return parse_decimal_str(field, &s);
    }
    if raw_str
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_digit() || ch == '-')
    {
        return parse_decimal_str(field, raw_str);
    }
    Err(ProtocolError::InvalidDecimal {
        field,
        reason: format!("expected JSON number or decimal string, got '{raw_str}'"),
    })
}

pub(crate) fn parse_optional_decimal_raw(
    field: &'static str,
    raw: Option<&RawValue>,
) -> Result<Option<Decimal>, ProtocolError> {
    match raw {
        None => Ok(None),
        Some(rv) if rv.get().trim() == "null" => Ok(None),
        Some(rv) => parse_decimal_raw(field, rv).map(Some),
    }
}

pub(crate) fn is_raw_null(raw: &RawValue) -> bool {
    raw.get().trim() == "null"
}

/// Parses a trimmed decimal string in pure base-10 without `f64`.
///
/// Attempts exact parsing first (`Decimal::from_str_exact`) and falls back to base-10
/// rounding (`Decimal::from_str`) only when fractional precision exceeds 28 digits
/// (`Underflow` / `ScaleExceedsMaximumPrecision`). Integer-part overflows always fail.
pub(crate) fn parse_decimal_str(
    field: &'static str,
    input: &str,
) -> Result<Decimal, ProtocolError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ProtocolError::InvalidDecimal {
            field,
            reason: "empty decimal string".to_owned(),
        });
    }
    let parsed = if trimmed.contains(['e', 'E']) {
        Decimal::from_scientific(trimmed)
    } else {
        match Decimal::from_str_exact(trimmed) {
            Ok(dec) => Ok(dec),
            Err(
                rust_decimal::Error::Underflow
                | rust_decimal::Error::ScaleExceedsMaximumPrecision(_),
            ) => Decimal::from_str(trimmed),
            Err(err) => Err(err),
        }
    };
    parsed.map_err(|err| ProtocolError::InvalidDecimal {
        field,
        reason: err.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_high_precision_fractional_decimal_without_f64() {
        // 30 fractional digits exceeds Decimal::from_str_exact (28 digits) and rounds in pure decimal.
        let val = parse_decimal_str("EV", "12345.012345678901234567890123456789").unwrap();
        assert!(val > Decimal::new(12345, 0));
        assert!(val < Decimal::new(12346, 0));
    }

    #[test]
    fn rejects_overflow_even_with_long_fractional_fallback() {
        let err = parse_decimal_str("EV", "999999999999999999999999999999999").unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::InvalidDecimal { field: "EV", .. }
        ));
    }
}
