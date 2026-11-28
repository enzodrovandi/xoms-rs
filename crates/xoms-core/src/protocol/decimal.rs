//! Exact `Decimal` parsing from `serde_json::value::RawValue` without `f64`.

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
        Decimal::from_str_exact(trimmed)
    };
    parsed.map_err(|err| ProtocolError::InvalidDecimal {
        field,
        reason: err.to_string(),
    })
}
