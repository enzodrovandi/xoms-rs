//! Multi-unit UTC timestamp parser supporting ISO-8601 and numeric epochs.

use jiff::civil::DateTime as CivilDateTime;
use jiff::tz::Offset;
use jiff::Timestamp;
use rust_decimal::Decimal;
use serde_json::value::RawValue;

use crate::error::ProtocolError;
use crate::protocol::decimal::{is_raw_null, parse_decimal_raw, parse_decimal_str};

const SEC_THRESHOLD: u128 = 100_000_000_000;
const MS_THRESHOLD: u128 = 100_000_000_000_000;
const US_THRESHOLD: u128 = 100_000_000_000_000_000;

/// Parses a JSON `RawValue` timestamp (ISO-8601 string or numeric epoch) into UTC.
///
/// # Errors
///
/// Returns [`ProtocolError::MissingField`] for `null` or [`ProtocolError::InvalidTimestamp`]
/// when the value cannot be decoded.
pub fn parse_timestamp_raw(raw: &RawValue) -> Result<Timestamp, ProtocolError> {
    if is_raw_null(raw) {
        return Err(ProtocolError::MissingField("timestamp"));
    }
    let raw_str = raw.get().trim();
    if raw_str.starts_with('"') {
        let text: String = serde_json::from_str(raw_str)
            .map_err(|err| ProtocolError::InvalidTimestamp(err.to_string()))?;
        return parse_timestamp_str(&text);
    }
    if raw_str
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_digit() || ch == '-')
    {
        if let Ok(integer) = raw_str.parse::<i128>() {
            return parse_epoch_i128(integer);
        }
        let decimal = parse_decimal_raw("timestamp", raw)
            .map_err(|_| ProtocolError::InvalidTimestamp(raw_str.to_owned()))?;
        return parse_epoch_decimal(decimal);
    }
    Err(ProtocolError::InvalidTimestamp(raw_str.to_owned()))
}

/// Parses a string timestamp (RFC3339, naive ISO-8601 UTC, or numeric epoch string).
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidTimestamp`] if `input` is empty or unparseable.
pub fn parse_timestamp_str(input: &str) -> Result<Timestamp, ProtocolError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ProtocolError::InvalidTimestamp(input.to_owned()));
    }
    if let Ok(ts) = trimmed.parse::<Timestamp>() {
        return Ok(ts);
    }
    if let Ok(civil) = trimmed.parse::<CivilDateTime>() {
        return Offset::UTC
            .to_timestamp(civil)
            .map_err(|err| ProtocolError::InvalidTimestamp(err.to_string()));
    }
    if let Ok(integer) = trimmed.parse::<i128>() {
        return parse_epoch_i128(integer);
    }
    if let Ok(decimal) = parse_decimal_str("timestamp", trimmed) {
        return parse_epoch_decimal(decimal);
    }
    Err(ProtocolError::InvalidTimestamp(input.to_owned()))
}

/// Parses an integer epoch timestamp into UTC, inferring seconds, ms, us, or ns by magnitude.
///
/// # Errors
///
/// Returns [`ProtocolError::InvalidTimestamp`] if the resulting instant is out of range.
pub fn parse_epoch_i128(value: i128) -> Result<Timestamp, ProtocolError> {
    let mag = value.unsigned_abs();
    let res = if mag < SEC_THRESHOLD {
        let secs =
            i64::try_from(value).map_err(|_| ProtocolError::InvalidTimestamp(value.to_string()))?;
        Timestamp::from_second(secs)
    } else if mag < MS_THRESHOLD {
        let ms =
            i64::try_from(value).map_err(|_| ProtocolError::InvalidTimestamp(value.to_string()))?;
        Timestamp::from_millisecond(ms)
    } else if mag < US_THRESHOLD {
        let us =
            i64::try_from(value).map_err(|_| ProtocolError::InvalidTimestamp(value.to_string()))?;
        Timestamp::from_microsecond(us)
    } else {
        Timestamp::from_nanosecond(value)
    };
    res.map_err(|err| ProtocolError::InvalidTimestamp(err.to_string()))
}

fn parse_epoch_decimal(value: Decimal) -> Result<Timestamp, ProtocolError> {
    let int_part = i128::try_from(value.trunc())
        .map_err(|_| ProtocolError::InvalidTimestamp(value.to_string()))?;
    if value.fract().is_zero() {
        return parse_epoch_i128(int_part);
    }

    let mag = int_part.unsigned_abs();
    let ns_multiplier: i64 = if mag < SEC_THRESHOLD {
        1_000_000_000
    } else if mag < MS_THRESHOLD {
        1_000_000
    } else if mag < US_THRESHOLD {
        1_000
    } else {
        1
    };

    let scaled = value
        .checked_mul(Decimal::from(ns_multiplier))
        .ok_or_else(|| ProtocolError::InvalidTimestamp(value.to_string()))?;
    let total_ns = i128::try_from(scaled.trunc())
        .map_err(|_| ProtocolError::InvalidTimestamp(value.to_string()))?;
    Timestamp::from_nanosecond(total_ns)
        .map_err(|err| ProtocolError::InvalidTimestamp(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_iso8601_and_offsets_into_utc() {
        let utc = parse_timestamp_str("2026-01-15T14:30:00Z").unwrap();
        let offset = parse_timestamp_str("2026-01-15T11:30:00-03:00").unwrap();
        let naive = parse_timestamp_str("2026-01-15T14:30:00").unwrap();

        assert_eq!(utc, offset);
        assert_eq!(utc, naive);
    }

    #[test]
    fn parses_numeric_epochs_in_seconds_ms_us_ns() {
        let base_sec: i64 = 1_700_000_000;
        let expected = Timestamp::from_second(base_sec).unwrap();

        assert_eq!(parse_epoch_i128(i128::from(base_sec)).unwrap(), expected);
        assert_eq!(
            parse_epoch_i128(i128::from(base_sec) * 1_000).unwrap(),
            expected
        );
        assert_eq!(
            parse_epoch_i128(i128::from(base_sec) * 1_000_000).unwrap(),
            expected
        );
        assert_eq!(
            parse_epoch_i128(i128::from(base_sec) * 1_000_000_000).unwrap(),
            expected
        );

        let raw_ms = serde_json::from_str::<Box<RawValue>>("1700000000123").unwrap();
        assert_eq!(
            parse_timestamp_raw(&raw_ms).unwrap(),
            Timestamp::from_millisecond(1_700_000_000_123).unwrap()
        );

        let raw_frac = serde_json::from_str::<Box<RawValue>>("1700000000.25").unwrap();
        assert_eq!(
            parse_timestamp_raw(&raw_frac).unwrap(),
            Timestamp::from_millisecond(1_700_000_000_250).unwrap()
        );
    }

    #[test]
    fn rejects_invalid_and_null_timestamps() {
        assert!(matches!(
            parse_timestamp_str("not-a-timestamp"),
            Err(ProtocolError::InvalidTimestamp(_))
        ));
        let raw_null = serde_json::from_str::<Box<RawValue>>("null").unwrap();
        assert!(matches!(
            parse_timestamp_raw(&raw_null),
            Err(ProtocolError::MissingField("timestamp"))
        ));
    }
}
