//! Inbound WebSocket frame router and `status: ERROR` missing-product parser.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::error::ProtocolError;
use crate::protocol::md::{MarketDataMessage, RawMdFrame};
use crate::types::ProductId;

const MISSING_PRODUCT_SUFFIXES: &[&str] = &[
    " don't exist",
    " doesn't exist",
    " does not exist",
    " not found",
];

/// Parsed Primary / xOMS `status: ERROR` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProtocolErrorFrame {
    /// Server-reported status string (typically `"ERROR"`).
    pub status: String,
    /// Server-reported error description.
    pub description: String,
    /// Missing product `<SYM>:<MKT>` extracted from `description` when present.
    pub missing_product: Option<ProductId>,
}

/// Dispatched inbound WebSocket frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundFrame {
    /// Market data snapshot or update (`type: "Md"`).
    MarketData(Box<MarketDataMessage>),
    /// Server error frame (`status: "ERROR"` or `type: "ERROR"`).
    Error(ProtocolErrorFrame),
    /// Any other valid JSON frame not handled in Stage 1 (e.g. heartbeat).
    Unknown {
        /// Optional `"type"` field from the JSON object.
        frame_type: Option<String>,
        /// Optional `"status"` field from the JSON object.
        status: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawInboundEnvelope<'a> {
    #[serde(rename = "type", borrow)]
    frame_type: Option<Cow<'a, str>>,
    #[serde(borrow)]
    status: Option<Cow<'a, str>>,
    #[serde(borrow)]
    description: Option<Cow<'a, str>>,
    #[serde(borrow)]
    message: Option<Cow<'a, str>>,
    #[serde(borrow)]
    timestamp: Option<&'a RawValue>,
    #[serde(borrow)]
    instrument_id: Option<&'a RawValue>,
    #[serde(borrow)]
    market_data: Option<&'a RawValue>,
}

/// Extracts `<SYM>:<MKT>` from Primary missing-product error descriptions.
///
/// Uses `rsplit_once(':')` so BYMA symbols containing spaces or hyphens parse cleanly.
#[must_use]
pub fn parse_missing_product(description: &str) -> Option<ProductId> {
    let lower = description.to_ascii_lowercase();
    let start_prefix = "product ";

    let mut candidate_ends: Vec<usize> = MISSING_PRODUCT_SUFFIXES
        .iter()
        .flat_map(|suffix| lower.match_indices(suffix).map(|(idx, _)| idx))
        .collect();
    candidate_ends.sort_unstable();
    candidate_ends.dedup();

    for end in candidate_ends {
        if let Some(pos) = lower[..end].rfind(start_prefix) {
            let start = pos + start_prefix.len();
            let raw_product = description[start..end].trim();
            if let Some((symbol, market_id)) = raw_product.rsplit_once(':') {
                if let Ok(product) = ProductId::new(symbol, market_id) {
                    return Some(product);
                }
            }
        }
    }
    None
}

/// Parses an inbound JSON WebSocket frame into [`InboundFrame`].
///
/// # Errors
///
/// Returns [`ProtocolError`] if the payload is not valid JSON or an `Md` frame is malformed.
pub fn parse_inbound_frame(payload: &str) -> Result<InboundFrame, ProtocolError> {
    let envelope: RawInboundEnvelope<'_> =
        serde_json::from_str(payload).map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;

    let is_error_status = envelope
        .status
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("ERROR"));
    let is_error_type = envelope
        .frame_type
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("ERROR"));

    if is_error_status || is_error_type {
        let status = envelope
            .status
            .map_or_else(|| "ERROR".to_owned(), Cow::into_owned);
        let description = envelope
            .description
            .or(envelope.message)
            .map_or_else(String::new, Cow::into_owned);
        let missing_product = parse_missing_product(&description);
        return Ok(InboundFrame::Error(ProtocolErrorFrame {
            status,
            description,
            missing_product,
        }));
    }

    if envelope
        .frame_type
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("Md"))
    {
        let raw_md = RawMdFrame {
            msg_type: envelope.frame_type,
            timestamp: envelope.timestamp,
            instrument_id: envelope.instrument_id,
            market_data: envelope.market_data,
        };
        return MarketDataMessage::from_raw_frame(raw_md)
            .map(Box::new)
            .map(InboundFrame::MarketData);
    }

    Ok(InboundFrame::Unknown {
        frame_type: envelope.frame_type.map(Cow::into_owned),
        status: envelope.status.map(Cow::into_owned),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_standard_and_byma_missing_products_from_error_frames() {
        let standard =
            r#"{"status":"ERROR","description":"Product SYNBAD/MAR26:ROFX don't exist"}"#;
        let frame = parse_inbound_frame(standard).unwrap();
        assert_eq!(
            frame,
            InboundFrame::Error(ProtocolErrorFrame {
                status: "ERROR".to_owned(),
                description: "Product SYNBAD/MAR26:ROFX don't exist".to_owned(),
                missing_product: Some(ProductId::rofx("SYNBAD/MAR26").unwrap()),
            })
        );

        let byma = r#"{"status":"ERROR","description":"Product MERV - XMEV - SYNBAD - 24hs:ROFX doesn't exist"}"#;
        let byma_frame = parse_inbound_frame(byma).unwrap();
        assert_eq!(
            byma_frame,
            InboundFrame::Error(ProtocolErrorFrame {
                status: "ERROR".to_owned(),
                description: "Product MERV - XMEV - SYNBAD - 24hs:ROFX doesn't exist".to_owned(),
                missing_product: Some(ProductId::rofx("MERV - XMEV - SYNBAD - 24hs").unwrap()),
            })
        );

        let generic = r#"{"status":"ERROR","description":"Rate limit exceeded"}"#;
        let generic_frame = parse_inbound_frame(generic).unwrap();
        assert!(matches!(
            generic_frame,
            InboundFrame::Error(ProtocolErrorFrame {
                missing_product: None,
                ..
            })
        ));
    }

    #[test]
    fn routes_md_and_unknown_frames() {
        let md = r#"{
            "type": "Md",
            "timestamp": 1700000000,
            "instrumentId": { "symbol": "SYNA", "marketId": "ROFX" },
            "marketData": { "LA": { "price": 120.5 } }
        }"#;
        assert!(matches!(
            parse_inbound_frame(md).unwrap(),
            InboundFrame::MarketData(_)
        ));

        let hb = r#"{"type":"hb","status":"OK"}"#;
        assert_eq!(
            parse_inbound_frame(hb).unwrap(),
            InboundFrame::Unknown {
                frame_type: Some("hb".to_owned()),
                status: Some("OK".to_owned()),
            }
        );
    }

    #[test]
    fn extracts_missing_product_despite_preamble_word_product_or_extra_colons() {
        assert_eq!(
            parse_missing_product("Unknown product in request: Product SYNA:ROFX don't exist"),
            Some(ProductId::rofx("SYNA").unwrap())
        );
        assert_eq!(
            parse_missing_product("The product was not found: Product SYNA:ROFX don't exist"),
            Some(ProductId::rofx("SYNA").unwrap())
        );
        assert_eq!(
            parse_missing_product("Product FOO:BAR:ROFX don't exist"),
            Some(ProductId::new("FOO:BAR", "ROFX").unwrap())
        );
    }
}
