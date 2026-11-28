//! Inbound WebSocket frame router and `status: ERROR` missing-product parser.

use serde::{Deserialize, Serialize};

use crate::error::ProtocolError;
use crate::protocol::md::MarketDataMessage;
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
struct FrameHeader {
    #[serde(rename = "type")]
    frame_type: Option<String>,
    status: Option<String>,
    description: Option<String>,
    message: Option<String>,
}

/// Extracts `<SYM>:<MKT>` from Primary missing-product error descriptions.
///
/// Uses `rsplit_once(':')` so BYMA symbols containing spaces or hyphens parse cleanly.
#[must_use]
pub fn parse_missing_product(description: &str) -> Option<ProductId> {
    let lower = description.to_ascii_lowercase();
    let start_prefix = "product ";
    let start = lower.find(start_prefix)? + start_prefix.len();
    let rest_lower = &lower[start..];

    let end = MISSING_PRODUCT_SUFFIXES
        .iter()
        .filter_map(|suffix| rest_lower.find(suffix))
        .min()?;

    let raw_product = description[start..start + end].trim();
    let (symbol, market_id) = raw_product.rsplit_once(':')?;
    ProductId::new(symbol, market_id).ok()
}

/// Parses an inbound JSON WebSocket frame into [`InboundFrame`].
///
/// # Errors
///
/// Returns [`ProtocolError`] if the payload is not valid JSON or an `Md` frame is malformed.
pub fn parse_inbound_frame(payload: &str) -> Result<InboundFrame, ProtocolError> {
    let header: FrameHeader =
        serde_json::from_str(payload).map_err(|err| ProtocolError::InvalidJson(err.to_string()))?;

    let is_error_status = header
        .status
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("ERROR"));
    let is_error_type = header
        .frame_type
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("ERROR"));

    if is_error_status || is_error_type {
        let status = header.status.unwrap_or_else(|| "ERROR".to_owned());
        let description = header.description.or(header.message).unwrap_or_default();
        let missing_product = parse_missing_product(&description);
        return Ok(InboundFrame::Error(ProtocolErrorFrame {
            status,
            description,
            missing_product,
        }));
    }

    if header
        .frame_type
        .as_deref()
        .is_some_and(|t| t.eq_ignore_ascii_case("Md"))
    {
        return MarketDataMessage::from_json(payload)
            .map(Box::new)
            .map(InboundFrame::MarketData);
    }

    Ok(InboundFrame::Unknown {
        frame_type: header.frame_type,
        status: header.status,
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
}
