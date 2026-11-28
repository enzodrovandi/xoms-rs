//! Strict-order `smd` (Subscribe Market Data) outbound frame serializer.

use serde::Serialize;

use crate::error::ProtocolError;
use crate::types::{MdEntry, ParsedSymbol, ProductId, INDEX_MD_ENTRIES, STANDARD_MD_ENTRIES};

/// Outbound WebSocket `smd` subscription request.
///
/// Field declaration order is protocol-critical for Primary / xOMS servers:
/// `type` MUST appear first, and within `products`, `symbol` MUST precede `marketId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubscribeMarketData {
    #[serde(rename = "type")]
    msg_type: &'static str,
    level: u8,
    entries: Vec<MdEntry>,
    products: Vec<ProductId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    depth: Option<u8>,
}

impl SubscribeMarketData {
    /// Constructs a validated `smd` payload with explicit parameters.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] if `products` or `entries` is empty, `level` is outside
    /// `1..=5`, or `depth` is `Some(0)`.
    pub fn new(
        products: Vec<ProductId>,
        entries: Vec<MdEntry>,
        level: u8,
        depth: Option<u8>,
    ) -> Result<Self, ProtocolError> {
        if products.is_empty() {
            return Err(ProtocolError::EmptySubscription);
        }
        if entries.is_empty() {
            return Err(ProtocolError::InvalidField {
                field: "entries",
                reason: "entries must not be empty".to_owned(),
            });
        }
        if !(1..=5).contains(&level) {
            return Err(ProtocolError::InvalidLevel(level));
        }
        if depth == Some(0) {
            return Err(ProtocolError::InvalidField {
                field: "depth",
                reason: "depth must be greater than zero".to_owned(),
            });
        }
        Ok(Self {
            msg_type: "smd",
            level,
            entries,
            products,
            depth,
        })
    }

    /// Builds a level-1, depth-1 subscription using [`STANDARD_MD_ENTRIES`].
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] if `symbols` is empty or contains an invalid symbol.
    pub fn standard<I, S>(symbols: I) -> Result<Self, ProtocolError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let products = parse_products(symbols)?;
        Self::new(products, STANDARD_MD_ENTRIES.to_vec(), 1, Some(1))
    }

    /// Builds a level-1, depth-1 subscription using [`INDEX_MD_ENTRIES`] (includes `IV`).
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] if `symbols` is empty or contains an invalid symbol.
    pub fn index<I, S>(symbols: I) -> Result<Self, ProtocolError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let products = parse_products(symbols)?;
        Self::new(products, INDEX_MD_ENTRIES.to_vec(), 1, Some(1))
    }

    /// Splits mixed symbols into standard and index subscriptions automatically.
    ///
    /// Preserves input order inside each group and emits up to two frames: standard
    /// symbols first (if any), followed by index symbols (if any).
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError`] if `symbols` yields no instruments or contains an invalid symbol.
    pub fn for_symbols<I, S>(symbols: I) -> Result<Vec<Self>, ProtocolError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut standard_products = Vec::new();
        let mut index_products = Vec::new();

        for sym in symbols {
            let parsed = ParsedSymbol::parse(sym.as_ref())?;
            if parsed.is_index() {
                index_products.push(parsed.to_product_id());
            } else {
                standard_products.push(parsed.to_product_id());
            }
        }

        if standard_products.is_empty() && index_products.is_empty() {
            return Err(ProtocolError::EmptySubscription);
        }

        let mut frames = Vec::with_capacity(2);
        if !standard_products.is_empty() {
            frames.push(Self::new(
                standard_products,
                STANDARD_MD_ENTRIES.to_vec(),
                1,
                Some(1),
            )?);
        }
        if !index_products.is_empty() {
            frames.push(Self::new(
                index_products,
                INDEX_MD_ENTRIES.to_vec(),
                1,
                Some(1),
            )?);
        }
        Ok(frames)
    }

    /// Returns the requested market data level (`1..=5`).
    #[must_use]
    pub fn level(&self) -> u8 {
        self.level
    }

    /// Returns the subscribed [`MdEntry`] fields.
    #[must_use]
    pub fn entries(&self) -> &[MdEntry] {
        &self.entries
    }

    /// Returns the subscribed [`ProductId`] list.
    #[must_use]
    pub fn products(&self) -> &[ProductId] {
        &self.products
    }

    /// Returns the optional order-book depth.
    #[must_use]
    pub fn depth(&self) -> Option<u8> {
        self.depth
    }

    /// Serializes this `smd` message to compact JSON preserving exact field order.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidJson`] if serialization fails.
    pub fn to_json(&self) -> Result<String, ProtocolError> {
        serde_json::to_string(self).map_err(|err| ProtocolError::InvalidJson(err.to_string()))
    }
}

fn parse_products<I, S>(symbols: I) -> Result<Vec<ProductId>, ProtocolError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    symbols
        .into_iter()
        .map(|s| Ok(ParsedSymbol::parse(s.as_ref())?.to_product_id()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smd_serializes_with_strict_field_order_and_rofx_for_byma() {
        let frame = SubscribeMarketData::standard(["MERV - XMEV - SYNA - 24hs"]).unwrap();
        let json = frame.to_json().unwrap();

        assert_eq!(
            json,
            r#"{"type":"smd","level":1,"entries":["BI","OF","LA","OP","CL","SE","OI","EV"],"products":[{"symbol":"MERV - XMEV - SYNA - 24hs","marketId":"ROFX"}],"depth":1}"#
        );

        let type_pos = json.find(r#""type":"smd""#).unwrap();
        let level_pos = json.find(r#""level":1"#).unwrap();
        let symbol_pos = json.find(r#""symbol":"#).unwrap();
        let market_pos = json.find(r#""marketId":"ROFX""#).unwrap();
        assert!(type_pos < level_pos);
        assert!(symbol_pos < market_pos);
    }

    #[test]
    fn for_symbols_splits_standard_and_index_subscriptions() {
        let frames = SubscribeMarketData::for_symbols([
            "SYNFUT/MAR26",
            "DLR/SPOT",
            "MERV - XMEV - SYNA - 24hs",
            "DOLAR/MTR",
        ])
        .unwrap();

        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].entries(), STANDARD_MD_ENTRIES);
        assert_eq!(
            frames[0]
                .products()
                .iter()
                .map(|p| p.symbol.as_str())
                .collect::<Vec<_>>(),
            vec!["SYNFUT/MAR26", "MERV - XMEV - SYNA - 24hs"]
        );

        assert_eq!(frames[1].entries(), INDEX_MD_ENTRIES);
        assert!(frames[1].entries().contains(&MdEntry::Iv));
        assert_eq!(
            frames[1]
                .products()
                .iter()
                .map(|p| p.symbol.as_str())
                .collect::<Vec<_>>(),
            vec!["DLR/SPOT", "DOLAR/MTR"]
        );
    }

    #[test]
    fn smd_rejects_empty_or_out_of_range_inputs() {
        assert_eq!(
            SubscribeMarketData::standard::<[&str; 0], &str>([]).unwrap_err(),
            ProtocolError::EmptySubscription
        );
        assert_eq!(
            SubscribeMarketData::new(vec![ProductId::rofx("SYNA").unwrap()], vec![], 1, Some(1),)
                .unwrap_err(),
            ProtocolError::InvalidField {
                field: "entries",
                reason: "entries must not be empty".to_owned(),
            }
        );
        assert_eq!(
            SubscribeMarketData::new(
                vec![ProductId::rofx("SYNA").unwrap()],
                STANDARD_MD_ENTRIES.to_vec(),
                0,
                Some(1),
            )
            .unwrap_err(),
            ProtocolError::InvalidLevel(0)
        );
        assert_eq!(
            SubscribeMarketData::new(
                vec![ProductId::rofx("SYNA").unwrap()],
                STANDARD_MD_ENTRIES.to_vec(),
                6,
                Some(1),
            )
            .unwrap_err(),
            ProtocolError::InvalidLevel(6)
        );
        assert!(matches!(
            SubscribeMarketData::new(
                vec![ProductId::rofx("SYNA").unwrap()],
                STANDARD_MD_ENTRIES.to_vec(),
                1,
                Some(0),
            ),
            Err(ProtocolError::InvalidField { field: "depth", .. })
        ));
    }
}
