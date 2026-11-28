//! Property-based tests for Stage 1 domain and protocol invariants.

use jiff::Timestamp;
use proptest::prelude::*;
use rust_decimal::Decimal;
use xoms_core::config::{AuthToken, Credentials, Environment, XomsConfig};
use xoms_core::error::ConfigError;
use xoms_core::protocol::{
    parse_epoch_i128, parse_inbound_frame, parse_missing_product, parse_timestamp_str,
    MarketDataMessage, SubscribeMarketData,
};
use xoms_core::types::{
    BymaSettlementQuotes, MdEntry, ParsedSymbol, ProductId, Settlement, INDEX_MD_ENTRIES,
};

fn arb_secret_token() -> impl Strategy<Value = String> {
    "[A-Za-z0-9_!@#$%^&*]{8,24}".prop_map(|suffix| format!("sec_{suffix}"))
}

fn arb_live_subdomain() -> impl Strategy<Value = String> {
    "[a-z]{3,10}".prop_filter("must not contain remarkets", |s| !s.contains("remarkets"))
}

fn arb_synthetic_symbol() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("SYNA".to_owned()),
        Just("SYNB".to_owned()),
        Just("SYNFUT/MAR26".to_owned()),
        Just("MERV - XMEV - SYNA - CI".to_owned()),
        Just("MERV - XMEV - SYNA - 24hs".to_owned()),
        Just("MERV - XMEV - SYNA - 48hs".to_owned()),
        Just("DLR/SPOT".to_owned()),
        Just("DOLAR/MTR".to_owned()),
    ]
}

fn arb_non_index_symbol() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("SYNA".to_owned()),
        Just("SYNFUT/MAR26".to_owned()),
        Just("MERV - XMEV - SYNA - CI".to_owned()),
        Just("MERV - XMEV - SYNA - 24hs".to_owned()),
        Just("MERV - XMEV - SYNA - 48hs".to_owned()),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn config_never_leaks_secrets_in_debug_or_display(
        user in arb_secret_token(),
        pass in arb_secret_token(),
        acct in arb_secret_token(),
        token_raw in arb_secret_token(),
    ) {
        let creds = Credentials::new(user.clone(), pass.clone(), Some(acct.clone())).unwrap();
        let cfg = XomsConfig::new(
            Environment::Remarket,
            "https://api.remarkets.example.test",
            "wss://api.remarkets.example.test/",
            creds.clone(),
        )
        .unwrap();
        let token = AuthToken::new(token_raw.clone()).unwrap();

        let rendered = format!("{cfg:?} | {creds:?} | {creds} | {token:?} | {token}");
        for secret in [&user, &pass, &acct, &token_raw] {
            prop_assert!(!rendered.contains(secret.as_str()));
        }
    }

    #[test]
    fn config_host_guard_blocks_remarkets_path_bypass_for_any_port_and_path(
        sub in arb_live_subdomain(),
        port in 1u16..=65535u16,
        path_seg in "[a-z0-9_-]{0,12}",
    ) {
        let api_url = format!("https://{sub}.broker.example.test:{port}/remarkets/{path_seg}");
        let ws_url = format!("wss://{sub}.broker.example.test:{port}/remarkets/{path_seg}");
        let creds = Credentials::new("synth-user", "synth-pass", None).unwrap();

        let remarket_err = XomsConfig::new(
            Environment::Remarket,
            &api_url,
            &ws_url,
            creds.clone(),
        )
        .unwrap_err();
        prop_assert!(
            matches!(
                remarket_err,
                ConfigError::EnvironmentUrlMismatch {
                    field: "api_url",
                    ..
                }
            ),
            "expected EnvironmentUrlMismatch on api_url, got {remarket_err:?}"
        );

        let live_ok = XomsConfig::new(Environment::Live, &api_url, &ws_url, creds);
        prop_assert!(live_ok.is_ok());
    }

    #[test]
    fn smd_always_preserves_strict_wire_key_order_and_rofx_market_id(
        symbols in prop::collection::vec(arb_synthetic_symbol(), 1..=12),
    ) {
        let frames = SubscribeMarketData::for_symbols(&symbols).unwrap();
        prop_assert!(!frames.is_empty());
        prop_assert!(frames.len() <= 2);

        for frame in &frames {
            let json = frame.to_json().unwrap();
            let type_pos = json.find(r#""type":"smd""#).unwrap();
            let level_pos = json.find(r#""level":"#).unwrap();
            let entries_pos = json.find(r#""entries":"#).unwrap();
            let products_pos = json.find(r#""products":"#).unwrap();
            prop_assert!(type_pos < level_pos);
            prop_assert!(level_pos < entries_pos);
            prop_assert!(entries_pos < products_pos);

            for product in frame.products() {
                prop_assert_eq!(product.market_id.as_str(), "ROFX");
                let pair = format!(r#""symbol":"{}","marketId":"ROFX""#, product.symbol);
                prop_assert!(json.contains(&pair));
            }

            if frame
                .products()
                .iter()
                .any(|p| ParsedSymbol::parse(&p.symbol).unwrap().is_index())
            {
                prop_assert_eq!(frame.entries(), INDEX_MD_ENTRIES);
                prop_assert!(frame.entries().contains(&MdEntry::Iv));
            }
        }
    }

    #[test]
    fn byma_settlements_never_collapse_and_missing_stay_none(
        ci in proptest::option::of(1i64..1_000_000i64),
        t24 in proptest::option::of(1i64..1_000_000i64),
        t48 in proptest::option::of(1i64..1_000_000i64),
    ) {
        let mut quotes = BymaSettlementQuotes::new();
        if let Some(v) = ci {
            quotes.insert(Settlement::Ci, Decimal::new(v, 2));
        }
        if let Some(v) = t24 {
            quotes.insert(Settlement::T24h, Decimal::new(v, 2));
        }
        if let Some(v) = t48 {
            quotes.insert(Settlement::T48h, Decimal::new(v, 2));
        }

        prop_assert_eq!(quotes.ci().copied(), ci.map(|v| Decimal::new(v, 2)));
        prop_assert_eq!(quotes.t24h().copied(), t24.map(|v| Decimal::new(v, 2)));
        prop_assert_eq!(quotes.t48h().copied(), t48.map(|v| Decimal::new(v, 2)));
    }

    #[test]
    fn md_object_and_legacy_entries_are_equivalent_with_exact_decimal(
        bid_m in 1i64..100_000_000i64,
        bid_s in 0u32..=6u32,
        ask_m in 1i64..100_000_000i64,
        ask_s in 0u32..=6u32,
        last_m in 1i64..100_000_000i64,
        last_s in 0u32..=6u32,
        ts_sec in 1_500_000_000i64..2_000_000_000i64,
    ) {
        let bid = Decimal::new(bid_m, bid_s);
        let ask = Decimal::new(ask_m, ask_s);
        let last = Decimal::new(last_m, last_s);

        let obj_json = format!(
            r#"{{
                "type": "Md",
                "timestamp": {ts_sec},
                "instrumentId": {{ "symbol": "SYNA", "marketId": "ROFX" }},
                "marketData": {{
                    "BI": [{{ "price": {bid}, "size": 10 }}],
                    "OF": [{{ "price": {ask}, "size": 5 }}],
                    "LA": {{ "price": "{last}", "size": 2 }}
                }}
            }}"#
        );
        let legacy_json = format!(
            r#"{{
                "type": "Md",
                "timestamp": {ts_sec},
                "instrumentId": {{ "symbol": "SYNA", "marketId": "ROFX" }},
                "marketData": {{
                    "entries": [
                        {{ "type": "BI", "price": {bid}, "size": 10 }},
                        {{ "mdEntryType": "OF", "px": {ask}, "sz": 5 }},
                        {{ "type": "LA", "price": "{last}", "size": 2 }}
                    ]
                }}
            }}"#
        );

        let obj = MarketDataMessage::from_json(&obj_json).unwrap();
        let legacy = MarketDataMessage::from_json(&legacy_json).unwrap();
        prop_assert_eq!(&obj, &legacy);
        prop_assert_eq!(obj.best_bid().unwrap().price, bid);
        prop_assert_eq!(obj.best_offer().unwrap().price, ask);
        prop_assert_eq!(obj.last.unwrap().price, last);
    }

    #[test]
    fn timestamp_epoch_units_agree_across_s_ms_us_ns(
        secs in prop_oneof![
            100_000_000i64..=4_000_000_000i64,
            -2_000_000_000i64..=-100_000_000i64,
        ],
    ) {
        let expected = Timestamp::from_second(secs).unwrap();
        let s = i128::from(secs);
        prop_assert_eq!(parse_epoch_i128(s).unwrap(), expected);
        prop_assert_eq!(parse_epoch_i128(s * 1_000).unwrap(), expected);
        prop_assert_eq!(parse_epoch_i128(s * 1_000_000).unwrap(), expected);
        prop_assert_eq!(parse_epoch_i128(s * 1_000_000_000).unwrap(), expected);
    }

    #[test]
    fn parsers_never_panic_on_arbitrary_utf8_input(input in any::<String>()) {
        let _ = parse_inbound_frame(&input);
        let _ = MarketDataMessage::from_json(&input);
        let _ = ParsedSymbol::parse(&input);
        let _ = parse_timestamp_str(&input);
        let _ = parse_missing_product(&input);
    }

    #[test]
    fn missing_product_parser_handles_arbitrary_preamble_and_byma_symbols(
        preamble in prop_oneof![
            Just("".to_owned()),
            Just("Unknown product in request - ".to_owned()),
            Just("The product was not found - ".to_owned()),
            "[A-Za-z0-9 _-]{0,24}",
        ],
        symbol in arb_non_index_symbol(),
        suffix in prop_oneof![
            Just("don't exist"),
            Just("doesn't exist"),
            Just("does not exist"),
            Just("not found"),
        ],
    ) {
        let desc = format!("{preamble}Product {symbol}:ROFX {suffix}");
        let parsed = parse_missing_product(&desc);
        prop_assert_eq!(parsed, Some(ProductId::rofx(symbol).unwrap()));
    }
}
