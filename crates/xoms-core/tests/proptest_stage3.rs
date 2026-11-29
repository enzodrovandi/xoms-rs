//! Deterministic simulation & property-based tests for Stage 3 (caucion, conflation, and Sans-I/O WS engine).

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use proptest::prelude::*;
use rust_decimal::Decimal;
use serde_json::Value;
use xoms_core::caucion::{CaucionCurrency, CaucionSymbol, CaucionTerm};
use xoms_core::clock::{FakeClock, FakeSleeper};
use xoms_core::config::{AuthToken, Credentials, Environment, XomsConfig};
use xoms_core::conflation::Conflator;
use xoms_core::error::{AuthError, WsError};
use xoms_core::protocol::MarketDataMessage;
use xoms_core::rest::{
    AuthManager, HttpFuture, HttpRequest, HttpResponse, HttpTransport, HttpTransportError,
};
use xoms_core::types::{is_index_symbol, ParsedSymbol, ProductId, Settlement};
use xoms_core::ws::{
    BackoffPolicy, FakeWsConnectionScript, FakeWsStep, FakeWsTransport, WsClient, WsCommand,
    WsConfig, WsEngine, WsEvent, WsMessage, WsNotification, WsState, WsTransportError,
};

fn arb_currency() -> impl Strategy<Value = CaucionCurrency> {
    prop_oneof![
        Just(CaucionCurrency::Pesos),
        Just(CaucionCurrency::Dolar),
        Just(CaucionCurrency::Cable),
    ]
}

fn arb_synthetic_product() -> impl Strategy<Value = ProductId> {
    prop_oneof![
        Just("SYNA"),
        Just("SYNB"),
        Just("SYNFUT/MAR26"),
        Just("MERV - XMEV - SYNA - CI"),
        Just("MERV - XMEV - SYNA - 24hs"),
        Just("MERV - XMEV - SYNA - 48hs"),
        Just("MERV - XMEV - PESOS - 1D"),
        Just("MERV - XMEV - DOLAR - 7D"),
        Just("MERV - XMEV - SYNPESOS - 1D"),
        Just("DLR/SPOT"),
        Just("DOLAR/MTR"),
        Just("SYNBAD"),
    ]
    .prop_map(|sym| ProductId::rofx(sym).unwrap())
}

#[derive(Debug, Clone)]
enum DeltaBookOp {
    Omit,
    ExplicitEmpty,
    SetLevel(i64, i64),
}

fn arb_book_op() -> impl Strategy<Value = DeltaBookOp> {
    prop_oneof![
        Just(DeltaBookOp::Omit),
        Just(DeltaBookOp::ExplicitEmpty),
        (1i64..=10_000i64, 1i64..=1_000i64).prop_map(|(p, s)| DeltaBookOp::SetLevel(p, s)),
    ]
}

#[derive(Debug, Clone)]
struct SyntheticDelta {
    symbol: &'static str,
    bid: DeltaBookOp,
    offer: DeltaBookOp,
    last: Option<i64>,
    open: Option<i64>,
    ev: Option<i64>,
}

fn arb_delta_symbol() -> impl Strategy<Value = &'static str> {
    prop_oneof![
        Just("SYNA"),
        Just("MERV - XMEV - SYNA - CI"),
        Just("MERV - XMEV - SYNA - 24hs"),
        Just("MERV - XMEV - PESOS - 1D"),
        Just("MERV - XMEV - PESOS - 7D"),
    ]
}

fn arb_synthetic_delta() -> impl Strategy<Value = SyntheticDelta> {
    (
        arb_delta_symbol(),
        arb_book_op(),
        arb_book_op(),
        proptest::option::of(1i64..=50_000i64),
        proptest::option::of(1i64..=50_000i64),
        proptest::option::of(1i64..=500_000i64),
    )
        .prop_map(|(symbol, bid, offer, last, open, ev)| SyntheticDelta {
            symbol,
            bid,
            offer,
            last,
            open,
            ev,
        })
}

#[derive(Debug, Clone)]
enum SimInput {
    Start,
    Subscribe(Vec<ProductId>),
    AuthOk,
    AuthTransientFail,
    AuthUnauthorized,
    TransportConnected,
    TransportConnectFailUnauthorized,
    TransportConnectFailTransient,
    MdFrame(ProductId, i64),
    MissingProductError(ProductId),
    GenericServerError,
    MalformedFrame,
    Disconnected,
    BackoffElapsed,
    Tick,
    Shutdown,
}

fn arb_sim_input() -> impl Strategy<Value = SimInput> {
    prop_oneof![
        Just(SimInput::Start),
        prop::collection::vec(arb_synthetic_product(), 0..=4).prop_map(SimInput::Subscribe),
        Just(SimInput::AuthOk),
        Just(SimInput::AuthTransientFail),
        Just(SimInput::AuthUnauthorized),
        Just(SimInput::TransportConnected),
        Just(SimInput::TransportConnectFailUnauthorized),
        Just(SimInput::TransportConnectFailTransient),
        (arb_synthetic_product(), 100i64..=50_000i64).prop_map(|(p, px)| SimInput::MdFrame(p, px)),
        arb_synthetic_product().prop_map(SimInput::MissingProductError),
        Just(SimInput::GenericServerError),
        Just(SimInput::MalformedFrame),
        Just(SimInput::Disconnected),
        Just(SimInput::BackoffElapsed),
        Just(SimInput::Tick),
        Just(SimInput::Shutdown),
    ]
}

fn arb_secret_string() -> impl Strategy<Value = String> {
    "[A-Za-z0-9_!@#$%^&*]{8,24}".prop_map(|suffix| format!("sec_{suffix}"))
}

#[derive(Debug, Clone)]
enum ClientScenarioOp {
    Md(usize, i64),
    Poison(&'static str),
    DropTransport,
}

fn arb_client_op() -> impl Strategy<Value = ClientScenarioOp> {
    prop_oneof![
        (0usize..3usize, 100i64..=20_000i64).prop_map(|(idx, px)| ClientScenarioOp::Md(idx, px)),
        Just(ClientScenarioOp::Poison("SYNBAD")),
        Just(ClientScenarioOp::DropTransport),
    ]
}

struct ScriptedAuthHttp {
    responses: Mutex<VecDeque<Result<HttpResponse, HttpTransportError>>>,
}

impl ScriptedAuthHttp {
    fn new(responses: Vec<Result<HttpResponse, HttpTransportError>>) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().collect()),
        }
    }
}

impl HttpTransport for ScriptedAuthHttp {
    fn send<'a>(&'a self, _request: HttpRequest) -> HttpFuture<'a> {
        let next = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| {
                Ok(HttpResponse::new(
                    200,
                    [("X-Auth-Token", "tok-fallback-prop")],
                    Vec::new(),
                ))
            });
        Box::pin(async move { next })
    }
}

fn synthetic_config(user: &str, pass: &str) -> XomsConfig {
    let creds = Credentials::new(user, pass, None).unwrap();
    XomsConfig::new(
        Environment::Remarket,
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    .unwrap()
}

fn assert_valid_smd_json(json: &str, max_batch: usize, pruned: &BTreeSet<ProductId>) {
    let type_pos = json.find(r#""type":"smd""#).expect("smd must contain type");
    let level_pos = json.find(r#""level":"#).expect("smd must contain level");
    let entries_pos = json
        .find(r#""entries":"#)
        .expect("smd must contain entries");
    let products_pos = json
        .find(r#""products":"#)
        .expect("smd must contain products");
    assert!(type_pos < level_pos);
    assert!(level_pos < entries_pos);
    assert!(entries_pos < products_pos);

    let parsed: Value = serde_json::from_str(json).expect("smd must be valid JSON");
    let entries = parsed["entries"].as_array().unwrap();
    let products = parsed["products"].as_array().unwrap();
    assert!(!products.is_empty());
    assert!(products.len() <= max_batch);

    let has_iv = entries.iter().any(|e| e.as_str() == Some("IV"));
    let has_bi = entries.iter().any(|e| e.as_str() == Some("BI"));
    assert_ne!(
        has_iv, has_bi,
        "index and standard entries must stay separated"
    );

    let mut seen = HashSet::new();
    for item in products {
        let sym = item["symbol"].as_str().unwrap();
        let mkt = item["marketId"].as_str().unwrap();
        assert_eq!(mkt, "ROFX");
        assert!(
            seen.insert((sym.to_owned(), mkt.to_owned())),
            "duplicate product in smd batch: {sym}"
        );
        assert_eq!(is_index_symbol(sym), has_iv);
        let pid = ProductId::new(sym, mkt).unwrap();
        assert!(
            !pruned.contains(&pid),
            "pruned product must not be emitted in smd: {pid:?}"
        );

        let pair = format!(r#""symbol":"{sym}","marketId":"{mkt}""#);
        assert!(json.contains(&pair));
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn caucion_roundtrips_valid_terms_and_rejects_invalid_tenors_or_equity_typos(
        currency in arb_currency(),
        days in 1u16..=365u16,
        bad_days in prop_oneof![Just(0u16), 366u16..=1000u16],
    ) {
        let term = CaucionTerm::new(days).unwrap();
        let sym = CaucionSymbol::new(currency, term);
        let wire = sym.wire_symbol();
        let parsed = ParsedSymbol::parse(&wire).unwrap();

        prop_assert_eq!(parsed.caucion(), Some(sym));
        prop_assert_eq!(parsed.settlement(), None);
        let pid = parsed.to_product_id();
        prop_assert_eq!(pid.market_id.as_str(), "ROFX");

        prop_assert!(CaucionTerm::new(bad_days).is_err());
        let bad_wire = format!("MERV - XMEV - {currency} - {bad_days}D");
        prop_assert!(ParsedSymbol::parse(&bad_wire).is_err());
        let t72 = ParsedSymbol::parse("MERV - XMEV - SYNA - 72hs").unwrap();
        prop_assert_eq!(t72.settlement(), None);
        prop_assert_eq!(t72.byma_ticker(), Some("SYNA"));
        prop_assert!(ParsedSymbol::parse("MERV - XMEV - SYNA - BOGUS").is_err());
        prop_assert!(ParsedSymbol::parse("MERV - XMEV - SYNA - 1D").is_err());
        prop_assert!(ParsedSymbol::parse("MERV - XMEV - SYNPESOS - 1D").is_err());
    }

    #[test]
    fn conflator_preserves_fields_across_arbitrary_partial_deltas(
        deltas in prop::collection::vec(arb_synthetic_delta(), 1..=40),
    ) {
        #[derive(Default, Clone)]
        struct ModelState {
            bids: Vec<(Decimal, Decimal)>,
            offers: Vec<(Decimal, Decimal)>,
            last: Option<Decimal>,
            open: Option<Decimal>,
            ev: Option<Decimal>,
            updates: u64,
        }

        let mut conflator = Conflator::new();
        let mut model: BTreeMap<String, ModelState> = BTreeMap::new();

        for (idx, d) in deltas.iter().enumerate() {
            let mut md_fields = Vec::new();
            let entry = model.entry(d.symbol.to_owned()).or_default();
            entry.updates += 1;

            match d.bid {
                DeltaBookOp::Omit => {}
                DeltaBookOp::ExplicitEmpty => {
                    md_fields.push(r#""BI":[]"#.to_owned());
                    entry.bids.clear();
                }
                DeltaBookOp::SetLevel(p, s) => {
                    let px = Decimal::new(p, 2);
                    let sz = Decimal::new(s, 0);
                    md_fields.push(format!(r#""BI":[{{"price":"{px}","size":"{sz}"}}]"#));
                    entry.bids = vec![(px, sz)];
                }
            }
            match d.offer {
                DeltaBookOp::Omit => {}
                DeltaBookOp::ExplicitEmpty => {
                    md_fields.push(r#""OF":[]"#.to_owned());
                    entry.offers.clear();
                }
                DeltaBookOp::SetLevel(p, s) => {
                    let px = Decimal::new(p, 2);
                    let sz = Decimal::new(s, 0);
                    md_fields.push(format!(r#""OF":[{{"price":"{px}","size":"{sz}"}}]"#));
                    entry.offers = vec![(px, sz)];
                }
            }
            if let Some(p) = d.last {
                let px = Decimal::new(p, 2);
                md_fields.push(format!(r#""LA":{{"price":"{px}","size":1}}"#));
                entry.last = Some(px);
            }
            if let Some(p) = d.open {
                let px = Decimal::new(p, 2);
                md_fields.push(format!(r#""OP":"{px}""#));
                entry.open = Some(px);
            }
            if let Some(v) = d.ev {
                let ev = Decimal::new(v, 0);
                md_fields.push(format!(r#""EV":{{"size":"{ev}"}}"#));
                entry.ev = Some(ev);
            }

            let payload = format!(
                r#"{{"type":"Md","timestamp":{},"instrumentId":{{"symbol":"{}","marketId":"ROFX"}},"marketData":{{{}}}}}"#,
                1_700_000_000 + idx as i64,
                d.symbol,
                md_fields.join(",")
            );
            let msg = MarketDataMessage::from_json(&payload).unwrap();
            conflator.ingest(&msg);
        }

        prop_assert_eq!(conflator.len(), model.len());
        let drained = conflator.drain_dirty();
        prop_assert_eq!(drained.len(), model.len());
        prop_assert_eq!(conflator.dirty_count(), 0);
        prop_assert_eq!(conflator.len(), model.len());

        for (sym, expected) in &model {
            let actual = conflator.get_by_symbol(sym).unwrap();
            let actual_bids: Vec<(Decimal, Decimal)> = actual
                .bids
                .iter()
                .map(|l| (l.price, l.size.unwrap()))
                .collect();
            let actual_offers: Vec<(Decimal, Decimal)> = actual
                .offers
                .iter()
                .map(|l| (l.price, l.size.unwrap()))
                .collect();
            prop_assert_eq!(actual_bids, expected.bids.clone());
            prop_assert_eq!(actual_offers, expected.offers.clone());
            prop_assert_eq!(actual.last.as_ref().map(|t| t.price), expected.last);
            prop_assert_eq!(actual.open, expected.open);
            prop_assert_eq!(actual.effective_volume, expected.ev);
            prop_assert_eq!(actual.update_count, expected.updates);
        }

        let byma = conflator.byma_settlements("SYNA");
        prop_assert_eq!(
            byma.get(Settlement::Ci).is_some(),
            model.contains_key("MERV - XMEV - SYNA - CI")
        );
        prop_assert_eq!(
            byma.get(Settlement::T24h).is_some(),
            model.contains_key("MERV - XMEV - SYNA - 24hs")
        );
        prop_assert!(byma.get(Settlement::T48h).is_none());

        let curve = conflator.caucion_curve(CaucionCurrency::Pesos);
        prop_assert_eq!(
            curve.get(CaucionTerm::new(1).unwrap()).is_some(),
            model.contains_key("MERV - XMEV - PESOS - 1D")
        );
        prop_assert_eq!(
            curve.get(CaucionTerm::new(7).unwrap()).is_some(),
            model.contains_key("MERV - XMEV - PESOS - 7D")
        );
    }

    #[test]
    fn sans_io_ws_engine_maintains_global_invariants_across_seeded_simulations(
        seed in any::<u64>(),
        max_batch in 1usize..=4usize,
        steps in prop::collection::vec((0u64..=45u64, arb_sim_input()), 1..=60),
    ) {
        let cfg = WsConfig {
            max_symbols_per_batch: max_batch,
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
            backoff: BackoffPolicy {
                initial_delay: Duration::from_millis(200),
                max_delay: Duration::from_secs(5),
                jitter_ratio_pct: 25,
                max_reconnect_attempts: Some(4),
            },
            jitter_seed: seed,
            ..WsConfig::default()
        };
        let mut engine = WsEngine::new(cfg).unwrap();
        let mut now = Duration::ZERO;
        let mut token_gen = 0u64;

        for (advance_secs, input) in steps {
            now += Duration::from_secs(advance_secs);
            let was_terminal = matches!(engine.state(), WsState::Closed | WsState::Failed(_));
            let was_connected = *engine.state() == WsState::Connected;

            let event = match input {
                SimInput::Start => WsEvent::Start,
                SimInput::Subscribe(prods) => WsEvent::Subscribe(prods),
                SimInput::AuthOk => {
                    token_gen += 1;
                    WsEvent::AuthSucceeded(AuthToken::new(format!("tok-sim-{token_gen}")).unwrap())
                }
                SimInput::AuthTransientFail => WsEvent::AuthFailed(AuthError::RequestFailed),
                SimInput::AuthUnauthorized => WsEvent::AuthFailed(AuthError::Unauthorized),
                SimInput::TransportConnected => WsEvent::Connected,
                SimInput::TransportConnectFailUnauthorized => {
                    WsEvent::ConnectFailed(WsTransportError::Unauthorized)
                }
                SimInput::TransportConnectFailTransient => {
                    WsEvent::ConnectFailed(WsTransportError::Connect)
                }
                SimInput::MdFrame(prod, px) => WsEvent::FrameReceived(format!(
                    r#"{{"type":"Md","timestamp":1700000000,"instrumentId":{{"symbol":"{}","marketId":"{}"}},"marketData":{{"LA":{{"price":{px}}}}}}}"#,
                    prod.symbol, prod.market_id
                )),
                SimInput::MissingProductError(prod) => WsEvent::FrameReceived(format!(
                    r#"{{"status":"ERROR","description":"Product {}:{} don't exist"}}"#,
                    prod.symbol, prod.market_id
                )),
                SimInput::GenericServerError => WsEvent::FrameReceived(
                    r#"{"status":"ERROR","description":"Temporary rate limit"}"#.to_owned(),
                ),
                SimInput::MalformedFrame => WsEvent::FrameReceived("{bad-json".to_owned()),
                SimInput::Disconnected => WsEvent::Disconnected {
                    reason: WsTransportError::Receive,
                },
                SimInput::BackoffElapsed => WsEvent::BackoffElapsed,
                SimInput::Tick => WsEvent::Tick,
                SimInput::Shutdown => WsEvent::Shutdown,
            };

            let is_missing_error = matches!(event, WsEvent::FrameReceived(ref s) if s.contains("don't exist"));
            let out = engine.handle_event(event, now);

            if was_terminal {
                prop_assert!(out.commands.is_empty());
                prop_assert!(out.notifications.is_empty());
                continue;
            }

            if was_connected && is_missing_error {
                prop_assert!(
                    !out.commands.iter().any(|c| matches!(c, WsCommand::CloseConnection)),
                    "missing-product error must never drop the WS connection"
                );
                prop_assert_eq!(engine.state(), &WsState::Connected);
            }

            for cmd in &out.commands {
                if let WsCommand::SendText(json) = cmd {
                    assert_valid_smd_json(json, max_batch, engine.pruned_products());
                }
            }
        }
    }

    #[test]
    fn async_ws_client_simulation_handles_ttl_expiry_pruning_and_conflation(
        ops in prop::collection::vec(arb_client_op(), 1..=18),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        rt.block_on(async move {
            let clock = Arc::new(FakeClock::new(
                "2026-06-01T12:00:00Z".parse::<Timestamp>().unwrap(),
            ));
            let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
            let cfg = synthetic_config("synth-sim-user", "synth-sim-pass!");
            let http = Arc::new(ScriptedAuthHttp::new(
                (1..=32)
                    .map(|i| {
                        Ok(HttpResponse::new(
                            200,
                            [("X-Auth-Token", format!("tok-sim-async-{i}"))],
                            Vec::new(),
                        ))
                    })
                    .collect(),
            ));
            let auth = Arc::new(AuthManager::new(cfg.clone(), http, clock.clone()));

            let symbols = ["SYNA", "SYNB", "DLR/SPOT"];
            let mut conn_steps: Vec<Vec<FakeWsStep>> = vec![Vec::new()];
            let mut expected_prices: BTreeMap<&'static str, Decimal> = BTreeMap::new();
            let mut expected_pruned = false;

            for op in &ops {
                match op {
                    ClientScenarioOp::Md(idx, px) => {
                        let sym = symbols[*idx];
                        let dec = Decimal::new(*px, 1);
                        expected_prices.insert(sym, dec);
                        let frame = format!(
                            r#"{{"type":"Md","timestamp":1700000000,"instrumentId":{{"symbol":"{sym}","marketId":"ROFX"}},"marketData":{{"LA":{{"price":"{dec}"}}}}}}"#
                        );
                        conn_steps
                            .last_mut()
                            .unwrap()
                            .push(FakeWsStep::Message(Ok(Some(WsMessage::Text(frame)))));
                    }
                    ClientScenarioOp::Poison(bad) => {
                        expected_pruned = true;
                        let frame = format!(
                            r#"{{"status":"ERROR","description":"Product {bad}:ROFX don't exist"}}"#
                        );
                        conn_steps
                            .last_mut()
                            .unwrap()
                            .push(FakeWsStep::Message(Ok(Some(WsMessage::Text(frame)))));
                    }
                    ClientScenarioOp::DropTransport => {
                        conn_steps
                            .last_mut()
                            .unwrap()
                            .push(FakeWsStep::Message(Err(WsTransportError::Receive)));
                        conn_steps.push(Vec::new());
                    }
                }
            }

            let expected_conns = conn_steps.len();
            let transport = Arc::new(FakeWsTransport::with_outcomes(
                conn_steps
                    .into_iter()
                    .map(|steps| Ok(FakeWsConnectionScript::new(steps))),
            ));
            // 1800s backoff guarantees 50m (3000s) token TTL expires across >= 2 reconnects.
            let ws_cfg = WsConfig {
                max_symbols_per_batch: 2,
                backoff: BackoffPolicy {
                    initial_delay: Duration::from_secs(1800),
                    max_delay: Duration::from_secs(3600),
                    jitter_ratio_pct: 0,
                    max_reconnect_attempts: Some(64),
                },
                ..WsConfig::default()
            };

            let mut client = WsClient::with_components(
                cfg,
                ws_cfg,
                auth,
                transport.clone(),
                clock,
                sleeper.clone(),
            )
            .unwrap();
            client
                .subscribe_symbols(["SYNA", "SYNB", "SYNBAD", "DLR/SPOT"])
                .await
                .unwrap();
            client.connect().await.unwrap();

            let mut conflator = Conflator::new();
            let mut disconnects_seen = 0usize;
            loop {
                match client.next_event().await {
                    Ok(Some(WsNotification::MarketData(msg))) => {
                        conflator.ingest(&msg);
                    }
                    Ok(Some(WsNotification::Disconnected { .. })) => {
                        disconnects_seen += 1;
                        if disconnects_seen >= expected_conns {
                            client.shutdown().await;
                            break;
                        }
                    }
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }

            let attempts = transport.connect_attempts();
            prop_assert_eq!(attempts.len(), expected_conns);
            let total_sleep: Duration = sleeper.recorded_sleeps().into_iter().sum();
            if total_sleep >= Duration::from_secs(50 * 60) {
                let unique_tokens: HashSet<&str> = attempts
                    .iter()
                    .map(|a| a.token().expose_secret())
                    .collect();
                prop_assert!(
                    unique_tokens.len() >= 2,
                    "50m TTL expiry during backoff must rotate X-Auth-Token"
                );
            }

            for (sym, px) in expected_prices {
                let quote = conflator.get_by_symbol(sym).unwrap();
                prop_assert_eq!(quote.last.as_ref().unwrap().price, px);
            }
            if expected_pruned {
                prop_assert!(client
                    .pruned_products()
                    .contains(&ProductId::rofx("SYNBAD").unwrap()));
            }
            Ok(())
        })?;
    }

    #[test]
    fn ws_types_never_leak_secrets_in_debug_or_errors(
        user in arb_secret_string(),
        pass in arb_secret_string(),
        token_raw in arb_secret_string(),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        rt.block_on(async move {
            let clock = Arc::new(FakeClock::new(
                "2026-06-01T12:00:00Z".parse::<Timestamp>().unwrap(),
            ));
            let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
            let cfg = synthetic_config(&user, &pass);
            let http = Arc::new(ScriptedAuthHttp::new(vec![Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", token_raw.as_str())],
                Vec::new(),
            ))]));
            let auth = Arc::new(AuthManager::new(cfg.clone(), http, clock.clone()));
            let ws_transport = Arc::new(FakeWsTransport::with_outcomes([Ok(
                FakeWsConnectionScript::default(),
            )]));
            let mut client = WsClient::with_components(
                cfg,
                WsConfig::default(),
                auth,
                ws_transport.clone(),
                clock,
                sleeper,
            )
            .unwrap();
            client.connect().await.unwrap();

            let mut engine = WsEngine::new(WsConfig::default()).unwrap();
            engine.handle_event(WsEvent::Start, Duration::ZERO);
            let step = engine.handle_event(
                WsEvent::AuthSucceeded(AuthToken::new(token_raw.clone()).unwrap()),
                Duration::ZERO,
            );
            let attempts = ws_transport.connect_attempts();
            let ws_err = WsError::Auth(AuthError::Unauthorized);
            let tr_err = WsTransportError::Unauthorized;

            let rendered = format!(
                "{client:?} | {engine:?} | {step:?} | {attempts:?} | {ws_err:?} | {ws_err} | {tr_err:?} | {tr_err}"
            );
            for secret in [&user, &pass, &token_raw] {
                assert!(
                    !rendered.contains(secret.as_str()),
                    "secret leaked into debug/error string"
                );
            }
        });
    }
}
