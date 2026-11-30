//! Property-based tests for Stage 5 (opt-in journal delivery mode, ADR 0003).

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::Timestamp;
use proptest::prelude::*;
use rust_decimal::Decimal;
use xoms_core::clock::{FakeClock, FakeSleeper};
use xoms_core::config::{Credentials, Environment, XomsConfig};
use xoms_core::conflation::{ConflatedQuote, Conflator};
use xoms_core::journal::{Journal, JournalEntry, SessionBoundaryKind};
use xoms_core::protocol::MarketDataMessage;
use xoms_core::rest::{AuthManager, HttpFuture, HttpRequest, HttpResponse, HttpTransport};
use xoms_core::types::ProductId;
use xoms_core::ws::{
    BackoffPolicy, FakeWsConnectionScript, FakeWsStep, FakeWsTransport, WsClient, WsConfig,
    WsMessage, WsNotification, WsTransportError,
};

#[derive(Debug, Clone)]
enum BookOp {
    Omit,
    ExplicitEmpty,
    Level(i64, i64),
}

#[derive(Debug, Clone)]
struct SyntheticMd {
    symbol: &'static str,
    bid: BookOp,
    offer: BookOp,
    last: Option<i64>,
    open: Option<i64>,
}

#[derive(Debug, Clone)]
enum Op {
    Md(SyntheticMd),
    Boundary(SessionBoundaryKind),
    Drain(usize),
}

fn arb_book_op() -> impl Strategy<Value = BookOp> {
    prop_oneof![
        Just(BookOp::Omit),
        Just(BookOp::ExplicitEmpty),
        (1i64..=10_000, 1i64..=1_000).prop_map(|(p, s)| BookOp::Level(p, s)),
    ]
}

fn arb_md() -> impl Strategy<Value = SyntheticMd> {
    (
        prop_oneof![
            Just("SYNA"),
            Just("SYNB"),
            Just("MERV - XMEV - SYNA - CI"),
            Just("MERV - XMEV - PESOS - 1D"),
        ],
        arb_book_op(),
        arb_book_op(),
        proptest::option::of(1i64..=50_000),
        proptest::option::of(1i64..=50_000),
    )
        .prop_map(|(symbol, bid, offer, last, open)| SyntheticMd {
            symbol,
            bid,
            offer,
            last,
            open,
        })
}

fn arb_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => arb_md().prop_map(Op::Md),
        1 => prop_oneof![
            Just(SessionBoundaryKind::Connected),
            Just(SessionBoundaryKind::Disconnected),
        ]
        .prop_map(Op::Boundary),
        2 => (1usize..=8).prop_map(Op::Drain),
    ]
}

fn book_json(key: &str, op: &BookOp) -> Option<String> {
    match op {
        BookOp::Omit => None,
        BookOp::ExplicitEmpty => Some(format!(r#""{key}":[]"#)),
        BookOp::Level(p, s) => Some(format!(
            r#""{key}":[{{"price":"{}","size":"{}"}}]"#,
            Decimal::new(*p, 2),
            Decimal::new(*s, 0)
        )),
    }
}

fn to_message(md: &SyntheticMd, idx: usize) -> MarketDataMessage {
    let mut fields: Vec<String> = [book_json("BI", &md.bid), book_json("OF", &md.offer)]
        .into_iter()
        .flatten()
        .collect();
    if let Some(p) = md.last {
        fields.push(format!(
            r#""LA":{{"price":"{}","size":1}}"#,
            Decimal::new(p, 2)
        ));
    }
    if let Some(p) = md.open {
        fields.push(format!(r#""OP":"{}""#, Decimal::new(p, 2)));
    }
    MarketDataMessage::from_json(&format!(
        r#"{{"type":"Md","timestamp":{},"instrumentId":{{"symbol":"{}","marketId":"ROFX"}},"marketData":{{{}}}}}"#,
        1_700_000_000 + idx,
        md.symbol,
        fields.join(",")
    ))
    .unwrap()
}

fn at(idx: usize) -> Timestamp {
    Timestamp::from_second(1_700_000_000 + i64::try_from(idx).unwrap()).unwrap()
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// Expected journal write, in arrival order.
#[derive(Debug, PartialEq, Eq)]
enum Written {
    Md(Box<MarketDataMessage>, Timestamp),
    Boundary(SessionBoundaryKind, Timestamp),
}

fn as_written(entry: &JournalEntry) -> Written {
    match entry {
        JournalEntry::MarketData(entry) => {
            Written::Md(Box::new(entry.delta.clone()), entry.received_at)
        }
        JournalEntry::SessionBoundary(boundary) => Written::Boundary(boundary.kind, boundary.at),
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// Lossless ordering, contiguous sequences, and mode equivalence when capacity is never exceeded.
    #[test]
    fn journal_is_lossless_ordered_and_agrees_with_conflator(
        ops in prop::collection::vec(arb_op(), 0..64)
    ) {
        let mut journal = Journal::new(nz(ops.len().max(1)));
        let mut plain = Conflator::new();
        let mut expected = Vec::new();
        let mut drained = Vec::new();

        for (idx, op) in ops.iter().enumerate() {
            match op {
                Op::Md(md) => {
                    let msg = to_message(md, idx);
                    let merged = journal.ingest(&msg, at(idx)).unwrap().clone();
                    prop_assert_eq!(&merged, plain.ingest(&msg));
                    expected.push(Written::Md(Box::new(msg), at(idx)));
                }
                Op::Boundary(kind) => {
                    journal.mark_session_boundary(at(idx), *kind).unwrap();
                    expected.push(Written::Boundary(*kind, at(idx)));
                }
                Op::Drain(max) => drained.extend(journal.drain(nz(*max))),
            }
        }
        drained.extend(journal.drain(nz(usize::MAX)));

        prop_assert!(journal.is_empty());
        prop_assert_eq!(drained.iter().map(as_written).collect::<Vec<_>>(), expected);

        let sequences: Vec<u64> = drained.iter().map(JournalEntry::sequence).collect();
        let contiguous: Vec<u64> = (1..=u64::try_from(drained.len()).unwrap()).collect();
        prop_assert_eq!(sequences, contiguous);

        // The last journaled state per instrument equals the plain conflator state.
        let mut last_state: BTreeMap<ProductId, ConflatedQuote> = BTreeMap::new();
        for entry in &drained {
            if let JournalEntry::MarketData(entry) = entry {
                last_state.insert(entry.state.instrument.clone(), entry.state.clone());
            }
        }
        prop_assert_eq!(last_state.into_values().collect::<Vec<_>>(), plain.snapshot());
        prop_assert_eq!(journal.conflator().snapshot(), plain.snapshot());
    }

    /// Overflow happens exactly when pending entries would exceed capacity, and is terminal.
    #[test]
    fn journal_overflows_iff_pending_exceeds_capacity(
        capacity in 1usize..=6,
        ops in prop::collection::vec(arb_op(), 0..48)
    ) {
        let mut journal = Journal::new(nz(capacity));
        let mut pending = 0usize;
        let mut accepted = 0u64;
        let mut poisoned = None;

        for (idx, op) in ops.iter().enumerate() {
            let product = match op {
                Op::Md(md) => Some(ProductId::rofx(md.symbol).unwrap()),
                Op::Boundary(_) => None,
                Op::Drain(max) => {
                    let got = journal.drain(nz(*max));
                    prop_assert_eq!(got.len(), (*max).min(pending));
                    pending -= got.len();
                    continue;
                }
            };
            let result = match op {
                Op::Md(md) => journal.ingest(&to_message(md, idx), at(idx)).map(|_| ()),
                Op::Boundary(kind) => journal.mark_session_boundary(at(idx), *kind),
                Op::Drain(_) => unreachable!(),
            };

            match (&poisoned, pending >= capacity) {
                (Some(first), _) => prop_assert_eq!(result.unwrap_err(), Clone::clone(first)),
                (None, true) => {
                    let err = result.unwrap_err();
                    prop_assert_eq!(err.capacity, capacity);
                    prop_assert_eq!(err.last_accepted_sequence, accepted);
                    prop_assert_eq!(&err.product, &product);
                    poisoned = Some(err);
                }
                (None, false) => {
                    prop_assert!(result.is_ok());
                    pending += 1;
                    accepted += 1;
                }
            }
            prop_assert_eq!(journal.len(), pending);
            prop_assert!(journal.high_watermark() <= capacity);
        }
        prop_assert_eq!(journal.overflow(), poisoned.as_ref());
        prop_assert_eq!(journal.sequence(), accepted);
    }
}

/// Synthetic auth endpoint that always issues a fresh token.
struct AlwaysOkAuthHttp {
    issued: Mutex<u32>,
}

impl HttpTransport for AlwaysOkAuthHttp {
    fn send<'a>(&'a self, _request: HttpRequest) -> HttpFuture<'a> {
        let mut issued = self.issued.lock().unwrap();
        *issued += 1;
        let token = format!("tok-stage5-{issued}");
        Box::pin(async move {
            Ok(HttpResponse::new(
                200,
                [("X-Auth-Token", token)],
                Vec::new(),
            ))
        })
    }
}

fn synthetic_config() -> XomsConfig {
    let creds = Credentials::new("synth-stage5-user", "synth-stage5-pass!", None).unwrap();
    XomsConfig::new(
        Environment::Remarket,
        "https://api.remarkets.example.test",
        "wss://api.remarkets.example.test/",
        creds,
    )
    .unwrap()
}

fn md_frame(price_cents: i64, idx: usize) -> String {
    format!(
        r#"{{"type":"Md","timestamp":{},"instrumentId":{{"symbol":"SYNA","marketId":"ROFX"}},"marketData":{{"LA":{{"price":"{}","size":1}}}}}}"#,
        1_700_000_000 + idx,
        Decimal::new(price_cents, 2)
    )
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        cases: 64,
        ..ProptestConfig::default()
    })]

    /// Sans-I/O simulation: a journal consumer on top of `WsClient` brackets every session with
    /// boundaries, keeps every locally received update in order, and stamps entries with the
    /// injected clock.
    #[test]
    fn journal_consumer_brackets_sessions_and_keeps_every_received_update(
        sessions in prop::collection::vec(prop::collection::vec(1i64..=50_000, 0..=5), 1..=4)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async move {
            let clock = Arc::new(FakeClock::new(
                "2026-06-01T12:00:00Z".parse::<Timestamp>().unwrap(),
            ));
            let sleeper = Arc::new(FakeSleeper::new(clock.clone()));
            let http = Arc::new(AlwaysOkAuthHttp { issued: Mutex::new(0) });
            let auth = Arc::new(AuthManager::new(synthetic_config(), http, clock.clone()));

            // Each scripted session delivers its frames and then drops the socket.
            let mut expected: VecDeque<Option<MarketDataMessage>> = VecDeque::new();
            let mut idx = 0usize;
            let scripts: Vec<_> = sessions
                .iter()
                .map(|prices| {
                    expected.push_back(None); // Connected
                    let mut steps = Vec::new();
                    for price in prices {
                        let frame = md_frame(*price, idx);
                        idx += 1;
                        expected.push_back(Some(MarketDataMessage::from_json(&frame).unwrap()));
                        steps.push(FakeWsStep::Message(Ok(Some(WsMessage::Text(frame)))));
                    }
                    steps.push(FakeWsStep::Message(Err(WsTransportError::Receive)));
                    expected.push_back(None); // Disconnected
                    Ok(FakeWsConnectionScript::new(steps))
                })
                .collect();
            let total_sessions = scripts.len();

            let ws_cfg = WsConfig {
                backoff: BackoffPolicy {
                    initial_delay: Duration::from_secs(5),
                    max_delay: Duration::from_secs(5),
                    jitter_ratio_pct: 0,
                    max_reconnect_attempts: Some(16),
                },
                ..WsConfig::default()
            };
            let mut client = WsClient::with_components(
                synthetic_config(),
                ws_cfg,
                auth,
                Arc::new(FakeWsTransport::with_outcomes(scripts)),
                clock.clone(),
                sleeper,
            )
            .unwrap();
            client.subscribe_symbols(["SYNA"]).await.unwrap();
            client.connect().await.unwrap();

            let mut journal = Journal::new(nz(256));
            let mut disconnects = 0usize;
            loop {
                match client.next_event().await {
                    Ok(Some(WsNotification::Connected)) => journal
                        .mark_session_boundary(client.now_utc(), SessionBoundaryKind::Connected)
                        .unwrap(),
                    Ok(Some(WsNotification::Disconnected { .. })) => {
                        journal
                            .mark_session_boundary(
                                client.now_utc(),
                                SessionBoundaryKind::Disconnected,
                            )
                            .unwrap();
                        disconnects += 1;
                        if disconnects == total_sessions {
                            client.shutdown().await;
                            break;
                        }
                    }
                    Ok(Some(WsNotification::MarketData(msg))) => {
                        journal.ingest(&msg, client.now_utc()).unwrap();
                    }
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }

            let entries = journal.drain(nz(usize::MAX));
            prop_assert_eq!(entries.len(), expected.len());
            let mut last_at: Option<Timestamp> = None;
            for (entry, want) in entries.iter().zip(expected.iter()) {
                let stamped = match (entry, want) {
                    (JournalEntry::MarketData(md), Some(msg)) => {
                        prop_assert_eq!(&md.delta, msg);
                        md.received_at
                    }
                    (JournalEntry::SessionBoundary(b), None) => b.at,
                    (got, want) => {
                        return Err(TestCaseError::fail(format!(
                            "unexpected entry {got:?}, wanted {want:?}"
                        )));
                    }
                };
                // Timestamps come from the injected clock and never go backwards.
                if let Some(prev) = last_at {
                    prop_assert!(stamped >= prev);
                }
                last_at = Some(stamped);
            }

            // Boundary kinds alternate Connected/Disconnected, one pair per session.
            let boundaries: Vec<_> = entries
                .iter()
                .filter_map(|e| match e {
                    JournalEntry::SessionBoundary(b) => Some(*b),
                    JournalEntry::MarketData(_) => None,
                })
                .collect();
            let kinds: Vec<SessionBoundaryKind> = boundaries.iter().map(|b| b.kind).collect();
            let want_kinds: Vec<SessionBoundaryKind> = (0..total_sessions)
                .flat_map(|_| [SessionBoundaryKind::Connected, SessionBoundaryKind::Disconnected])
                .collect();
            prop_assert_eq!(kinds, want_kinds);

            // Each reconnect happens after the 5s backoff measured on the injected clock.
            for pair in boundaries.windows(2) {
                if pair[0].kind == SessionBoundaryKind::Disconnected {
                    prop_assert!(pair[1].at.duration_since(pair[0].at) >= jiff::SignedDuration::from_secs(5));
                }
            }
            Ok(())
        })?;
    }
}
