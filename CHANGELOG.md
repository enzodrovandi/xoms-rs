# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-11-29

### Added
- Stage 0 workspace and governance bootstrap (`xoms-core` + `pyxoms` ABI3 Python bindings).
- Dual license (`MIT OR Apache-2.0`), `cargo-deny` policy, `CONTRIBUTING.md`, `SECURITY.md`, and issue/PR templates.
- Local CI runner (`scripts/ci-local.sh`) and GitHub Actions workflow (`.github/workflows/ci.yml`).
- ADR 0001 documenting MVP scope, crate separation, legal guardrails, and stack decisions.
- AI-friendly integration layer (`AGENTS.md`, `llms.txt`, `examples/adapter_pattern.py`, and exportable `skills/xoms-integration/SKILL.md`).
- Stage 1 domain and protocol core in `xoms-core`:
  - Typed `XomsError` (`ConfigError`, `ProtocolError`) and injectable `Clock` (`SystemClock`, `FakeClock` over `jiff::Timestamp`).
  - Guarded `XomsConfig` (`https`/`wss`, host-based `remarkets` mismatch guards, fail-closed `Environment`, redacted `Credentials` and `AuthToken`).
  - Market domain types (`ParsedSymbol`, `BymaSettlementQuotes`, `ProductId`, `MdEntry`) preserving separate BYMA settlements (`CI`, `24hs`, `48hs`).
  - Strict-order `SubscribeMarketData` (`smd`) serializer with `type` first, `symbol` before `marketId` (`"ROFX"`), and automatic standard/index splitting.
  - Dual-format `MarketDataMessage` (`Md`) parser using exact `Decimal` (`RawValue`, zero `f64`), `IV` -> `last` fallback, multi-unit UTC timestamp parser, and `status: ERROR` missing-product extraction.
- Stage 2 async REST client in `xoms-core`:
  - `HttpTransport` abstraction + `ReqwestTransport` (`rustls`, HTTPS-only, no redirects) with redacted `HttpRequest`/`HttpResponse` `Debug` output and typed `AuthError`/`RestError`.
  - `AuthManager` and `TokenCache` (`/auth/getToken`, 50-minute monotonic TTL via `Clock`, single-flight refresh, stale-401 protection).
  - `InstrumentCatalog` parser supporting `/rest/instruments/{all,details}` formats with exact `Decimal` fields, UTC maturity dates, and non-collapsed BYMA settlements.
  - `RestClient` with injectable `Sleeper`/`FakeSleeper`, single `401` refresh retry, bounded `429`/`5xx` backoff, and `/all` -> `/details` fallback.
- Stage 3 BYMA caucion domain, stateful conflation, and Sans-I/O WebSocket engine in `xoms-core`:
  - Shared `Sleeper`/`FakeSleeper`/`TokioSleeper` in `clock`, `ProductId` ordering, deduplicated `SubscribeMarketData::for_products`, single-pass `parse_inbound_frame`, >28-digit `Decimal` rounding fallback, and `HttpTransportError::Tls` classification.
  - `caucion` module (`CaucionCurrency`, `CaucionTerm` `1..=365` days, `CaucionSymbol`, `CaucionCurve<T>`), `InstrumentKind::BymaCaucion`, `InstrumentCatalog::caucion_curve`, and wire/domain decoupling on `MarketDataMessage` (`parsed_symbol: Option<ParsedSymbol>`, `has_bids`, `has_offers`).
  - Stateful field-merging `Conflator` & `ConflatedQuote` preserving books/metrics across partial `Md` deltas, clearing books on explicit `[]`, and exposing `byma_settlements` and `caucion_curve`.
  - Sans-I/O `WsEngine` + async `WsClient` with `WsTransport`/`TungsteniteTransport` (`tokio-tungstenite` + `rustls`), `FakeWsTransport`, zero-`f64` exponential backoff+jitter, anti-batch-poisoning symbol pruning, fail-fast auth 401, WS 401 single refresh, and deterministic simulation `proptest` coverage.
- Stage 4 `pyxoms` ABI3 Python bindings, benchmarks, and opt-in reMarkets smoke checks:
  - Cancel-safe `WsControl` (`Subscribe`, `Shutdown`) and unified `WsClient::drive_next_event` in `xoms-core`.
  - Modular PyO3 (`abi3-py312`) extension (`crates/pyxoms/src/`) exposing redacted exceptions (`XomsError` hierarchy), frozen `Decimal`/UTC domain & config objects (`Credentials`, `XomsConfig`, `WsConfig`, `RetryPolicy`, `ProductId`, `ParsedSymbol`, `CaucionSymbol`, `BymaSettlementQuotes`, `CaucionCurve`, `Instrument`, `InstrumentCatalog`, `ConflatedQuote`, `WsStats`, `StreamEvent`), GIL-releasing `Conflator`, `MarketDataClient`, and background-Tokio `MarketDataStream` with strictly lazy, cancellation-safe `asyncio` coroutines (`_resolve_future` checking `done()` on the event-loop thread).
  - Strict `.pyi` stub parity (`python/pyxoms/_pyxoms.pyi`) passing `mypy --strict` and offline FFI test suite (`pytest` across Python 3.12 & 3.14) covering GIL release, `Task.cancel()`, unawaited coroutine laziness, 5,000-frame conflation bursts, and anti-batch-poisoning.
  - `criterion` micro-benchmarks (`crates/xoms-core/benches/market_data_bench.rs`), Python throughput/latency benchmarks (`benchmarks/bench_pyxoms.py`), and synthetic pure-Python vs `pyxoms` comparison benchmark (`benchmarks/compare_pure_python.py`), plus updated `examples/adapter_pattern.py`.
  - Manual opt-in `REMARKET`-only smoke checks (`crates/xoms-core/tests/remarkets_smoke.rs` `#[ignore]` and `examples/remarkets_smoke.py`) reading local `.env` outside git without logging secrets or real market quotes.

### Security
- Market Data only (`ORDER_ROUTING_ENABLED = false`): order-routing endpoints are intentionally omitted in `v0.1.x`.
- Pure `rustls` TLS (`openssl-sys` banned via `deny.toml`), HTTPS-only REST with redirects disabled, and `wss://`-only WebSockets with bounded connect timeouts.
- Environment host guards isolating `REMARKET` from live endpoints, redacted `SecretString` credentials/tokens, and `#![forbid(unsafe_code)]` across workspace crates.

[Unreleased]: https://github.com/enzodrovandi/xoms-rs/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/enzodrovandi/xoms-rs/releases/tag/v0.1.0
