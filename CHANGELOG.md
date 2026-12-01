# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Coverage-guided `cargo-fuzz` targets (`fuzz_inbound_frame`, `fuzz_symbol`, `fuzz_catalog`) in `fuzz/` with 100% synthetic seeds, `./scripts/fuzz-smoke.sh`, and weekly `.github/workflows/fuzz.yml`.

### Changed
- Unified `.github/workflows/release.yml` version/changelog validation and GitHub Release preparation into a tested `scripts/release_helper.py` CLI.
- Expanded static QA coverage: `ruff` and `mypy --strict` now cover `benchmarks/` and `scripts/release_helper.py`, and `deny.toml` checks all five release wheel targets.

### Fixed
- Fixed GitHub Release channel detection so PEP 440 `.postN` tags stay stable releases, backports do not claim `Latest`, and reruns refresh assets/metadata idempotently.

## [0.2.0] - 2026-11-29

### Added
- **Opt-in journal delivery** ([ADR 0003](docs/adr/0003-journal-delivery-mode.md)): `MarketDataClient.stream(..., delivery=DeliveryMode.journal(capacity))` keeps every `Md` update in arrival order in a bounded journal, with `SessionBoundary` entries on every connect and disconnect. Read it with `wait_journal`, `drain_journal`, or `async for batch in stream.journal()`; size it with `journal_len` and `journal_high_watermark`. Conflated delivery stays the default and is unchanged.
- **Cancel-safe journal reads**: cancelling `wait_journal()` or a `stream.journal()` iteration (including `asyncio.wait_for` timeouts) never loses entries, and a read that loses a race with another reader keeps waiting (up to its `timeout_ms`) instead of returning an empty batch on a live stream.
- **Fail-fast overflow**: when the journal is full the stream closes the socket, emits a `journal_overflow` event, and raises `JournalOverflowError` (a `WsError` with `capacity`, `last_accepted_sequence`, and `product`) after returning every entry accepted before the overflow. No update is dropped silently.
- **New Python value objects**: `DeliveryMode`, `MarketDataEntry`, `MarketDataDelta` (`bids` / `offers` are `None` when omitted and `()` when explicitly cleared), `SessionBoundary`, `JournalIterator`, and the `JournalEntry` type alias.
- **Rust core**: `xoms_core::journal` (`Journal`, `DeliveryMode`, `JournalEntry`, `MarketDataEntry`, `SessionBoundary`), `error::JournalOverflow`, `WsError::JournalOverflow`, and `WsClient::now_utc()`.
- Stage 5 QA: journal unit and property tests, a Sans-I/O reconnect simulation, Python FFI tests, and journal benchmarks.

### Changed
- Each delivery mode rejects the other mode's read methods with `ConfigError` (`drain_dirty`, `wait_dirty`, and `async for` on journal streams; journal methods on conflated streams).

### Fixed
- Cancelling `wait_dirty()` or an `async for batch in stream` step no longer drops the dirty flags of instruments updated just before the cancellation.
- `MarketDataStream` now converts terminal errors into Python exceptions only after releasing its shared state lock, removing a potential GIL/lock ordering deadlock in `wait_dirty` and `subscribe` (reachable after a terminal error while another thread drained events).

## [0.1.3] - 2026-11-29

### Changed & Hardened
- Added `[profile.release]` (`strip = true`, `lto = "thin"`, `codegen-units = 1`, keeping default unwind panics) in `Cargo.toml` to slim production wheels.
- Adopted PEP 639 (`license = "MIT OR Apache-2.0"`, `license-files`) and PEP 735 (`[dependency-groups] dev`) in `pyproject.toml`.
- Hardened `.github/workflows/ci.yml` and `.github/workflows/release.yml`: pinned all GitHub Actions by commit SHA, added `persist-credentials: false`, removed `sccache` from release builds, gated PyPI/TestPyPI publishing on reusable `ci.yml` (`workflow_call`) and tag-vs-version verification (`verify-version`).
- Converted relative `README.md` links to absolute GitHub URLs and replaced GitHub-only `[!IMPORTANT]` alerts with standard Markdown blockquotes for clean PyPI rendering.

## [0.1.2] - 2026-11-29

### Fixed
- **WebSocket cancel-safety (`WsClient`)**: Dropping and re-polling `connect`, `next_event`, `next_event_with_control`, or `subscribe_products` while in `Authenticating`, `Connecting`, or mid-send now recovers cleanly instead of poisoning the engine in an unexpected intermediate state.
- **WebSocket flapping backoff reset (`WsEngine`)**: Removed per-`Md` `reconnect_attempt = 0` reset in `WsEngine::handle_frame_received` so `healthy_session_threshold` in `on_session_ended` is the single authority for resetting reconnect attempts and enforcing `max_reconnect_attempts`.
- **`pyxoms` async panic propagation**: Wrapped spawned Tokio futures, Python conversion callbacks, and the `MarketDataStream` actor loop in zero-`unsafe` `CatchUnwindFuture` / `catch_unwind` guards so Rust panics surface as Python `RuntimeError` instead of hanging `await`.
- **Double conflation removal**: Removed the unused internal `Conflator` from `WsEngine` / `WsClient` so `MarketDataStream` (and Rust callers driving `Conflator` explicitly) conflate each `Md` message only once.
- **Environment guard & TLS error classification**: Matched `"remarkets"` by DNS host label (`host.split('.')`) instead of arbitrary substring, tightened `is_tls_error_chain` against generic `"http handshake"` errors, and enforced `MarketId`/`ProductId` validation inside custom `serde::Deserialize`.
- **Production test-double isolation**: Gated `FakeClock`, `FakeSleeper`, `FakeWsTransport`, and `pyxoms._pyxoms._testing` behind the opt-in Cargo `testing` feature so production wheels exclude test harnesses.

### Added & Improved
- **Hot-path allocations**: Switched `Md`/`InboundFrame`/catalog decoders to borrowed `serde_json::value::RawValue` and `Cow<'_, str>`, removed `Vec` allocation from `ParsedSymbol::parse`, avoided redundant `ProductId` clones in `Conflator::ingest`, and stopped cloning `WsState`/`BTreeSet` per `Md` frame inside `MarketDataStream`.
- **Resilient catalog & bounded REST transport**: Skipped individual malformed catalog rows while tracking `InstrumentCatalog.skipped_count`, added `DEFAULT_MAX_RESPONSE_BODY_BYTES` (`32 MiB`) streaming limit + `HttpResponse::into_body()`, added `WsTransportError::IdleTimeout`, `RestError::ClientBuild`, and `MarketDataStream.dropped_events`.
- **Structured Python exceptions & stream start timeout**: Exposed `status`, `retry_after_secs`, `path`, and `attempts` attributes on `AuthError`/`RestError`/`WsError`, plus optional `timeout_ms` on `MarketDataStream.start(timeout_ms=None)`.
- **PyPI release readiness**: Declared `rust-version = "1.85"` MSRV, enriched `pyproject.toml` metadata, and added `.github/workflows/release.yml` for multi-platform ABI3 wheels + `sdist` via OIDC Trusted Publishing.

## [0.1.1] - 2026-11-29

### Added
- `CaucionCurrency::Cable` (`"CABLE"`, `iso_code == "USD"`) separated from `Dolar` in `caucion` parsing, curves, and `pyxoms`.
- `InstrumentKind::BymaOther` supporting additional recognized BYMA settlement/modality suffixes (`72hs`, `T0`, `T1`, `T2`, `CN`, `PL`) in `ParsedSymbol::parse` while preserving strict `CI`/`24hs`/`48hs` separation in `BymaSettlementQuotes` and rejecting malformed tenors.
- Optional `WsConfig.subscription_entries` in `xoms-core` and `pyxoms` (`tuple[str, ...] | None`) so callers can override standard `smd` entry codes.
- Lossless `InstrumentCatalog::to_json()` (`InstrumentCatalog.to_json()` in Python, releasing the GIL) for disk caching and roundtrip via `InstrumentCatalog.parse_json(...)`.

### Changed
- Extended `STANDARD_MD_ENTRIES` from 8 to 12 codes (`BI, OF, LA, OP, CL, SE, OI, EV, NV, TV, HI, LO`) to match the full set of fields already decoded by `MarketDataMessage` and `Conflator`.
- Improved `ConfigError::InvalidEnvironment` error message to explicitly state accepted formats (`'REMARKET'`, `'LIVE'`, or `'LIVE:<BROKER>'`, e.g. `'LIVE:ECO'`) without relaxing fail-closed environment validation.
- Clarified `Environment` profiles, `v0.1.x` conflated stream scope (`v0.2.0` planned for lossless tick streaming), and FFI hot-path/caching guidance across `README.md`, `README.es.md`, `.env.example`, `llms.txt`, `examples/adapter_pattern.py`, and `skills/xoms-integration/SKILL.md`.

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

[Unreleased]: https://github.com/enzodrovandi/xoms-rs/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/enzodrovandi/xoms-rs/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/enzodrovandi/xoms-rs/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/enzodrovandi/xoms-rs/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/enzodrovandi/xoms-rs/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/enzodrovandi/xoms-rs/releases/tag/v0.1.0
