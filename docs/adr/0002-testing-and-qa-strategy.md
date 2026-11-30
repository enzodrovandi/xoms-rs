# ADR 0002: Testing and Quality Assurance Strategy

- **Status**: Accepted
- **Date**: 2026-11-28

## Context

`xoms-rs` (`xoms-core` + `pyxoms`) is an unofficial financial market-data client that spans pure Rust protocol parsing, asynchronous TLS network I/O, WebSocket state management, and Python ABI3 (`>=3.12`) FFI boundaries. It operates under strict legal, precision, and security constraints (see [ADR 0001](0001-mvp-scope-and-stack.md)):

- **Zero real market data or secrets** may ever enter fixtures, logs, or git history.
- **Zero `f64`** in prices, sizes, or monetary quantities (`rust_decimal::Decimal` only).
- **Zero leaked credentials** (`secrecy::SecretString` redacted in `Debug`, `Display`, and errors).
- **No OpenSSL** (`rustls` only, enforced via `deny.toml`).

Example-based unit tests alone cannot adequately verify hostile network inputs, protocol edge cases, or multi-step failure interleavings in a stateful WebSocket engine. At the same time, formal specifications maintained separately from production code (such as TLA+ / TLC models in CI) introduce *spec drift* unless continuously coupled to the implementation.

## Decisions

### 1. Compile-Time & Static CI Baseline (All Stages)

Every stage inherits a non-negotiable static baseline enforced on every commit via `./scripts/ci-local.sh` and GitHub Actions:

- **Rust type-level invariants**: `#![forbid(unsafe_code)]` in `xoms-core`, `Decimal` for monetary/quantity fields, `jiff::Timestamp` for UTC timestamps, `SecretString` for credentials/tokens, and `Settlement` isolation (`CI`, `24hs`, `48hs`) in `BymaSettlementQuotes`.
- **Static & supply-chain checks**: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`, and `cargo deny check`.
- **Python boundary checks**: `ruff check .`, `ruff format --check .`, and `mypy --strict` keeping `python/pyxoms/__init__.py` and `_pyxoms.pyi` synchronized with `crates/pyxoms/src/lib.rs`.

### 2. Deterministic, 100% Synthetic Offline Testing

All CI tests run completely offline with 100% synthetic data:

- Never depend on live broker endpoints, external network access, or wall-clock `tokio::time::sleep` delays in CI.
- Inject `Clock` (`FakeClock`) into retry, TTL, and state-machine logic so time advances deterministically.
- Abstract network I/O behind async traits (`HttpTransport` / `WsTransport` + fake/mock implementations) so protocol and failure edge cases execute deterministically in memory.

### 3. Stage-by-Stage Verification Matrix (Definition of Done)

Each milestone requires its corresponding QA layer before merging into `main`:

1. **Stage 1 — Domain & Protocol (Done)**
   - **Unit tests**: 100% synthetic coverage of environment/URL guards, secret redaction, `smd` field ordering, BYMA settlement preservation, dual `Md` parsing, UTC timestamps, and `status: ERROR` missing-product frames.
   - **Property-based testing (`proptest`)**: Configured in `[dev-dependencies]` (`default-features = false`, `features = ["std"]`, `failure_persistence: None`) in `crates/xoms-core/tests/proptest_stage1.rs` verifying secret redaction, host/port bypass guards, strict `smd` key ordering, BYMA settlement isolation, dual `Md` `Decimal` equivalence, multi-unit epoch timestamp equality, UTF-8 panic freedom, and missing-product preamble round-trips.

2. **Stage 2 — Async REST Client (`auth` 50m TTL + `catalog` over `rustls`) (Done)**
   - **Offline integration tests**: Mock HTTP trait + `FakeClock` verifying proactive token refresh around the 50-minute TTL, `401`/`429`/5xx retry and failure handling, and strict `X-Auth-Token` redaction across headers, logs, and errors.
   - **Property-based testing (`proptest`)**: Token lifecycle state transitions across arbitrary `FakeClock` advancements and synthetic instrument catalog parsing with missing, null, or unexpected fields across ROFEX/BYMA instruments.

3. **Stage 3 — WebSocket Engine (Reconnect, Anti-Batch-Poisoning, Conflation) (Done)**
   - **Sans-I/O architecture**: Structure the WebSocket engine as a pure state machine (`event -> state transition + outbound commands`) decoupled from socket I/O.
   - **Stateful `proptest` / deterministic simulation testing**: Drive the real Rust state machine with `FakeTransport` and `FakeClock` across seeded random sequences of `Connect`, `Disconnect`, mid-batch failures, `Product ... don't exist` poisoning errors, token expiration during reconnect, and conflation bursts—asserting global invariants directly against the implementation.
   - **Rationale vs. TLA+ in CI**: Deterministic simulation over a Sans-I/O Rust core explores thousands of failure interleavings with reproducible seeds directly on production code without the *spec drift* cost of maintaining a separate TLA+ / TLC CI pipeline. A short TLA+ design sketch in `docs/` remains optional prior to Stage 3 if needed to explore protocol invariants on paper, and `loom`/`shuttle` may be added selectively if complex shared-state concurrency is introduced.

4. **Stage 4 — `pyxoms` ABI3 Async/Conflated API & Benchmarks (Done)**
   - **Python FFI tests (`pytest` across Python 3.12 & 3.14)**: Verify GIL release during blocking/async work (`SyntheticGate` and `Conflator.ingest_json_batch`), conflator backpressure, `asyncio.Task.cancel()` safety, Tokio-to-Python panic propagation (`RuntimeError`), structured exception metadata, `start(timeout_ms=...)`, immutable (`frozen`) `Decimal`/`UTC` value objects, anti-batch-poisoning propagation, and strict `.pyi` stub parity (`mypy --strict`) in `tests/test_smoke.py`, `tests/test_types_and_config.py`, and `tests/test_async_client_and_stream.py`.
   - **Test-double feature gating**: Synthetic test doubles (`FakeClock`, `FakeSleeper`, `FakeWsTransport`, and `pyxoms._pyxoms._testing`) live behind the opt-in Cargo `testing` feature so production PyPI wheels never ship test harnesses.
   - **Regression coverage for lifecycle & cancel-safety**: Explicit unit tests guard `WsClient` future cancellation mid-authentication and mid-handshake as well as flapping sessions under `healthy_session_threshold`.
   - **Benchmarks**: `criterion` micro-benchmarks in `crates/xoms-core/benches/market_data_bench.rs` (parsing, `smd` building, catalog decoding, and conflation hot paths) plus Python p99 latency/throughput measurements in `benchmarks/bench_pyxoms.py`.

5. **Stage 5 — Opt-In Journal Delivery (Done)**
   - Defined in [ADR 0003](0003-journal-delivery-mode.md) ("Quality Assurance").
   - **Unit + property tests**: `crates/xoms-core/src/journal.rs` and `crates/xoms-core/tests/proptest_stage5.rs` (lossless ordering, journal/conflator state equivalence, contiguous sequences, overflow if and only if capacity is exceeded).
   - **Sans-I/O simulation**: a journal consumer on `WsClient` + `FakeWsTransport` + `FakeClock` across seeded reconnects (session boundaries bracket every session, timestamps come from the injected clock).
   - **Python FFI tests**: `tests/test_journal_delivery.py` (read semantics, `JournalOverflowError` attributes, mode guards, omitted vs cleared books).
   - **Regression guard**: conflated output must stay identical to the previous release for the same synthetic input; journal benches sit next to the conflation benches.

### 4. Planned & Opt-In Out-of-CI Gates

- **Planned coverage-guided fuzzing (`cargo-fuzz` / `libFuzzer`, nightly, opt-in)**: Future nightly fuzzing targets over untrusted network parsers (`parse_inbound_frame`, `ParsedSymbol::parse`, REST catalog decoders) to complement `proptest` UTF-8 invariance checks (no `fuzz/` targets are currently shipped in `0.1.x`).
- **Manual opt-in reMarkets smoke test (`#[ignore]`)**: Provided via `crates/xoms-core/tests/remarkets_smoke.rs` (`#[ignore]`, enforcing `XOMS_ENV=REMARKET`) and `examples/remarkets_smoke.py`, run manually by maintainers with local `.env` credentials—never run in CI and never logging/committing real quotes or tokens—to catch upstream Primary/xOMS wire-protocol changes early.

## Consequences

- Contributors and AI agents share an explicit per-stage Definition of Done in both code and tests.
- `./scripts/ci-local.sh` remains fast, offline, and deterministic with zero wall-clock sleeps or live broker dependencies.
- High-cost verification (`cargo-fuzz`, manual reMarkets smoke checks) stays isolated from standard PR CI while protecting the `v0.1.0` release boundary.
