# xoms-rs

An unofficial, high-reliability market data client compatible with Primary API / xOMS endpoints, built with a pure Rust core (`xoms-core`) and ABI3 Python bindings (`pyxoms`).

> [!IMPORTANT]
> **Legal & Non-Affiliation Notice**: `xoms-rs` and `pyxoms` are independent open-source software projects with **no affiliation, endorsement, or sponsorship** from Primary S.A., A3 Mercados (Matba Rofex), or BYMA.
>
> - **Market Data Only (`0.1.x`)**: Order routing is intentionally omitted in the MVP.
> - **Bring Your Own Credentials**: Users are solely responsible for complying with their broker/ALyC terms, exchange market data licensing, and Primary homologation requirements.
> - **Zero Real Market Data**: This repository strictly forbids committing or pasting real exchange quotes, catalogs, tokens, or account numbers.

## Quick Path

Prerequisites: Rust stable (`rustfmt`, `clippy`), `cargo-deny`, and `uv` (Python >= 3.12).

```bash
# 1. Verify the Rust workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo deny check

# 2. Build the local Python extension and run Python checks
uv sync --extra dev
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest -q
uv run python examples/adapter_pattern.py

# 3. Run offline synthetic benchmarks
cargo bench -p xoms-core --bench market_data_bench -- --warm-up-time 0.2 --measurement-time 0.5
uv run python benchmarks/bench_pyxoms.py
uv run python benchmarks/compare_pure_python.py

# 4. Mirror CI locally across Rust + Python 3.12 & 3.14 (committed HEAD)
./scripts/ci-local.sh

# 5. Optional manual reMarkets smoke check (outside CI; requires local .env with XOMS_ENV=REMARKET)
cargo test -p xoms-core --test remarkets_smoke -- --ignored --nocapture
uv run python examples/remarkets_smoke.py
```

## Architecture

| Component | Role | Stack |
|---|---|---|
| `crates/xoms-core` | Pure Rust domain types, config guards, protocol codecs, and transport traits | Rust (`rustls`, `#![forbid(unsafe_code)]`) |
| `crates/pyxoms` | Thin PyO3 ABI3 (`>=3.12`) FFI layer releasing the GIL | Rust (`pyo3`) + `maturin` |
| `python/pyxoms` | Typed Python package with PEP 561 `.pyi` stubs | Python >= 3.12 |

See [ADR 0001](docs/adr/0001-mvp-scope-and-stack.md) for the rationale behind the workspace split, TLS backend, and financial precision choices.

### Environment Profiles & Stream Scope

- **Fail-closed `Environment` profiles**: `XomsConfig` / `XOMS_ENV` accepts only `"REMARKET"`, `"LIVE"`, or `"LIVE:<BROKER>"` (e.g. `"LIVE:ECO"`). Unprefixed broker names (such as `"ECO"`) are rejected so mistyped configs never route silently to live endpoints.
- **Conflated stream (`0.1.x`)**: `Conflator` and `MarketDataStream` conflate deltas per instrument in Rust outside the Python GIL for low jitter and heap pressure; lossless tick-by-tick streaming (`MarketDataMessage`) is planned for `v0.2.0`.

## Roadmap

- **Stage 0 (Done)**: OSS governance, dual license, `cargo-deny`, CI parity (`scripts/ci-local.sh`), workspace skeleton, and AI integration layer.
- **Stage 1 (Done)**: Domain & protocol (`config` environment guards, `SecretString`, `Clock`, `BymaSettlementQuotes`, strict `smd` field ordering, dual `Md` parser with `rust_decimal` and `jiff::Timestamp`, and `status: ERROR` missing-product parser).
- **Stage 2 (Done)**: Async REST client (`auth` `/auth/getToken` with 50m monotonic TTL, `ReqwestTransport` over `rustls`, `InstrumentCatalog`, and `RestClient` with 401 refresh and bounded retries).
- **Stage 3 (Done)**: Sans-I/O WebSocket engine (`WsEngine` / `WsClient`), `WsTransport` + `TungsteniteTransport` (`rustls`) / `FakeWsTransport`, zero-`f64` backoff+jitter, `caucion` term-curve domain, stateful field-merging `Conflator`, and anti-batch-poisoning isolation.
- **Stage 4 (Done)**: Full `pyxoms` ABI3 async/conflated Python API (`MarketDataClient`, background-Tokio `MarketDataStream`, frozen `Decimal`/`UTC` domain objects, lazy cancel-safe `asyncio` bridge) + `criterion` and Python latency/throughput benchmarks.

## AI-Friendly Integration

If you are using an AI coding agent to integrate `xoms-rs` or `pyxoms` into another repository:

- Read [llms.txt](llms.txt) for a concise machine-oriented contract of public APIs and invariants.
- Copy [skills/xoms-integration/SKILL.md](skills/xoms-integration/SKILL.md) into your host repo's `.agents/skills/` directory.
- Follow [examples/adapter_pattern.py](examples/adapter_pattern.py) to wrap `pyxoms` behind your own port/protocol.
- For contributors working inside this repo, read [AGENTS.md](AGENTS.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Dual-licensed under **MIT OR Apache-2.0** ([LICENSE-MIT](LICENSE-MIT), [LICENSE-APACHE](LICENSE-APACHE)).

*Documentación en español disponible en [README.es.md](README.es.md).*
