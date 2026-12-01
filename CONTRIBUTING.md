# Contributing to `xoms-rs`

Thank you for helping build an open-source, high-reliability Primary / xOMS market data client in Rust and Python.

## Quick Setup

Run the full check suite locally before opening a pull request:

```bash
# Rust checks
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check

# Python checks (testing feature enables synthetic offline _testing module)
uv sync --group dev --no-install-project
uv run --no-sync maturin develop --features testing
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync mypy
uv run --no-sync pytest -q

# Full matrix parity check (committed HEAD in an isolated worktree)
./scripts/ci-local.sh
```

See [ADR 0002](docs/adr/0002-testing-and-qa-strategy.md) for the per-stage testing and QA expectations (`proptest`, offline mocks, Sans-I/O simulation, `cargo-fuzz`, and benchmarks).

## Non-Negotiable Rules

### 1. Strict Synthetic Data Policy (Legal & Security)
- **Never commit or paste real exchange market data, broker catalogs, account identifiers, passwords, or auth tokens** into tests, fixtures, issues, or pull requests.
- Exchanges and brokers restrict redistribution of live/historical market data and catalogs. All fixtures and tests must be 100% synthetic.

### 2. Scope Discipline
- Scope is strictly **Market Data only** until an explicit order-routing ADR. Do not add order routing endpoints (`newSingleOrder`, cancellations, replacements, or order-routing WS frames).
- Keep `xoms-core` free of Python dependencies and keep `rustls` instead of OpenSSL (`openssl-sys` is banned in `deny.toml`).
- Represent prices, sizes, and monetary values with `Decimal` — never `f64`.

### 3. Commit & PR Hygiene
- Use [Conventional Commits](https://www.conventionalcommits.org/) in English (for example: `feat(protocol): ...`, `fix(ws): ...`, `docs(adr): ...`).
- Keep commits atomic: tests and docs ship with the code they verify or document.
- Write all code, comments, ADRs, and PR descriptions in English.

## Licensing

By submitting a pull request or patch, you agree that your contribution is dual-licensed under **MIT OR Apache-2.0** (matching [LICENSE-MIT](LICENSE-MIT) and [LICENSE-APACHE](LICENSE-APACHE)), with no additional terms.
