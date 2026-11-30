# AGENTS.md — xoms-rs

Unofficial Rust (`xoms-core`) + Python (`pyxoms`) Market Data client compatible with Primary API / xOMS endpoints.

## Architecture Map

- `crates/xoms-core/`: Pure Rust core (`#![forbid(unsafe_code)]`). Domain types, config guards, protocol codecs, transport traits, and conflation. No Python dependencies.
- `crates/pyxoms/`: Thin PyO3 (`abi3-py312`) FFI cdylib crate. Releases the GIL for blocking/async operations.
- `python/pyxoms/`: Typed Python package (`py.typed` + `_pyxoms.pyi` stubs).
- `tests/`: Python FFI integration tests (`pytest`).
- `examples/`: Reference host integration patterns (`adapter_pattern.py`).
- `skills/xoms-integration/`: Exportable skill for external consumer projects.
- `docs/adr/`: Architectural Decision Records.

## Hard Rules

1. **Market Data only (until an explicit order-routing ADR)**: Never add order-routing endpoints (`newSingleOrder`, `cancelById`, `replaceById`, or WS order frames).
2. **Zero real market data or secrets**: Never commit, log, or embed real exchange quotes, catalogs, tokens, passwords, or `.env` files. All fixtures must be 100% synthetic.
3. **Financial types & safety**: Never use `f64` for prices, sizes, or monetary amounts (`rust_decimal` / `Decimal` only). Wrap credentials/tokens in secret types redacted in `Debug` and logs.
4. **No OpenSSL**: Keep `openssl-sys` banned (`deny.toml`); use `rustls`.
5. **Local git only**: Never run `git push`, create remote PRs, or add AI attribution (`Co-Authored-By`) to commits.
6. **Language**: All code, comments, ADRs, commits, and docs are written in English (`README.es.md` uses neutral Spanish).

## Commands

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
uv sync --group dev --no-install-project
uv run --no-sync maturin develop --features testing
uv run --no-sync ruff check . && uv run --no-sync ruff format --check . && uv run --no-sync mypy && uv run --no-sync pytest -q
./scripts/ci-local.sh
```

## Rules & Skills

- `.agents/rules/architecture-and-rust.md`: Precision, `Clock`, `SecretString`, `serde` ordering, and PyO3 boundaries.
- `.agents/rules/oss-workflow.md`: Commit hygiene, synthetic data rule, and CI verification gate.
- `docs/adr/0002-testing-and-qa-strategy.md`: Per-stage testing & QA matrix (`proptest`, Sans-I/O simulation, fuzzing, benchmarks).
- `.agents/skills/primary-protocol-quirks/SKILL.md`: Primary/xOMS JSON ordering, dual `Md` parsing, and batch poisoning rules.
- `skills/xoms-integration/SKILL.md`: Exportable integration contract for external consumer repositories.
