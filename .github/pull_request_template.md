## Summary

<!-- Describe what this PR changes and why. -->

## Scope & Safety Checklist

- [ ] **No real market data or secrets**: All tests/fixtures are 100% synthetic; no tokens, passwords, accounts, or real exchange catalogs/quotes are included.
- [ ] **Scope respected**: No order routing endpoints added (Market Data only until an explicit ADR).
- [ ] **Rust checks pass**: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo clippy --workspace --all-features --all-targets -- -D warnings`, `cargo test --workspace`, `cargo deny check`.
- [ ] **Python checks pass**: `ruff check .`, `ruff format --check .`, `mypy`, `pytest -q`.
- [ ] **Local CI verified**: `./scripts/ci-local.sh` passed on commit `<!-- SHA -->`.
- [ ] **Docs & stubs updated**: Updated `rustdoc`, `.pyi` stubs, `CHANGELOG.md`, or `docs/adr/` if public behavior or architecture changed.
