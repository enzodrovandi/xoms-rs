# ADR 0001: MVP Scope, Workspace Split, and Stack Foundations

- **Status**: Accepted
- **Date**: 2026-11-28

## Context

`xoms-rs` aims to provide a modern, high-reliability open-source client compatible with Primary API / xOMS endpoints, usable both natively in Rust and from Python (`>=3.12`). Because Primary / xOMS interacts with regulated financial markets in Argentina, the repository needs clear legal boundaries, deterministic testing without live market data, and portable packaging from day one.

## Decisions

1. **Market Data Only in `v0.1.x` (MVP Scope)**
   - Order-routing endpoints (`newSingleOrder`, cancel/replace, execution reports) are intentionally omitted in `v0.1.x` (`ORDER_ROUTING_ENABLED = false`).
   - Rationale: Minimizes operational risk for early adopters and keeps the MVP focused on reliable market data ingestion, conflation, and protocol correctness.

2. **Two-Crate Cargo Workspace (`xoms-core` + `pyxoms`)**
   - `crates/xoms-core` holds all domain types, configuration guards, protocol codecs, REST/WS logic, and traits with zero Python dependencies and `#![forbid(unsafe_code)]`.
   - `crates/pyxoms` is a thin FFI wrapper exposing ABI3 (`abi3-py312`) Python bindings via PyO3 + `maturin`, allowing a single wheel to target Python 3.12 and 3.14 without requiring host `python3-dev` headers during `cargo test --workspace`.

3. **Financial Precision, Secrets, and TLS Portability**
   - Prices, sizes, and monetary amounts use `rust_decimal` (never `f64`) once protocol types are introduced in Stage 1.
   - Passwords and auth tokens use `secrecy::SecretString` to prevent accidental exposure in `Debug`, logs, or errors.
   - Network transport uses `rustls` rather than OpenSSL (`openssl-sys` is banned in `deny.toml`) for predictable cross-platform builds.

4. **Legal & Data Hygiene**
   - Dual-licensed under `MIT OR Apache-2.0` (standard Rust ecosystem convention, verified via `cargo-deny`).
   - Prominent non-affiliation notice in `README.md` and `README.es.md` (`xOMS` is a commercial product name of Primary S.A.).
   - Strict synthetic-only test data policy: real exchange quotes, catalogs, and credentials are never committed to git.

## Consequences

- Contributors can test the entire Rust domain and protocol offline without Python headers or broker credentials.
- Python consumers get strongly typed `.pyi` stubs and prebuilt ABI3 compatibility across Python `>=3.12`.
- Adding order routing later will require an explicit ADR and major/minor milestone boundary.
