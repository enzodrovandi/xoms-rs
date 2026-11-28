---
trigger: always_on
---

# Architecture & Rust/PyO3 Standards

## Core (`crates/xoms-core`)
- Keep `#![forbid(unsafe_code)]` enforced in `xoms-core`; never introduce Python dependencies into `xoms-core`.
- Use `Decimal` (`rust_decimal`) for prices, sizes, quantities, and monetary calculations — never `f64`.
- Inject a `Clock` trait or explicit monotonic timestamps into state machines and retry/TTL logic so tests stay deterministic without `tokio::time::sleep` wall-clock delays.
- Wrap passwords, usernames (if sensitive), and `X-Auth-Token` values in redacted secret wrappers (`secrecy`) so `Debug`, `Display`, `tracing`, and error strings never leak them.
- Preserve exact JSON field declaration order on outbound `smd` structs (`type` first; `symbol` before `marketId`); never serialize `smd` payloads from unordered `HashMap`s.
- Abstract network I/O behind async traits (e.g., `WsTransport`) so every protocol edge case is tested offline with synthetic fake transports.

## Bindings (`crates/pyxoms` & `python/pyxoms`)
- Keep FFI boundaries coarse and conflated; release the Python GIL during blocking/async work and never emit raw un-conflated tick callbacks on hot paths unless explicitly requested.
- Expose immutable (`#[pyclass(frozen)]`) value objects to Python.
- Keep `python/pyxoms/_pyxoms.pyi` and `python/pyxoms/__init__.py` strictly synchronized with `crates/pyxoms/src/lib.rs`, passing `mypy --strict`.
