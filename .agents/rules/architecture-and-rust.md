---
trigger: always_on
---

# Architecture & Rust/PyO3 Standards

## Core (`crates/xoms-core`)
- Keep `#![forbid(unsafe_code)]` enforced in `xoms-core`; never introduce Python dependencies into `xoms-core`.
- Use `Decimal` (`rust_decimal`) for prices, sizes, quantities, and monetary calculations, and integer arithmetic (`DeterministicRng`) for backoff jitter — never `f64`.
- Inject `Clock` and poll-lazy `Sleeper` (`TokioSleeper` / `FakeSleeper`) into state machines and retry/backoff logic (`tokio::select! { biased; }` relies on `FakeSleepFuture` advancing `FakeClock` only when polled); keep tests free of `tokio::time::sleep` (use `oneshot` channels for stalled-socket test tasks).
- Wrap passwords, usernames (if sensitive), and `X-Auth-Token` values in redacted secret wrappers (`secrecy`) that intentionally omit `PartialEq`/`Eq` (so containing `WsEvent`/`WsCommand` enums must not derive them), and enforce range bounds inside custom `serde::Deserialize` on constrained domain newtypes (e.g., `CaucionTerm`).
- Preserve exact JSON field declaration order on outbound `smd` structs (`type` first; `symbol` before `marketId`); never serialize `smd` payloads from unordered `HashMap`s.
- Abstract network I/O behind async traits (`HttpTransport`, `WsTransport`) tested offline via synthetic fakes; keep clients on `rustls` (`https_only(true)` + redirects disabled for HTTP; `wss://`-only + bounded connect timeout + per-process jitter seeding in `WsClient::new` while keeping `WsEngine`/`with_components` deterministic).
- Convert `jiff::Timestamp` to UTC dates via `jiff::tz::Offset::UTC.to_datetime(ts).date()` (no TZDB dependency), and ship each stage with its `docs/adr/0002-testing-and-qa-strategy.md` QA layer (`proptest` with `failure_persistence: None`, Sans-I/O deterministic simulation for stateful engines).

## Bindings (`crates/pyxoms` & `python/pyxoms`)
- Keep FFI boundaries coarse and conflated; release the Python GIL during blocking/async work (`Python::detach` / background Tokio actor with `Python::attach` only on result delivery) and never emit raw un-conflated tick callbacks on hot paths unless explicitly requested.
- Expose immutable (`#[pyclass(frozen)]`) value objects to Python; convert `jiff::Timestamp`/`jiff::civil::Date` via stdlib `datetime` constructors cached in `PyOnceLock` (ABI3-safe, zero `PyDateTime_CAPI` or TZDB dependency) and resolve lazy `asyncio` futures on the event-loop thread via `call_soon_threadsafe` checking `not future.done()` to prevent `InvalidStateError` on `Task.cancel()`.
- Keep `python/pyxoms/_pyxoms.pyi` and `python/pyxoms/__init__.py` strictly synchronized with `crates/pyxoms/src/lib.rs`, passing `mypy --strict`.
