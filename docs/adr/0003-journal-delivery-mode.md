# ADR 0003: Opt-In Journal Delivery Mode (`v0.2.0`)

- **Status**: Accepted
- **Date**: 2026-11-29

## Context

Primary / xOMS sends a full `Md` snapshot per instrument once and then only the fields that changed. `xoms-rs` handles this in two layers that are currently coupled in the Python bindings:

1. **State reconstruction** — `ConflatedQuote::apply_delta` (`crates/xoms-core/src/conflation.rs`) merges each partial delta into the retained per-instrument state so omitted fields are preserved.
2. **Delivery policy** — the `pyxoms` stream actor ingests every `WsNotification::MarketData` into a `Conflator` (`crates/pyxoms/src/stream.rs`, `apply_notification`), and Python reads it through `drain_dirty()` / `wait_dirty()` / `__anext__`. Between two drains, every new update for an instrument overwrites the previous one, so Python only observes the latest state.

Conflated delivery is the right default for dashboards, pricing screens, and any consumer that only needs "the current book". It keeps the FFI boundary coarse and the GIL cost bounded regardless of tick rate.

It is the wrong policy for consumers that need **every** update in order: backtest recorders, tick-level analytics, and strategies whose signals depend on intermediate book changes or trade prints. Those consumers currently lose intermediate updates silently whenever Python drains slower than the socket delivers.

Native Rust consumers are not affected: `WsClient::next_event()` already yields every notification individually and unconflated. The `Conflator` is an optional core utility that only the `pyxoms` actor wires in.

## Decisions

### 1. Separate state reconstruction from delivery policy

Delta merging (`apply_delta`) is mandatory and identical in every mode. Only the **delivery policy** becomes configurable:

```rust
pub enum DeliveryMode {
    /// Latest merged state per instrument; intermediate updates are coalesced (default).
    Conflated,
    /// Every update is retained in arrival order in a bounded queue.
    Journal { capacity: NonZeroUsize },
}
```

- `Conflated` stays the default, so existing `0.1.x` code behaves identically after upgrading.
- `Journal` has **no default capacity**. The caller must choose one explicitly, because the right bound depends on tick rate and drain cadence, and a silent default would hide that decision.

### 2. Pure, reusable `Journal` in `xoms-core`

A new module `crates/xoms-core/src/journal.rs` holds the journal as a pure, Sans-I/O type with no Tokio, no clock reads, and no Python dependency, following the same pattern as `Conflator`:

- `Journal` **composes** a `Conflator` instead of duplicating merge logic. `snapshot()`, `get()`, `byma_settlements()`, and `caucion_curve()` keep working in journal mode.
- `ingest(&mut self, msg: &MarketDataMessage, received_at: Timestamp) -> Result<&ConflatedQuote, JournalOverflow>` — the caller supplies `received_at` from its injected `Clock`, keeping the type deterministic under test.
- `mark_session_boundary(&mut self, at: Timestamp, kind: SessionBoundaryKind) -> Result<(), JournalOverflow>`
- `drain(&mut self, max_entries: NonZeroUsize) -> Vec<JournalEntry>` — returns entries in arrival order.
- `len()`, `capacity()`, `high_watermark()` for observability.
- `capacity` is a **logical** bound. The internal `VecDeque` is not pre-allocated to `capacity`, so a large bound does not reserve memory up front.

```rust
pub enum JournalEntry {
    MarketData {
        sequence: u64,               // journal sequence (see below)
        received_at: Timestamp,      // local receive time (jiff, UTC)
        delta: MarketDataMessage,    // the update exactly as decoded
        state: ConflatedQuote,       // merged state after applying `delta`
    },
    SessionBoundary {
        sequence: u64,
        at: Timestamp,
        kind: SessionBoundaryKind,   // Connected, Disconnected
    },
}
```

**Sequence semantics**: the journal `sequence` starts at `1` and is contiguous and strictly increasing across **all** entries, including `SessionBoundary`. It intentionally differs from `state.sequence`, which is the `Conflator` counter and only counts `Md` messages.

Rust consumers can use `Journal` directly on top of `WsClient::next_event()` to decouple socket reading from processing.

### 3. Session boundaries are explicit entries

Updates published while the socket is down are lost upstream and cannot be recovered client-side. After a reconnect, Primary resends snapshots that look like normal updates. The journal therefore records a `SessionBoundary` entry for every `WsNotification::Connected` and `WsNotification::Disconnected`, so a backtest or strategy can tell a real market move from a resubscription snapshot and can detect discontinuities.

There is no separate `Reconnected` kind: the WS engine emits `Connected` for both the first connection and every reconnect, and a `Connected` that follows a `Disconnected` **is** a reconnect. The journal mirrors the engine instead of inferring extra state.

### 4. Overflow is fail-fast, terminal, and loud

When an `ingest` or a boundary would exceed `capacity`, the journal does **not** drop data:

1. The journal becomes **poisoned** and rejects every later write.
2. `ingest` or `mark_session_boundary` returns `JournalOverflow { capacity, last_accepted_sequence, product: Option<ProductId> }`. `product` is `None` when the rejected write was a session boundary, which has no instrument.
3. The `pyxoms` actor records it as the stream's fatal error, emits a `journal_overflow` `StreamEvent`, and calls `client.shutdown().await` before leaving its loop, so the transport sends a proper close frame instead of just dropping the `WsClient`. The stream becomes `is_closed`.
4. Entries accepted **before** the overflow stay drainable. The consumer receives everything up to the gap and then gets the error (see the read semantics in Decision 5).

Rationale: a silent gap invalidates a backtest or strategy decision without anyone noticing. A drop-oldest policy with gap markers was considered and rejected for this mode. Consumers that tolerate gaps should use `Conflated`.

New errors:

- Rust: `WsError::JournalOverflow { capacity, last_accepted_sequence, product: Option<ProductId> }`.
- Python: `JournalOverflowError(WsError)` exposing `capacity: int`, `last_accepted_sequence: int`, and `product: ProductId | None` as attributes, and a message that names the capacity and recommends draining faster or increasing it.

### 5. Python API: separate journal surface, explicit configuration

- `MarketDataClient.stream(..., delivery: DeliveryMode | None = None)`, where `DeliveryMode.conflated()` and `DeliveryMode.journal(capacity: int)` are frozen value objects. `capacity < 1` raises `ConfigError`.
- New methods: `drain_journal(max_entries: int = 1024) -> list[JournalEntry]`, `async wait_journal(timeout_ms: int | None = None, max_entries: int = 1024) -> list[JournalEntry]`, and the async iterator `stream.journal(max_entries: int = 1024)` yielding `list[JournalEntry]` batches. `max_entries < 1` raises `ConfigError`.
- New read-only properties `journal_len` and `journal_high_watermark` so users can size `capacity` from real traffic.
- **Each mode only exposes its own read path.** On a journal stream, `drain_dirty()`, `wait_dirty()`, and `__anext__()` raise `ConfigError`. On a conflated stream, the journal methods raise `ConfigError`. Static signatures stay unchanged (`__anext__` still returns `list[ConflatedQuote]` under `mypy --strict`). This prevents a silent misuse: a user who switches to `DeliveryMode.journal(...)` but keeps `async for batch in stream:` would otherwise never drain the journal and hit `JournalOverflowError` later, far from the real mistake. State accessors (`snapshot`, `get_quote`, `byma_settlements`, `caucion_curve`) work in both modes.
- **Journal read semantics**, shared by `drain_journal`, `wait_journal`, and `stream.journal()`:

  | Queue state | Result |
  |---|---|
  | Not empty (even after overflow or close) | Up to `max_entries` entries, in order |
  | Empty + fatal error (including overflow) | Raises it (`JournalOverflowError` / `WsError`) |
  | Empty + clean `close()` | `drain_journal` / `wait_journal` return `[]`; `stream.journal()` raises `StopAsyncIteration` |

  Unlike today's `drain_dirty()`, the synchronous `drain_journal()` **does** surface the fatal error, so an overflow is never missed by a polling consumer.
- **Cancel safety**: no async read drains on the Tokio side (`wait_journal()`, `stream.journal()`, and, for conflated streams, `wait_dirty()` and `async for batch in stream`). Tokio only waits, under a read lock, until data or a terminal state exist; the destructive drain runs on the event loop thread in the same step that returns the batch. A cancelled task or an `asyncio.wait_for` timeout therefore leaves every entry (or dirty flag) for the next read. If another reader takes the data between the wait and the drain, the read waits again instead of returning an empty batch on a live stream, and a `timeout_ms` keeps its original deadline.
- Python types are a tagged union, so `isinstance` / `match` narrow cleanly under `mypy --strict` without optional fields:
  - `MarketDataEntry` (`sequence`, `received_at`, `delta: MarketDataDelta`, `state: ConflatedQuote`)
  - `SessionBoundary` (`sequence`, `at`, `kind: Literal["connected", "disconnected"]`)
  - `type JournalEntry = MarketDataEntry | SessionBoundary`
- `MarketDataDelta` preserves the raw-frame distinction between an omitted book side and an explicit clear: `bids` / `offers` are `tuple[QuoteLevel, ...] | None`, where `None` means omitted in this frame and `()` means explicit `"BI": []` / `"OF": []` (mirroring `has_bids` / `has_offers` in `MarketDataMessage`).
- All new classes are `#[pyclass(frozen)]` value objects using `Decimal` and UTC `datetime`, consistent with `ConflatedQuote`. No standalone Python `Journal` class is exported in `0.2.0`. The journal is only reachable through `MarketDataStream`.
- GIL handling is the same as for conflated delivery: the actor owns the journal off the GIL, Python only attaches to convert one bounded batch, and `max_entries` caps per-call conversion latency. This keeps the FFI boundary coarse: it is **batched without coalescing**, never per-tick callbacks.

### 6. Wiring changes outside the journal

- `WsClient` exposes `now_utc(&self) -> Timestamp` from its injected `Clock`, so the actor stamps `received_at` with the same clock the engine uses (`FakeClock` in tests).
- `pyxoms._testing.create_synthetic_stream` accepts `delivery: DeliveryMode | None = None` so FFI tests can drive journal streams offline.

### 7. Versioning and scope

- Released as **`0.2.0`**: additive, opt-in, default unchanged. A `2.0` is reserved for breaking API changes.
- Market Data only. `0.2.0` adds no order routing (ADR 0001 boundary). The "Market Data only in `0.1.x`" wording in `AGENTS.md`, `crates/xoms-core/src/lib.rs`, `crates/pyxoms/src/lib.rs`, `README.md`, `README.es.md`, and `skills/xoms-integration/SKILL.md` changes to "until an explicit order-routing ADR".
- `README.md`, `README.es.md`, and `skills/xoms-integration/SKILL.md` gain a "Delivery modes" section explaining when to choose each mode, how to size `capacity`, and how `JournalOverflowError` behaves. Their "lossless streaming is planned for `v0.2.0`" notes are replaced by that section.

## Quality Assurance (Stage 5 — Journal Delivery)

This extends the verification matrix in ADR 0002. All checks are offline and 100% synthetic.

1. **Unit tests (`xoms-core`)**: exactly `capacity` entries are accepted and the next one overflows; an overflow caused by a session boundary reports `product: None`; the journal stays poisoned after overflow; entries accepted before overflow drain intact and in order; `drain(max)` respects `max` and preserves order; boundary entries consume capacity and sequence numbers; the first sequence is `1`; `capacity` must be non-zero.
2. **Property-based tests (`proptest`, `failure_persistence: None`)** in `crates/xoms-core/tests/proptest_stage5.rs`:
   - **Lossless ordering**: for arbitrary message sequences and arbitrary drain interleavings that never exceed capacity, the concatenated drained deltas equal the input sequence exactly.
   - **Mode equivalence oracle**: after any sequence, the journal's last `state` per product equals what a plain `Conflator` reports for that product. Both modes must agree on merged state.
   - **Sequence invariant**: sequence numbers are contiguous and strictly increasing across `MarketData` and `SessionBoundary` entries.
   - **Overflow invariant**: overflow happens if and only if the number of pending entries would exceed `capacity`.
3. **Sans-I/O deterministic simulation**: extend the Stage 3 simulation (`FakeTransport` + `FakeClock`) with a journal consumer under seeded disconnect/reconnect sequences. Assert a `SessionBoundary` brackets every reconnect and that no locally received update is missing from the journal.
4. **Python FFI tests (`pytest`, Python 3.12 and 3.14, `testing` feature)**: drive a journal stream through `pyxoms._pyxoms._testing`. Assert `JournalOverflowError` type, attributes (including `product is None` for a boundary overflow), and message; every row of the read-semantics table for `drain_journal`, `wait_journal`, and `stream.journal()`; `is_closed` after overflow; `ConfigError` for journal calls on conflated streams, for dirty reads and `__anext__` on journal streams, and for `capacity < 1` / `max_entries < 1`; `MarketDataDelta.bids` is `None` when omitted and `()` when explicitly cleared; GIL release while waiting; `asyncio.Task.cancel()` safety of `wait_journal`; `.pyi` parity under `mypy --strict`.
5. **Regression guard for the default mode**: the existing conflated test suite runs unchanged, and conflated behavior must be byte-for-byte identical to `v0.1.3` for the same synthetic input.
6. **Benchmarks**: `criterion` cases for `Journal::ingest` and `drain` next to the existing conflation benches, plus `drain_journal` batch-size throughput in `benchmarks/bench_pyxoms.py`. Conflated-mode results are compared against the `v0.1.3` baseline, and any regression must be explained before release.
7. **Fuzzing**: no new untrusted parser is introduced. The ADR 0002 fuzzing plan is unchanged.

## Alternatives Considered

- **Unbounded queue**: rejected, because a slow consumer leads to unbounded memory growth and eventually an OOM crash, the least diagnosable failure.
- **Bounded queue with drop-oldest and gap markers**: rejected as the journal policy, because consumers that need every tick cannot act correctly on a gap. Gap-tolerant consumers are already served by `Conflated`.
- **Backpressure on the socket**: rejected, because pausing reads stalls heartbeats and lets the server-side buffer grow, trading a visible error for hidden lag and disconnects.
- **Per-tick Python callbacks**: rejected, because they cross the GIL on every message and contradict the coarse-FFI rule in `.agents/rules/architecture-and-rust.md`.
- **Changing `__anext__` return type by mode**: rejected, because a configuration-dependent return type breaks static typing under `mypy --strict`.
- **A `Reconnected` boundary kind**: rejected, because the engine does not emit it and deriving it would duplicate connection state the consumer can already infer from `Disconnected` → `Connected`.
- **Skipping dirty-set tracking in journal mode**: deferred. The composed `Conflator` still updates its dirty set, which nothing reads in journal mode. It is only optimized if the Stage 5 benchmarks show a measurable cost.
- **A standalone Python `Journal` class**: deferred until a real offline use case appears.

## Consequences

- Consumers that need every update get it in order, with explicit session boundaries and an explicit, typed failure instead of silent loss.
- The default path, the existing API, and its performance profile stay unchanged.
- The journal keeps the core pure and reusable for Rust consumers, and the Python layer stays a thin wrapper.
- Journal memory grows with `capacity × (delta + merged state)`. The documentation must explain how to size `capacity` from tick rate and drain cadence.
- On acceptance, ADR 0002 gains a "Stage 5 — Journal Delivery" entry pointing to this section.
