---
name: xoms-integration
description: "Trigger: xoms-rs, pyxoms, primary api, xoms adapter, market data gateway. Wrap xoms-rs or pyxoms behind a consumer adapter."
license: Apache-2.0
metadata:
  author: "enzodrovandi"
  version: "1.0"
---

## Activation Contract

Load this skill when integrating `xoms-rs` (Rust) or `pyxoms` (Python) into a downstream trading, analytics, or monitoring repository.

## Hard Rules

- Never couple domain strategies, risk engines, or UI layers directly to `pyxoms` or `xoms_core` concrete types; wrap them behind a consumer-owned `Protocol` or trait.
- Keep `v0.1.x` strictly **Market Data only**; never expect or wrap order-routing methods until an explicit later release enables them.
- Preserve `Decimal` precision across the boundary; never cast quotes to `float` inside pricing, sizing, or risk logic.
- Test host integration offline using synthetic data and fake adapters; never embed real credentials, `.env` values, or exchange market data in host fixtures.

## Decision Gates

| Consumer Stack | Integration Surface |
|---|---|
| Python async app (`>=3.12`) | Depend on `pyxoms`, import typed symbols from `pyxoms`, and expose your own `Protocol` adapter. |
| Rust async app (`tokio`) | Depend on `xoms-core`, wrap behind a domain gateway trait, and map errors at the adapter boundary. |
| Environment safety | Require explicit opt-in for broker live URLs; keep `REMARKET` isolated from production endpoints. |

## Execution Steps

1. Inspect `llms.txt` in `xoms-rs` for the current implemented public surface vs planned stages.
2. Define a narrow gateway `Protocol` or Rust trait owned by the consuming application.
3. Implement a thin adapter class translating `pyxoms` / `xoms_core` outputs into host domain models (see `examples/adapter_pattern.py`).
4. Verify host type checks (`mypy --strict` / `cargo clippy`) and unit tests with a fake gateway implementation.

## Output Contract

Return:
- Consumer port/trait and adapter file paths.
- Environment guard and secret handling verified.
- Offline test results proving decoupled behavior.

## References

- `llms.txt` — concise machine contract of implemented and planned APIs.
- `examples/adapter_pattern.py` — runnable reference adapter for Python hosts.
- `docs/adr/0001-mvp-scope-and-stack.md` — architecture boundaries and guarantees.
