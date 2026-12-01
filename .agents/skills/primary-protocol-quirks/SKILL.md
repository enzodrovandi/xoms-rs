---
name: primary-protocol-quirks
description: "Trigger: primary, xoms, smd, md, catalog, ws, symbol parsing. Enforce Primary/xOMS API protocol invariants in xoms-rs."
license: Apache-2.0
metadata:
  author: "enzodrovandi"
  version: "1.0"
---

## Activation Contract

Load this skill before implementing or modifying Primary/xOMS authentication, catalog normalization, symbol parsing, `smd` subscription builders, `Md` message parsers, or WebSocket batch management in `crates/xoms-core`.

## Hard Rules

- Serialize `smd` outbound messages from typed structs in exact field order (`type` first; `symbol` before `marketId`); never serialize `smd` payloads from unordered maps.
- Always set `marketId` to `"ROFX"`, including for BYMA instruments (`MERV - XMEV - ...`).
- Never collapse BYMA settlements (`CI`, `24hs`, `48hs`) into one book; preserve missing settlements as `None`.
- Never use `f64` for prices, sizes, or index values; parse into `Decimal`.
- Never log `X-Password`, `X-Auth-Token`, response headers, or auth error bodies.
- Disable HTTP redirects on authenticated REST clients and preserve base URL path prefixes when joining REST paths (avoid `Url::join("/...")` stripping prefixes like `/v1`).

## Decision Gates

| Scenario | Required Behavior |
|---|---|
| `Md` message payload format | Support both current object format (`BI`/`OF`/`LA`) and legacy `marketData.entries[]`; track `has_bids`/`has_offers` so conflation retains omitted books and clears only on explicit `[]`. |
| BYMA cauciones (`PESOS`/`DOLAR`/`CABLE`) & `BymaOther` | Classify `MERV - XMEV - <PESOS\|DOLAR\|CABLE> - <1..=365>D` into `InstrumentKind::BymaCaucion` (`caucion::CaucionSymbol`); classify recognized non-core BYMA suffixes (`72hs`, `T0`, `T1`, `T2`, `CN`, `PL`) into `InstrumentKind::BymaOther` without collapsing `CI`/`24hs`/`48hs`; keep other non-standard `MERV` rows as `parsed_symbol: None` so wire `Md`/`smd` never breaks. |
| Index symbols (`DLR/SPOT`, `DOLAR/MTR`) | Subscribe `INDEX_MD_ENTRIES` (includes `IV`); fall back `last` to `IV` when `LA` is absent. |
| `status: ERROR` missing product | Deduplicate `smd` products preserving order; parse `<SYM>:<MKT>`, prune ONLY if present in `requested_set` (route unrequested symbols to `ServerError`), resend remaining batch symbols without dropping WS, and clear stale queued outbound frames if a socket write fails. |
| `WS auth & reconnect` | Fail fast on REST `AuthError::Unauthorized` (never backoff-loop invalid credentials); on WS HTTP `401` (`WsTransportError::Unauthorized`), perform a single `invalidate_if_matches` + refresh before backoff; apply bounded WS connect timeouts (`DEFAULT_WS_CONNECT_TIMEOUT`). |
| `timestamp` field type | Parse ISO-8601 strings and numeric epochs in seconds, ms, us, or ns into UTC. |
| Environment vs URL mismatch | Abort `REMARKET` when URLs lack a `remarkets` DNS host label; abort broker live profiles when URLs contain a `remarkets` DNS host label. |
| `REST /auth/getToken` refresh | Cache `X-Auth-Token` for 50m on monotonic `Clock` behind an async mutex (single-flight); on `401` use `invalidate_if_matches` so stale `401`s never wipe a freshly rotated token. |
| `REST catalog` (`/all`, `/details`) | Accept top-level arrays or `instruments`/`data`/`securities` envelopes; reject `status: "ERROR"`; skip `null`/blank/malformed rows resiliently (tracking `skipped_count`); decode numeric fields via `RawValue` -> `Decimal` (treating `""` as `None`); keep `Instrument.parsed: Option<ParsedSymbol>` so unrecognized `MERV` rows do not fail the catalog. |
| `REST 429 / 5xx` retries | Use bounded retries with an injectable `Sleeper` (`FakeSleeper` advancing `FakeClock` in tests) and re-check `AuthManager::get_token()` before each retry in case the 50m TTL expired during backoff. |

## Execution Steps

1. Model each protocol frame as a strongly typed `serde` struct in `crates/xoms-core`.
2. Write deterministic unit tests using synthetic JSON fixtures covering valid, null, empty, and error frames.
3. Verify subscription batch splitting isolates unlisted symbols and handles `Product ... don't exist` pruning via `WsTransport` fakes.

## Output Contract

Report:
- Protocol invariants enforced or updated.
- Synthetic test cases verified via `cargo test --workspace`.
- Any impact on `docs/adr/` or `python/pyxoms/_pyxoms.pyi`.

## References

- `docs/adr/0001-mvp-scope-and-stack.md` — MVP boundaries and core stack decisions.
- `docs/adr/0002-testing-and-qa-strategy.md` — per-stage QA matrix (`proptest`, Sans-I/O simulation, fuzzing, benchmarks).
- `AGENTS.md` — repository rules and verification commands.
