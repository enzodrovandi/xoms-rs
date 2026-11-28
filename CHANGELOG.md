# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Stage 0 workspace and governance bootstrap (`xoms-core` + `pyxoms` ABI3 Python bindings).
- Dual license (`MIT OR Apache-2.0`), `cargo-deny` policy, `CONTRIBUTING.md`, `SECURITY.md`, and issue/PR templates.
- Local CI runner (`scripts/ci-local.sh`) and GitHub Actions workflow (`.github/workflows/ci.yml`).
- ADR 0001 documenting MVP scope, crate separation, legal guardrails, and stack decisions.
- AI-friendly integration layer (`AGENTS.md`, `llms.txt`, `examples/adapter_pattern.py`, and exportable `skills/xoms-integration/SKILL.md`).
- Stage 1 domain and protocol core in `xoms-core`:
  - Typed `XomsError` (`ConfigError`, `ProtocolError`) and injectable `Clock` (`SystemClock`, `FakeClock` over `jiff::Timestamp`).
  - Guarded `XomsConfig` (`https`/`wss`, host-based `remarkets` mismatch guards, fail-closed `Environment`, redacted `Credentials` and `AuthToken`).
  - Market domain types (`ParsedSymbol`, `BymaSettlementQuotes`, `ProductId`, `MdEntry`) preserving separate BYMA settlements (`CI`, `24hs`, `48hs`).
  - Strict-order `SubscribeMarketData` (`smd`) serializer with `type` first, `symbol` before `marketId` (`"ROFX"`), and automatic standard/index splitting.
  - Dual-format `MarketDataMessage` (`Md`) parser using exact `Decimal` (`RawValue`, zero `f64`), `IV` -> `last` fallback, multi-unit UTC timestamp parser, and `status: ERROR` missing-product extraction.
- Stage 2 async REST client in `xoms-core`:
  - `HttpTransport` abstraction + `ReqwestTransport` (`rustls`, HTTPS-only, no redirects) with redacted `HttpRequest`/`HttpResponse` `Debug` output and typed `AuthError`/`RestError`.
  - `AuthManager` and `TokenCache` (`/auth/getToken`, 50-minute monotonic TTL via `Clock`, single-flight refresh, stale-401 protection).
  - `InstrumentCatalog` parser supporting `/rest/instruments/{all,details}` formats with exact `Decimal` fields, UTC maturity dates, and non-collapsed BYMA settlements.
  - `RestClient` with injectable `Sleeper`/`FakeSleeper`, single `401` refresh retry, bounded `429`/`5xx` backoff, and `/all` -> `/details` fallback.
