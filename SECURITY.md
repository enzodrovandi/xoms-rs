# Security Policy

## Reporting a Vulnerability

Do **not** open a public GitHub issue for security vulnerabilities, credential leaks, or bypasses.

Use [GitHub Security Advisories](../../security/advisories/new) to report issues privately, including:
- Affected crate/package version (`xoms-core` or `pyxoms`).
- Minimal reproduction steps using synthetic payloads only.
- Potential impact (for example, secret exposure in logs, parser panic on malformed input, or environment guard bypass).

## Security & Privacy Guarantees

- **Zero credential leakage**: Passwords and auth tokens (`X-Password`, `X-Auth-Token`) must remain wrapped in secret types and redacted from `Debug` output, logs, and errors.
- **No production market data or credentials in reports**: Never paste real account numbers, tokens, `.env` contents, or exchange market data/catalogs into public issues or pull requests.
- **Market Data only**: Order routing endpoints are intentionally absent until an explicit ADR.

## Supported Versions

Only the latest commit on `main` and the most recent `0.2.x` release receive security fixes.

## Dependency & Supply-Chain Maintenance

- **Automated dependency auditing**: `cargo deny check` (`deny.toml`) validates RustSec advisories, allowed licenses, crate sources, and banned crates (such as `openssl-sys`) on every push/PR in CI and on a weekly schedule via `.github/workflows/security-audit.yml`.
- **Automated dependency updates**: `.github/dependabot.yml` runs weekly grouped updates for `cargo`, `uv`, and SHA-pinned `github-actions` with a 7-day cooldown on routine version updates to mitigate freshly published supply-chain compromises, while security updates open immediately.
- **Downstream Python consumers**: Because `xoms-core` Rust dependencies are compiled into `pyxoms` wheels, security patches in underlying Rust crates are delivered by publishing a new `0.2.x` patch release.
