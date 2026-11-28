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
- **Market Data only (v0.1)**: Order routing endpoints are intentionally absent in the MVP.

## Supported Versions

Only the latest commit on `main` and the most recent `0.1.x` release are supported while in initial development.
