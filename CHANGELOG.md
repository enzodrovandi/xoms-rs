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
