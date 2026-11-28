---
trigger: always_on
---

# Open-Source Workflow & Safety Rules

- **Local git only**: Never run `git push`, `gh pr create`, or push tags unless the user explicitly asks for that remote action. Never add `Co-Authored-By` or AI attribution lines to commits.
- **English artifacts**: Keep source code, tests, docstrings, comments, ADRs, commit messages, and primary documentation in English. Keep `README.es.md` in neutral/professional Spanish.
- **Strict synthetic data policy**: Never commit, log, or paste real market quotes, exchange catalogs, tokens, passwords, or account IDs anywhere in the repo, tests, or issue/PR text.
- **Conventional Commits**: Format commit titles as `<type>(<scope>): <imperative summary>` (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `ci`, `perf`) with tests and docs accompanying the behavior change.
- **Pre-commit gate**: Run `./scripts/ci-local.sh` (or all Rust + Python checks) and confirm zero warnings or failures before committing or preparing a PR.
