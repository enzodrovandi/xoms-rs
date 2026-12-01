#!/usr/bin/env bash
# Opt-in coverage-guided fuzzing smoke runner for xoms-core parsers.
#
# Requires Rust nightly + llvm-tools-preview and cargo-fuzz (`cargo install cargo-fuzz --locked`).
# Writes new corpus entries only into gitignored `fuzz/corpus/` while reading tracked `fuzz/seeds/`.
#
# Usage: FUZZ_SECONDS=15 ./scripts/fuzz-smoke.sh
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

FUZZ_SECONDS="${FUZZ_SECONDS:-15}"
if [[ ! "$FUZZ_SECONDS" =~ ^[0-9]+$ ]]; then
    echo "fuzz-smoke: FUZZ_SECONDS must be a non-negative integer, got '$FUZZ_SECONDS'" >&2
    exit 2
fi

repo="$(git rev-parse --show-toplevel)"
cd "$repo"

echo "fuzz-smoke: checking fuzz crate formatting and clippy (+nightly)"
cargo fmt --manifest-path fuzz/Cargo.toml --all -- --check
cargo +nightly clippy --manifest-path fuzz/Cargo.toml --all-targets -- -D warnings

TARGETS=(fuzz_inbound_frame fuzz_symbol fuzz_catalog)
for target in "${TARGETS[@]}"; do
    mkdir -p "fuzz/corpus/$target"
    echo "fuzz-smoke: running $target (${FUZZ_SECONDS}s)"
    cargo +nightly fuzz run "$target" "fuzz/corpus/$target" "fuzz/seeds/$target" -- \
        -max_total_time="$FUZZ_SECONDS" -max_len=16384
done

echo "fuzz-smoke: all targets completed without crashes or timeouts"
