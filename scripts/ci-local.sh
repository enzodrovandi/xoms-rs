#!/usr/bin/env bash
# Local mirror of .github/workflows/ci.yml for committed refs (default: HEAD).
#
# Runs Rust workspace checks, builds one abi3-py312 wheel via maturin, and
# verifies Python 3.12 and 3.14 in parallel inside an isolated temporary git
# worktree so uncommitted edits and local virtualenvs are untouched.
#
# Usage: ./scripts/ci-local.sh [<commit-ish>]
# Exit code: 0 only when Rust and every Python matrix entry pass.
set -uo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

PYTHONS=(3.12 3.14)
REF="${1:-HEAD}"

repo="$(git rev-parse --show-toplevel)" || exit 2
sha="$(git -C "$repo" rev-parse --verify "$REF^{commit}")" || {
    echo "ci-local: unknown commit '$REF'" >&2
    exit 2
}

work="$(mktemp -d "${TMPDIR:-/tmp}/xoms-rs-ci.XXXXXX")"
cleanup() {
    git -C "$repo" worktree remove --force "$work/src" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

git -C "$repo" worktree add --detach --quiet "$work/src" "$sha" || exit 2

echo "ci-local: ${sha:0:7} · running Rust workspace checks"
if ! (
    cd "$work/src" &&
        cargo fmt --all -- --check &&
        cargo clippy --workspace --all-targets -- -D warnings &&
        cargo clippy --workspace --all-features --all-targets -- -D warnings &&
        cargo test --workspace &&
        RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps &&
        RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps &&
        cargo deny check
); then
    echo "ci-local: Rust checks FAILED (${sha:0:7})"
    exit 1
fi

echo "ci-local: ${sha:0:7} · building production & testing abi3-py312 wheels"
if ! (
    cd "$work/src" &&
        UV_PROJECT_ENVIRONMENT="$work/build-venv" UV_PYTHON=3.14 \
            uv sync --quiet --extra dev --no-install-project &&
        UV_PROJECT_ENVIRONMENT="$work/build-venv" UV_PYTHON=3.14 \
            uv run --no-sync maturin build --release --out "$work/wheels-prod" &&
        uv venv --quiet --python 3.14 "$work/venv-prod" &&
        uv pip install --quiet --python "$work/venv-prod/bin/python" "$work/wheels-prod/"*.whl &&
        "$work/venv-prod/bin/python" -c "import pyxoms; assert pyxoms.order_routing_enabled() is False; assert not hasattr(pyxoms._pyxoms, '_testing')" &&
        UV_PROJECT_ENVIRONMENT="$work/build-venv" UV_PYTHON=3.14 \
            uv run --no-sync maturin build --release --features testing --out "$work/wheels"
) >"$work/log-wheel.txt" 2>&1; then
    echo "ci-local: wheel build FAILED — last lines:"
    tail -n 30 "$work/log-wheel.txt" | sed 's/^/    /'
    exit 1
fi

echo "ci-local: ${sha:0:7} · Python ${PYTHONS[*]} in parallel"

run_matrix_entry() {
    local py="$1"
    cd "$work/src" || return 1
    uv venv --quiet --python "$py" "$work/venv-$py" &&
        uv pip install --quiet --python "$work/venv-$py/bin/python" \
            "$work/wheels/"*.whl pytest ruff mypy &&
        "$work/venv-$py/bin/ruff" check . &&
        "$work/venv-$py/bin/ruff" format --check . &&
        "$work/venv-$py/bin/mypy" --python-executable "$work/venv-$py/bin/python" &&
        "$work/venv-$py/bin/pytest" -q -o cache_dir="$work/pytest-cache-$py" &&
        "$work/venv-$py/bin/python" examples/adapter_pattern.py
}

declare -A pids
start=$SECONDS
for py in "${PYTHONS[@]}"; do
    run_matrix_entry "$py" >"$work/log-$py.txt" 2>&1 &
    pids[$py]=$!
done

failed=0
for py in "${PYTHONS[@]}"; do
    if wait "${pids[$py]}"; then
        echo "  python ($py): ok — $(tail -n 1 "$work/log-$py.txt")"
    else
        failed=1
        echo "  python ($py): FAILED — last lines:"
        tail -n 30 "$work/log-$py.txt" | sed 's/^/    /'
    fi
done

if ((failed)); then
    echo "ci-local: FAILED (${sha:0:7}, $((SECONDS - start)) s)"
    exit 1
fi
echo "ci-local: all matrix entries passed (${sha:0:7}, $((SECONDS - start)) s)"
