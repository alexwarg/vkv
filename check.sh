#!/usr/bin/env bash
# The checks before a commit: formatting, clippy (every warning fails, see [workspace.lints] in
# Cargo.toml and clippy.toml) and the docs. With `--test`, the tests as well.
#
#   ./check.sh          fmt, clippy, docs
#   ./check.sh --test   and the workspace tests
set -euo pipefail
cd "$(dirname "$0")"

step() { echo "== $*" >&2; }

step fmt
cargo fmt --all --check

# Examples are checked without `clippy::large_futures`: they await a node's startup, a large
# future once, and the threshold in clippy.toml is for library and test code.
step "clippy: all features"
cargo clippy --workspace --lib --bins --tests --benches --all-features -- -D warnings
cargo clippy --workspace --examples --all-features -- -D warnings -A clippy::large_futures

step "clippy: vkv without default features (no Raft)"
cargo clippy -p vkv --no-default-features --lib --bins --tests --benches -- -D warnings
cargo clippy -p vkv --no-default-features --examples -- -D warnings -A clippy::large_futures

step docs
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --quiet

if [ "${1:-}" = --test ]; then
  step tests
  cargo test --workspace --all-features
fi

step ok
