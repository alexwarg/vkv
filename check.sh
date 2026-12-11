#!/usr/bin/env bash
# The checks before a commit: formatting, clippy (every warning fails, see [workspace.lints] in
# Cargo.toml and clippy.toml) and the docs. With `--test`, the tests as well; with `--miri`, the
# tests of the unsafe code under Miri (needs a nightly toolchain with the miri component).
#
#   ./check.sh                 fmt, clippy, docs
#   ./check.sh --test          and the workspace tests
#   ./check.sh --test --miri   and the unsafe code's tests under Miri
set -euo pipefail
cd "$(dirname "$0")"

test=false
miri=false
for arg in "$@"; do
  case "$arg" in
    --test) test=true ;;
    --miri) miri=true ;;
    *) echo "unknown argument: $arg (use --test, --miri)" >&2; exit 2 ;;
  esac
done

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

if $test; then
  step tests
  cargo test --workspace --all-features
fi

# The block allocator (vkv-core/src/block.rs) is the unsafe code that matters: raw allocation,
# header and inline values behind casts. Miri checks its tests for undefined behaviour. Isolation
# is off because proptest looks for its failure files; fewer cases because Miri is slow.
if $miri; then
  step "miri: unsafe code"
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=32 \
    cargo +nightly miri test -p vkv-core --lib block::
fi

step ok
