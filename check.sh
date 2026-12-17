#!/usr/bin/env bash
# The checks before a commit: formatting, clippy (every warning fails, see [workspace.lints] in
# Cargo.toml and clippy.toml) and the docs. With `--test`, the tests as well; with `--miri`, the
# tests of the unsafe code under Miri (needs a nightly toolchain with the miri component).
#
#   ./check.sh                 fmt, clippy, docs
#   ./check.sh --test          and the workspace tests
#   ./check.sh --test --miri   and the unsafe code's tests under Miri
#   ./check.sh --miri-only     only Miri (CI: on nightly, whose clippy differs from stable's)
set -euo pipefail
cd "$(dirname "$0")"

test=false
miri=false
lint=true
for arg in "$@"; do
  case "$arg" in
    --test) test=true ;;
    --miri) miri=true ;;
    --miri-only) miri=true; lint=false ;;
    *) echo "unknown argument: $arg (use --test, --miri, --miri-only)" >&2; exit 2 ;;
  esac
done

step() { echo "== $*" >&2; }

if $lint; then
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

  # vkv-net as most users build it: Noise without the optional cipher of `noise-aws`, which
  # the runs with all features always switch on
  step "clippy: vkv-net with default features"
  cargo clippy -p vkv-net --all-targets -- -D warnings

  step docs
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --quiet
fi

if $test; then
  step tests
  cargo test --workspace --all-features
  step "tests: vkv-net with default features"
  cargo test -p vkv-net
fi

# The unsafe code: the block allocator (vkv-core/src/block.rs: raw allocation, header and inline
# values behind casts) and vkv-typed's unchecked views. Miri checks their tests for undefined
# behaviour. Isolation is off because proptest looks for its failure files; fewer cases because
# Miri is slow.
if $miri; then
  step "miri: unsafe code"
  MIRIFLAGS="-Zmiri-disable-isolation" PROPTEST_CASES=32 \
    cargo +nightly miri test -p vkv-core --lib block::
  # vkv-typed reads values in place (`view_unchecked`), wherever a block puts them. Under Tree
  # Borrows: rkyv's relative pointers reach past the field they start from, which Stacked
  # Borrows rejects in rkyv itself (plain `rkyv::access` on its own buffer fails the same way).
  MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-tree-borrows" \
    cargo +nightly miri test -p vkv-typed --lib
fi

step ok
