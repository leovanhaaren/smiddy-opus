#!/bin/sh
# S2 batching comparison: per-chunk rows vs 16/40/100 ms groups vs final-only,
# on identical fixtures through the real store. Uses a fresh directory under
# /tmp per layout and removes it afterwards.
#
#   bench/batching.sh [--turns 64] [--chunks 512] [--out results.json]
set -eu
cd "$(dirname "$0")/.."
cargo build --release --quiet --example batching_bench
exec ./target/release/examples/batching_bench "$@"
