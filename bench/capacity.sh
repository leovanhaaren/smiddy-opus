#!/bin/sh
# S3 capacity sweep: key echo and switch latency, and memory, with D dormant
# sessions and A active fixture streams, through the real client in a PTY.
# Every run uses a fresh SMIDDY_HOME under /tmp, removed afterwards.
#
#   bench/capacity.sh [--runs 3] [--samples 2000] [--duration-secs 10] \
#                     [--dormant 0,100,1000] [--max-active 64] \
#                     [--word-delay-ms 20] [--out FILE]
#
# --out creates a new file (mode 0600) and refuses an existing path or a
# symlink; raw samples belong in a private directory, for example:
#
#   out="$(mktemp -d)" && bench/capacity.sh --out "$out/capacity.json"
set -eu
cd "$(dirname "$0")/.."
cargo build --release --quiet
cargo build --release --quiet --example capacity_bench
SMIDDY_BIN="$PWD/target/release/smiddy" exec ./target/release/examples/capacity_bench "$@"
