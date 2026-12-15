#!/bin/sh
# Startup and memory baseline. Builds the release binary, then runs the
# PTY-driven bench against the local fixture provider. Every case uses a
# fresh SMIDDY_HOME under /tmp, which the bench removes afterwards.
#
#   bench/startup.sh [--runs 3] [--launches 50] [--history-turns 200] \
#                    [--idle-secs 60] [--out results.json]
set -eu
cd "$(dirname "$0")/.."
cargo build --release --quiet
cargo build --release --quiet --example startup_bench
SMIDDY_BIN="$PWD/target/release/smiddy" exec ./target/release/examples/startup_bench "$@"
