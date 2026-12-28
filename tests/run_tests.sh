#!/usr/bin/env bash
# Pokreće server (rust ili kotlin), izvršava black-box testove i gasi server.
# Upotreba: ./tests/run_tests.sh rust|kotlin [port]
set -euo pipefail

SERVER="${1:?upotreba: run_tests.sh rust|kotlin [port]}"
PORT="${2:-7100}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"

build_server "$SERVER"
start_server "$SERVER" "$PORT" 4 "$ROOT/results/test-$SERVER.log"
trap 'stop_server' EXIT

"$PYTHON" -m pytest "$ROOT/tests" -q --port "$PORT"
