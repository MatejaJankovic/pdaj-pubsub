#!/usr/bin/env bash
# Ponovljena tačka E3 sa porukama od 64 KB (provera ponovljivosti, poglavlje 8.3).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"
cd "$ROOT"
rm -f results/e3_64k_rerun.csv
$PYTHON -u bench/run_matrix.py --single --servers rust,kotlin --reps 3 --msg-size 65536 \
    --out results/e3_64k_rerun.csv
