#!/usr/bin/env bash
# Ponovljeno E2 (Rust i Kotlin): prvo merenje je imalo smetnju
# iz okruženja (porasla je latencija i Rust servera). Rezultat ide u poseban fajl.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"
cd "$ROOT"
$PYTHON -u bench/run_matrix.py --experiments E2 --servers rust,kotlin --reps 3 --out results/e2_rerun.csv
echo "E2 GOTOVO"
