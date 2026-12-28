#!/usr/bin/env bash
# Ponovljeno E4 (Rust i Kotlin): prvo merenje je u više tačaka (5k–10k i 200k objava/s) imalo smetnju
# iz okruženja (porasla je latencija oba servera). Rezultat ide u poseban fajl.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"
cd "$ROOT"
$PYTHON -u bench/run_matrix.py --experiments E4 --servers rust,kotlin --reps 3 --out results/e4_rerun.csv
echo "E4 GOTOVO"
