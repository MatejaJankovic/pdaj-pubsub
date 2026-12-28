#!/usr/bin/env bash
# Kompletan niz merenja za rad (~3 h). Napredak se ispisuje u terminalu.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"
cd "$ROOT"
build_server kotlin || exit 1
P="$PYTHON -u"
OUT=results/results.csv
[ -f "$OUT" ] && mv "$OUT" "results/results-$(date +%Y%m%d-%H%M%S).csv.bak"
# E1–E5: Rust i Kotlin (Dispatchers.Default)
$P bench/run_matrix.py --experiments all --servers rust,kotlin --reps 3 --out "$OUT"
# Dodatno: Kotlin sa običnim Java bazenom niti (Executors.newFixedThreadPool), E1 i E4
$P bench/run_matrix.py --experiments E1,E4 --servers kotlin-fixed --reps 3 --out "$OUT"
# E6: statičke metrike (posle merenja, jer build opterećuje procesor)
$P bench/static_metrics.py
$P bench/plots.py "$OUT"
echo "SVE GOTOVO"
