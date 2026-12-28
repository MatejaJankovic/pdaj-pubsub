#!/usr/bin/env bash
# Dodatna merenja za diskusiju:
#  E7  - zagrevanje JIT-a: prvih 5 s posle pokretanja servera naspram 5 s posle 25 s rada
#        (10 000 objava/s, ostalo polazno).
#  GC  - dnevnik G1 sakupljača za Kotlin sa porukama od 128 B i 64 KB (po jedno merenje).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/bench/common.sh"
cd "$ROOT"
P="$PYTHON -u bench/run_matrix.py --single --servers rust,kotlin --reps 3 --rate 10000 --duration 5"
rm -f results/e7_cold.csv results/e7_warm.csv results/gc_probe.csv
$P --warmup 0 --out results/e7_cold.csv
$P --warmup 25 --out results/e7_warm.csv

for size in 128 65536; do
    JVM_EXTRA="-Xlog:gc:file=$HOME/gc-$size.log" \
        $PYTHON -u bench/run_matrix.py --single --servers kotlin --reps 1 --msg-size "$size" \
        --out results/gc_probe.csv
done
cp "$HOME/gc-128.log" "$HOME/gc-65536.log" results/logs/ 2>/dev/null
echo "E7 GOTOVO"
