#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/.."

MODE="${1:-quick}"
case "$MODE" in
  quick) RUNS=2 ;;
  full)  RUNS=5 ;;
  *) echo "usage: scripts/reproduce.sh [quick|full]"; exit 2 ;;
esac

OUT="docs/results/reproduce-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"
step() { echo; echo "=== $* ==="; }
run() { local name="$1"; shift; "$@" 2>&1 | tee "$OUT/$name.txt"; }

step "1. Build and unit tests"
make > "$OUT/build.txt" 2>&1 || { echo "build failed, see $OUT/build.txt"; exit 1; }
make test 2>&1 | tee "$OUT/unit_tests.txt"
grep -q "0 failed" "$OUT/unit_tests.txt" || { echo "unit tests failed"; exit 1; }

step "2. Environment check"
for conf in cluster.t1x2.khoury.conf cluster.t2.khoury.conf cluster.t4.khoury.conf; do
  scripts/check_env.sh "$conf" > /dev/null || { echo "environment check failed for $conf"; exit 1; }
  echo "$conf: ok"
done

step "3. Correctness tests T1-T6 ($RUNS runs each)"
run t1 scripts/t1_basic.sh cluster.t1x2.khoury.conf "$RUNS"
run t2 scripts/t2_replication.sh cluster.t2.khoury.conf "$RUNS"
for r in head middle tail; do run "t3_$r" scripts/t3_failover.sh cluster.t2.khoury.conf "$r" "$RUNS"; done
for m in spare restart; do run "t4_$m" scripts/t4_join.sh cluster.t4.khoury.conf "$m" "$RUNS"; done
run t5 scripts/t5_restart.sh cluster.t2.khoury.conf "$RUNS"
for m in live restart; do run "t6_$m" scripts/t6_dedup.sh cluster.t2.khoury.conf "$m" "$RUNS"; done

step "4. Experiments E1-E3 ($MODE)"
if [[ "$MODE" == "quick" ]]; then
  run experiments scripts/run_experiments.sh all --quick
else
  run experiments scripts/run_experiments.sh all
  step "5. Plots"
  run plots python3 scripts/plot_results.py
fi

step "Summary"
grep -h "runs passed" "$OUT"/t*.txt
echo "experiment runs: $(grep -c ' rep ' "$OUT/experiments.txt"), with errors: $(grep ' rep ' "$OUT/experiments.txt" | grep -vc 'errors 0$')"
echo "all output saved in $OUT"
