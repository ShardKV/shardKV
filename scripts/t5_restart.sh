#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t5_restart.sh <cluster.conf> [runs]}")"
RUNS="${2:-1}"

IDS=($(procs_in "$CONF" | awk '$1 == "server" {print $2}'))
CSV="/tmp/t5-$USER.csv"
BENCH_OUT="/tmp/t5-bench-$USER.txt"
PASS=0
GAPS=()

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -f $LOG_DIR/*"; done
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i:"

  "$REPO/build/kvbench" --config "$CONF" --threads 8 --duration 25 --mix 50 --keys 1000 --out "$CSV" > "$BENCH_OUT" 2>&1 &
  BENCH=$!
  sleep 5
  KILL_US=$(date +%s%6N)
  for (( j=${#IDS[@]}-1; j>=0; j-- )); do
    "$REPO/scripts/kill_node.sh" "$CONF" "${IDS[$j]}" > /dev/null || echo "  kill_node ${IDS[$j]} failed"
  done
  echo "  killed all servers (tail first): ${IDS[*]}"
  for id in "${IDS[@]}"; do "$REPO/scripts/start_node.sh" "$CONF" "$id" > /dev/null; done
  sleep 2

  DUMP=$("$REPO/build/kvctl" --config "$CONF" --dump || true)
  echo "$DUMP" | sed 's/^/  after restart: /'
  BEST=$(echo "$DUMP" | awk '/lastApplied=/ {for (k = 1; k <= NF; k++) if ($k ~ /^lastApplied=/) {split($k, a, "="); la = a[2] + 0} if (best == "" || la > max) {max = la; best = $2}} END {print best}')
  echo "  chosen node: $BEST"
  for id in "${IDS[@]}"; do [[ "$id" != "$BEST" ]] && "$REPO/build/kvctl" --config "$CONF" --fail "$id" | sed 's/^/  /'; done
  for id in "${IDS[@]}"; do [[ "$id" != "$BEST" ]] && "$REPO/build/kvctl" --config "$CONF" --join "$id" | sed 's/^/  /'; done

  BENCH_OK=1
  wait "$BENCH" || BENCH_OK=0
  sed 's/^/  /' "$BENCH_OUT"
  sleep 2

  if CHECK_OUT=$("$REPO/build/kvctl" --config "$CONF" --check); then CHECK_OK=1; else CHECK_OK=0; fi
  echo "$CHECK_OUT" | sed 's/^/  /'
  for id in "${IDS[@]}"; do
    if ! echo "$CHECK_OUT" | grep -q "chain.* $id "; then CHECK_OK=0; echo "  node $id missing from the chain"; fi
  done

  if OUT=$("$REPO/build/t3_check" --config "$CONF" --csv "$CSV" --kill-us "$KILL_US"); then T_OK=1; else T_OK=0; fi
  echo "$OUT" | sed 's/^/  /'
  GAPS+=("$(echo "$OUT" | sed -n 's/.*client_gap_ms_max=\([-0-9.]*\).*/\1/p')")

  if [[ $BENCH_OK -eq 1 && $CHECK_OK -eq 1 && $T_OK -eq 1 ]]; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED (bench=$BENCH_OK check=$CHECK_OK t3=$T_OK)"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T5: $PASS/$RUNS runs passed"
printf '%s\n' "${GAPS[@]}" | awk 'NF {s += $1; if ($1 > m) m = $1; n++} END {if (n) printf "worst client outage per run (ms): mean %.1f max %.1f\n", s / n, m}'
[[ $PASS -eq $RUNS ]]
