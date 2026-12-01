#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t4_join.sh <cluster.conf> <spare|restart> [runs]}")"
MODE="${2:?mode: spare or restart}"
RUNS="${3:-1}"

IDS=($(procs_in "$CONF" | awk '$1 == "server" {print $2}'))
MIDDLE="${IDS[1]}"
SPARE="$(procs_in "$CONF" | awk '$1 == "spare" {print $2; exit}')"
case "$MODE" in
  spare)   [[ -n "$SPARE" ]] || { echo "no spare in $CONF"; exit 2; }; NEW="$SPARE" ;;
  restart) NEW="$MIDDLE" ;;
  *) echo "mode must be spare or restart"; exit 2 ;;
esac

CSV="/tmp/t4-$USER.csv"
BENCH_OUT="/tmp/t4-bench-$USER.txt"
PASS=0
KILL_GAPS=()
JOIN_GAPS=()

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -f $LOG_DIR/*"; done
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i ($MODE: fail node $MIDDLE, join node $NEW):"

  "$REPO/build/kvbench" --config "$CONF" --threads 8 --duration 25 --mix 50 --keys 1000 --out "$CSV" > "$BENCH_OUT" 2>&1 &
  BENCH=$!
  sleep 5
  KILL_US=$(date +%s%6N)
  "$REPO/scripts/kill_node.sh" "$CONF" "$MIDDLE" > /dev/null || echo "  kill_node failed"
  "$REPO/build/kvctl" --config "$CONF" --fail "$MIDDLE" | sed 's/^/  /'
  sleep 3
  "$REPO/scripts/start_node.sh" "$CONF" "$NEW" | sed 's/^/  /'
  sleep 1
  JOIN_US=$(date +%s%6N)
  "$REPO/build/kvctl" --config "$CONF" --join "$NEW" | sed 's/^/  /'

  BENCH_OK=1
  wait "$BENCH" || BENCH_OK=0
  sed 's/^/  /' "$BENCH_OUT"
  sleep 2

  if CHECK_OUT=$("$REPO/build/kvctl" --config "$CONF" --check); then CHECK_OK=1; else CHECK_OK=0; fi
  echo "$CHECK_OUT" | sed 's/^/  /'
  if ! echo "$CHECK_OUT" | grep -q "chain .* $NEW )"; then CHECK_OK=0; echo "  joined node $NEW not in the chain"; fi

  if OUT1=$("$REPO/build/t3_check" --config "$CONF" --csv "$CSV" --kill-us "$KILL_US"); then K_OK=1; else K_OK=0; fi
  if OUT2=$("$REPO/build/t3_check" --config "$CONF" --csv "$CSV" --kill-us "$JOIN_US"); then J_OK=1; else J_OK=0; fi
  echo "$OUT1" | sed 's/^/  kill: /'
  echo "$OUT2" | sed 's/^/  join: /'
  KILL_GAPS+=("$(echo "$OUT1" | sed -n 's/.*client_gap_ms_max=\([-0-9.]*\).*/\1/p')")
  JOIN_GAPS+=("$(echo "$OUT2" | sed -n 's/.*client_gap_ms_max=\([-0-9.]*\).*/\1/p')")

  if [[ $BENCH_OK -eq 1 && $CHECK_OK -eq 1 && $K_OK -eq 1 && $J_OK -eq 1 ]]; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED (bench=$BENCH_OK check=$CHECK_OK kill=$K_OK join=$J_OK)"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T4 $MODE: $PASS/$RUNS runs passed"
printf '%s\n' "${KILL_GAPS[@]}" | awk 'NF {s += $1; if ($1 > m) m = $1; n++} END {if (n) printf "worst client gap around the kill (ms): mean %.1f max %.1f\n", s / n, m}'
printf '%s\n' "${JOIN_GAPS[@]}" | awk 'NF {s += $1; if ($1 > m) m = $1; n++} END {if (n) printf "worst client gap around the join (ms): mean %.1f max %.1f\n", s / n, m}'
[[ $PASS -eq $RUNS ]]
