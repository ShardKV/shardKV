#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t3_failover.sh <cluster.conf> <head|middle|tail> [runs]}")"
ROLE="${2:?role: head, middle or tail}"
RUNS="${3:-1}"

IDS=($(procs_in "$CONF" | awk '$1 == "server" {print $2}'))
case "$ROLE" in
  head)   VICTIM="${IDS[0]}" ;;
  middle) VICTIM="${IDS[1]}" ;;
  tail)   VICTIM="${IDS[${#IDS[@]}-1]}" ;;
  *) echo "role must be head, middle or tail"; exit 2 ;;
esac

CSV="/tmp/t3-$USER.csv"
BENCH_OUT="/tmp/t3-bench-$USER.txt"
PASS=0
GAPS=()
STALLS=()

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -f $LOG_DIR/*"; done
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i ($ROLE = node $VICTIM):"

  "$REPO/build/kvbench" --config "$CONF" --threads 8 --duration 20 --mix 50 --keys 1000 --out "$CSV" > "$BENCH_OUT" 2>&1 &
  BENCH=$!
  sleep 5
  KILL_US=$(date +%s%6N)
  "$REPO/scripts/kill_node.sh" "$CONF" "$VICTIM" > /dev/null || echo "  kill_node failed"
  "$REPO/build/kvctl" --config "$CONF" --fail "$VICTIM" | sed 's/^/  /'

  BENCH_OK=1
  wait "$BENCH" || BENCH_OK=0
  sed 's/^/  /' "$BENCH_OUT"
  sleep 2

  CHECK_OK=1
  "$REPO/build/kvctl" --config "$CONF" --check | sed 's/^/  /' || CHECK_OK=0
  if [[ ${PIPESTATUS[0]} -ne 0 ]]; then CHECK_OK=0; fi

  if OUT=$("$REPO/build/t3_check" --config "$CONF" --csv "$CSV" --kill-us "$KILL_US"); then T3_OK=1; else T3_OK=0; fi
  echo "$OUT" | sed 's/^/  /'
  GAPS+=("$(echo "$OUT" | sed -n 's/.*client_gap_ms_max=\([-0-9.]*\).*/\1/p')")
  STALLS+=("$(echo "$OUT" | sed -n 's/.*client_gap_ms_mean=\([-0-9.]*\).*/\1/p')")

  if [[ $BENCH_OK -eq 1 && $CHECK_OK -eq 1 && $T3_OK -eq 1 ]]; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED (bench=$BENCH_OK check=$CHECK_OK t3=$T3_OK)"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T3 $ROLE: $PASS/$RUNS runs passed"
printf '%s\n' "${GAPS[@]}" | awk 'NF {s += $1; if ($1 > m) m = $1; n++} END {if (n) printf "worst client gap per run (ms): mean %.1f max %.1f\n", s / n, m}'
printf '%s\n' "${STALLS[@]}" | awk 'NF {s += $1; if ($1 > m) m = $1; n++} END {if (n) printf "average client gap per run (ms): mean %.1f max %.1f\n", s / n, m}'
[[ $PASS -eq $RUNS ]]
