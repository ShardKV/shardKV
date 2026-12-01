#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t2_replication.sh <cluster.conf> [runs] [seconds]}")"
RUNS="${2:-1}"
SECS="${3:-15}"
PASS=0

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -f $LOG_DIR/*"; done
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i:"
  BENCH_OK=1
  "$REPO/build/kvbench" --config "$CONF" --threads 8 --duration "$SECS" --mix 100 || BENCH_OK=0
  sleep 2
  if "$REPO/build/kvctl" --config "$CONF" --check && [[ $BENCH_OK -eq 1 ]]; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T2: $PASS/$RUNS runs passed"
[[ $PASS -eq $RUNS ]]
