#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t1_basic.sh <cluster.conf> [runs] [ops]}")"
RUNS="${2:-1}"
OPS="${3:-5000}"
PASS=0

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i:"
  if "$REPO/build/t1_check" --config "$CONF" --ops "$OPS" --seed "$i"; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T1: $PASS/$RUNS runs passed"
[[ $PASS -eq $RUNS ]]
