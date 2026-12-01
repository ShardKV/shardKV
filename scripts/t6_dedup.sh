#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: t6_dedup.sh <cluster.conf> <live|restart> [runs]}")"
MODE="${2:?mode: live or restart}"
RUNS="${3:-1}"
[[ "$MODE" == "live" || "$MODE" == "restart" ]] || { echo "mode must be live or restart"; exit 2; }

HEAD="$(procs_in "$CONF" | awk '$1 == "server" {print $2; exit}')"
PASS=0

for i in $(seq 1 "$RUNS"); do
  "$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
  sleep 1
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -f $LOG_DIR/*"; done
  "$REPO/scripts/start_cluster.sh" "$CONF" --fresh > /dev/null
  sleep 1
  echo "run $i ($MODE):"

  OK=1
  "$REPO/build/t6_check" --config "$CONF" --phase 1 || OK=0
  if [[ "$MODE" == "restart" ]]; then
    "$REPO/scripts/kill_node.sh" "$CONF" "$HEAD" | sed 's/^/  /'
    "$REPO/scripts/start_node.sh" "$CONF" "$HEAD" | sed 's/^/  /'
    sleep 2
  fi
  "$REPO/build/t6_check" --config "$CONF" --phase 2 || OK=0
  sleep 1
  "$REPO/build/kvctl" --config "$CONF" --check | sed 's/^/  /'
  if [[ ${PIPESTATUS[0]} -ne 0 ]]; then OK=0; fi

  if [[ $OK -eq 1 ]]; then
    PASS=$((PASS + 1))
  else
    echo "run $i FAILED"
  fi
done

"$REPO/scripts/stop_cluster.sh" "$CONF" > /dev/null
echo "T6 $MODE: $PASS/$RUNS runs passed"
[[ $PASS -eq $RUNS ]]
