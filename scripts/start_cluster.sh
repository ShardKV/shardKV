#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

CONF="$(abs_path "${1:?usage: start_cluster.sh <cluster.conf> [--build DIR] [--with-spares] [--fresh]}")"; shift
BUILD_DIR="build"; WITH_SPARES=0; FRESH=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --build) BUILD_DIR="$2"; shift 2 ;;
    --with-spares) WITH_SPARES=1; shift ;;
    --fresh) FRESH=1; shift ;;
    *) echo "unknown option $1"; exit 1 ;;
  esac
done
[[ -x "$REPO/$BUILD_DIR/server" ]] || { echo "binaries not found in $BUILD_DIR -- run make first"; exit 1; }

if [[ $FRESH -eq 1 ]]; then
  for host in $(hosts_in "$CONF"); do run_on "$host" "rm -rf $RUN_DIR/data"; done
fi

start_one() {
  local kind="$1" id="$2" host="$3" bin args
  if [[ "$kind" == "coordinator" ]]; then bin="coordinator"; args="--config $CONF"
  else bin="server"; args="--id $id --config $CONF"; fi
  local log="$LOG_DIR/node${id}.log"
  run_on "$host" "mkdir -p $LOG_DIR && cd $REPO || exit 1; nohup ./$BUILD_DIR/$bin $args --log $log > $LOG_DIR/node${id}.out 2>&1 < /dev/null &"
  echo "started $kind $id on $host"
}

while read -r kind id host port; do
  [[ "$kind" == "coordinator" ]] && start_one "$kind" "$id" "$host"
done < <(procs_in "$CONF")
sleep 0.5
while read -r kind id host port; do
  if [[ "$kind" == "server" || ( "$kind" == "spare" && $WITH_SPARES -eq 1 ) ]]; then
    start_one "$kind" "$id" "$host"
  fi
done < <(procs_in "$CONF")
sleep 0.5
echo "logs: $LOG_DIR/node<ID>.log on each host   (scripts/collect_logs.sh gathers them)"
