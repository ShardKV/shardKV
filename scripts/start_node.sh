#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: start_node.sh <cluster.conf> <id> [--build DIR]}")"; ID="${2:?node id}"
BUILD_DIR="build"; [[ "${3:-}" == "--build" ]] && BUILD_DIR="$4"
HOST="$(procs_in "$CONF" | awk -v id="$ID" '$2 == id && $1 != "coordinator" {print $3}')"
[[ -n "$HOST" ]] || { echo "node $ID not in $CONF"; exit 1; }
run_on "$HOST" "mkdir -p $LOG_DIR && cd $REPO || exit 1; nohup ./$BUILD_DIR/server --id $ID --config $CONF --log $LOG_DIR/node${ID}.log > $LOG_DIR/node${ID}.out 2>&1 < /dev/null &"
echo "started server $ID on $HOST"
