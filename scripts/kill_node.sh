#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: kill_node.sh <cluster.conf> <id>}")"; ID="${2:?node id}"
HOST="$(procs_in "$CONF" | awk -v id="$ID" '$2 == id && $1 != "coordinator" {print $3}')"
[[ -n "$HOST" ]] || { echo "node $ID not in $CONF"; exit 1; }
# "[s]erver" stops pkill/pgrep from matching the shell that runs them.
PATTERN="[s]erver --id $ID --config $CONF"
run_on "$HOST" "pkill -9 -u $USER -f -- '$PATTERN' || true"
for _ in 1 2 3 4 5 6 7 8 9 10; do
  if ! run_on "$HOST" "pgrep -u $USER -f -- '$PATTERN' > /dev/null"; then
    echo "node $ID on $HOST confirmed stopped"; exit 0
  fi
  sleep 0.2
done
echo "ERROR: node $ID on $HOST still running"; exit 1
