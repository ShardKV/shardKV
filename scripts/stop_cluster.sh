#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: stop_cluster.sh <cluster.conf>}")"
for host in $(hosts_in "$CONF"); do
  # "[b]uild" stops pkill from matching the shell that runs it.
  run_on "$host" "pkill -u $USER -f -- '[b]uild[^ ]*/(server|coordinator) .*--config $CONF' || true"
  echo "stopped processes on $host"
done
