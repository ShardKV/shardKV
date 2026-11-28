#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: collect_logs.sh <cluster.conf> [name]}")"
OUT="$REPO/logs/${2:-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
for host in $(hosts_in "$CONF"); do
  run_on "$host" "cd $LOG_DIR 2>/dev/null && tar cf - . 2>/dev/null || true" | tar xf - -C "$OUT" 2>/dev/null || true
done
echo "logs collected in $OUT"
