#!/usr/bin/env bash
set -euo pipefail
USER="${USER:-$(id -un)}"

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"   # repo root (on NFS: same path on every host)
RUN_DIR="/tmp/shardkv-${USER}"                             # local disk on each host: logs + data
LOG_DIR="${RUN_DIR}/logs"

is_local() { [[ "$1" == "localhost" || "$1" == "127.0.0.1" || "$1" == "$(hostname)" || "$1" == "$(hostname -s)" ]]; }

# run_on HOST "command"  -- runs locally or over ssh 
run_on() {
  local host="$1"; shift
  if is_local "$host"; then bash -c "$*"
  else ssh -n -o BatchMode=yes -o ConnectTimeout=5 "$host" "$*"; fi
}

# Prints "kind id host port" for every process in a cluster.conf.
procs_in() {
  awk '!/^[[:space:]]*#/ && NF {
         if ($1 == "coordinator") print "coordinator", $2, $3, $4;
         else if ($1 == "server" || $1 == "spare") print $1, $2, $5, $6;
       }' "$1"
}

hosts_in() { procs_in "$1" | awk '{print $3}' | sort -u; }

abs_path() { echo "$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"; }
