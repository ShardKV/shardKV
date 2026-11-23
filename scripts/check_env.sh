#!/usr/bin/env bash
# Verifies the Khoury environment for every host in a cluster.conf:
# compiler, passwordless ssh, writable /tmp, and that the repo is visible (shared NFS home).
#   scripts/check_env.sh cluster.conf
source "$(dirname "$0")/common.sh"
CONF="$(abs_path "${1:?usage: check_env.sh <cluster.conf>}")"
FAIL=0

echo "== compiler"
g++ --version | head -1
echo 'int main(){ return 0; }' > /tmp/cxx17_$$.cpp
if g++ -std=c++17 /tmp/cxx17_$$.cpp -o /tmp/cxx17_$$ 2>/dev/null; then echo "  C++17: OK"
else echo "  C++17: NOT SUPPORTED -> build with: make STD=c++14"; FAIL=1; fi
rm -f /tmp/cxx17_$$*

echo "== hosts"
for host in $(hosts_in "$CONF"); do
  if out=$(run_on "$host" "hostname && mkdir -p $RUN_DIR && touch $RUN_DIR/.w && rm $RUN_DIR/.w && test -d $REPO && echo REPO_OK" 2>&1); then
    if grep -q REPO_OK <<< "$out"; then echo "  OK    $host  ($(head -1 <<< "$out"))"
    else echo "  FAIL  $host: repo not visible at $REPO"; FAIL=1; fi
  else
    echo "  FAIL  $host: $out"; FAIL=1
  fi
done
[[ $FAIL -eq 0 ]] && echo "ENVIRONMENT OK" || { echo "ENVIRONMENT HAS PROBLEMS (see above)"; exit 1; }
