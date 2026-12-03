#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
WHAT="${1:?usage: run_experiments.sh <e1|e2|e3|all> [--quick]}"
QUICK=0
[[ "${2:-}" == "--quick" ]] && QUICK=1

COORD_HOST=linux-075
SERVER_HOSTS=(linux-076 linux-077 linux-078 linux-071 linux-072 linux-073 linux-074 linux-081 linux-082 linux-083 linux-084 linux-085)
CLIENT_HOSTS=(linux-079 linux-080)
DOMAIN=khoury.northeastern.edu
PORT_BASE=22000

if [[ $QUICK -eq 1 ]]; then
  DURATION=5; WARMUP=1; REPS=1; OUT="$REPO/docs/results/experiments-quick"
else
  DURATION=30; WARMUP=3; REPS=3; OUT="$REPO/docs/results/experiments"
fi
CONFS="$REPO/experiments/configs"
RAW="$OUT/raw"
LOAD="$OUT/host_load.txt"
REMOTE_DIR="/tmp/shardkv-$USER-bench"
mkdir -p "$CONFS" "$RAW"

make_conf() {
  local name="$1" shards="$2" chain="$3" fsync="$4"
  local f="$CONFS/$name.conf" id=1 s j h
  {
    echo "shards $shards"
    echo "coordinator 0 $COORD_HOST.$DOMAIN $PORT_BASE"
    for ((s = 0; s < shards; s++)); do
      for ((j = 0; j < chain; j++)); do
        h="${SERVER_HOSTS[$(( (s * chain + j) % ${#SERVER_HOSTS[@]} ))]}"
        echo "server $id shard $s $h.$DOMAIN $((PORT_BASE + id))"
        id=$((id + 1))
      done
    done
    echo "option fsync $fsync"
    echo "option log_ops 0"
    echo "option server_threads 128"
  } > "$f"
  echo "$f"
}

record_load() {
  local label="$1" h
  for h in "$COORD_HOST" "${SERVER_HOSTS[@]}" "${CLIENT_HOSTS[@]}"; do
    echo "$label $h $(run_on "$h.$DOMAIN" uptime 2>&1)" >> "$LOAD"
  done
}

run_point() {
  local exp="$1" conf="$2" setting="$3" rep="$4" threads="$5" mix="$6" dist="$7"
  local nh=${#CLIENT_HOSTS[@]} per k h p name rows
  [[ $threads -lt $nh ]] && nh=1
  per=$((threads / nh))

  "$REPO/scripts/stop_cluster.sh" "$conf" > /dev/null
  sleep 1
  "$REPO/scripts/start_cluster.sh" "$conf" --fresh > /dev/null
  sleep 2
  record_load "$exp $setting rep=$rep"

  local pids=() names=()
  for ((k = 0; k < nh; k++)); do
    h="${CLIENT_HOSTS[$k]}"
    name="$exp-${setting//[;=]/_}-r$rep-$h"
    run_on "$h.$DOMAIN" "mkdir -p $REMOTE_DIR && rm -f $REMOTE_DIR/$name.csv && cd $REPO && ./build/kvbench --config $conf --threads $per --duration $DURATION --warmup $WARMUP --mix $mix --dist $dist --summary $REMOTE_DIR/$name.csv --label $h > $REMOTE_DIR/$name.log 2>&1" &
    pids+=($!)
    names+=("$name")
  done
  for p in "${pids[@]}"; do wait "$p" || true; done

  [[ -s "$OUT/$exp.csv" ]] || echo "exp,setting,rep,label,threads,mix,dist,keys,duration,warmup,ops,throughput,p50_us,p99_us,errors" > "$OUT/$exp.csv"
  local total=0 errs=0
  for ((k = 0; k < nh; k++)); do
    h="${CLIENT_HOSTS[$k]}"
    name="${names[$k]}"
    run_on "$h.$DOMAIN" "cat $REMOTE_DIR/$name.log" > "$RAW/$name.log" 2>/dev/null || true
    rows=$(run_on "$h.$DOMAIN" "cat $REMOTE_DIR/$name.csv" 2>/dev/null || true)
    if [[ -z "$rows" ]]; then
      echo "  no results from $h; last lines of its output:"
      tail -n 5 "$RAW/$name.log" | sed 's/^/    /'
      continue
    fi
    echo "$rows" > "$RAW/$name.csv"
    echo "$rows" | tail -n +2 | sed "s/^/$exp,$setting,$rep,/" >> "$OUT/$exp.csv"
    total=$((total + $(echo "$rows" | tail -n +2 | awk -F, '{print $9}')))
    errs=$((errs + $(echo "$rows" | tail -n +2 | awk -F, '{print $12}')))
  done
  echo "$exp $setting rep $rep: total $total ops/s, errors $errs"
  "$REPO/scripts/stop_cluster.sh" "$conf" > /dev/null
}

archive() {
  local f="$OUT/$1.csv"
  if [[ -f "$f" ]]; then mv "$f" "$f.$(date +%Y%m%d-%H%M%S)"; fi
  return 0
}

run_e1() {
  archive e1
  local conf mix dist t rep
  conf=$(make_conf e1 1 3 0)
  for mix in 50 5; do
    for dist in uniform zipf; do
      for t in 1 2 4 8 16 32; do
        for ((rep = 1; rep <= REPS; rep++)); do
          run_point e1 "$conf" "threads=$t;mix=$mix;dist=$dist" "$rep" "$t" "$mix" "$dist"
        done
      done
    done
  done
}

run_e2() {
  archive e2
  local conf shards rep
  for shards in 1 2 4; do
    conf=$(make_conf "e2-s$shards" "$shards" 3 0)
    for ((rep = 1; rep <= REPS; rep++)); do
      run_point e2 "$conf" "shards=$shards" "$rep" $((16 * shards)) 50 uniform
    done
  done
}

run_e3() {
  archive e3
  local conf chain fs t rep
  for chain in 1 2 3; do
    for fs in 1 0; do
      conf=$(make_conf "e3-c$chain-f$fs" 1 "$chain" "$fs")
      for t in 1 8; do
        for ((rep = 1; rep <= REPS; rep++)); do
          run_point e3 "$conf" "chain=$chain;fsync=$fs;threads=$t" "$rep" "$t" 100 uniform
        done
      done
    done
  done
}

cd "$REPO" && make > /dev/null
for h in "${CLIENT_HOSTS[@]}"; do
  run_on "$h.$DOMAIN" "test -x $REPO/build/kvbench" || { echo "client host $h cannot run kvbench"; exit 1; }
done
"$REPO/scripts/check_env.sh" "$(make_conf e2-s4 4 3 0)" > /dev/null || { echo "environment check failed"; exit 1; }
echo "results in $OUT (duration ${DURATION}s, warmup ${WARMUP}s, ${REPS} repetitions)"

case "$WHAT" in
  e1) run_e1 ;;
  e2) run_e2 ;;
  e3) run_e3 ;;
  all) run_e1; run_e2; run_e3 ;;
  *) echo "unknown experiment $WHAT"; exit 2 ;;
esac
echo "done: $WHAT"
