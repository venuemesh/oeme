#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The pause a primary's answers see at a snapshot, on one host H1. Usage: snapshot-pause.sh; reads
# H1 KEY DIR SECONDS_EACH RATE INTERVAL LOAD_CPUS FOLDER (disk|shm) SCENARIO_FILE RESULTS.
set -u
H1=${H1:?set H1: the ssh target of the host, as user@address}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-spause}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SECONDS_EACH=${SECONDS_EACH:-120}
RATE=${RATE:-300000}
INTERVAL=${INTERVAL:-15}
LOAD_CPUS=${LOAD_CPUS:-0-3}
FOLDER=${FOLDER:-disk}
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/snapshot-pause.toml}
RESULTS=${RESULTS:-build/snapshot-pause-$(date +%Y%m%d-%H%M)}
mkdir -p "$RESULTS"
LOG=$RESULTS/snapshot-pause.log
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }

case "$FOLDER" in
  disk) DATA="\$HOME/$DIR/data" ;;
  shm) DATA="/dev/shm/$DIR/data" ;;
  *) echo "FOLDER is disk or shm, not $FOLDER" >&2; exit 2 ;;
esac

SETS="--set journal.dir=$DATA --set node.reference=\$HOME/$DIR/prep/reference.toml"
SETS+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
SETS+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6 --set cpu.compress=0,1,3"

start_node() {
  on1 "cd '$DIR' || exit 1; rm -rf -- \"$DATA\"; mkdir -p \"$DATA\" || exit 1; nohup taskset -c 0-15 \
    bin/oeme-node prep/node.toml $SETS --set snapshot.interval_s=$2 --set snapshot.keep=2 \
    < /dev/null > logs/$1.log 2>&1 & echo \$! > node.pid"
}
wait_for() {
  on1 "for i in \$(seq 1 $(($3 * 5))); do grep -q '\"event\":\"$2\"' $DIR/logs/$1.log && exit 0; \
    sleep 0.2; done; exit 1"
}
stop_node() {
  on1 "cd $DIR && p=\$(cat node.pid 2>/dev/null) && kill -TERM \$p 2>/dev/null; \
    for i in \$(seq 1 600); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; exit 1"
}
load() {
  on1 "cd $DIR && taskset -c $LOAD_CPUS bin/oeme-load run --scenario snapshot-pause.toml \
    --set run.duration=$SECONDS_EACH --set run.rate=$RATE --warmup-s 0 --gateway 127.0.0.1:9500 \
    --sessions prep/sessions > logs/$1.out 2> logs/$1.err" \
    || say "  the load's criteria did not hold (logs/$1.out)"
}
latency() {
  on1 "grep -E '^  (latency_p99_us|latency_p9999_us|latency_worst_us|achieved_per_s) |^  minute ' \
    $DIR/logs/$1.out"
}

say "snapshot pause: ${SECONDS_EACH} s at $RATE/s, without snapshots and with one every $INTERVAL s; folder on $FOLDER"
on1 "cd '${DIR:?}' 2>/dev/null || exit 1; p=\$(cat node.pid 2>/dev/null) && kill -9 \$p 2>/dev/null; \
  rm -rf logs prep node.pid; mkdir -p logs prep" >/dev/null 2>&1
busy=$(on1 "ss -ltnH | awk '{print \$4}' | grep -E ':9500\$'")
if [ -n "$busy" ]; then
  say "the gateway's port is held: $busy"
  exit 1
fi
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H1:$DIR/snapshot-pause.toml"
on1 "cd $DIR && bin/oeme-load prepare --scenario snapshot-pause.toml --folder prep \
  --gateway-port 9500" >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }

failed=0
for run in none every; do
  interval=0
  [ "$run" = every ] && interval=$INTERVAL
  say "run '$run': snapshot.interval_s=$interval"
  start_node "node-$run" "$interval"
  if ! wait_for "node-$run" serving 120; then
    say "  FAILED: the node does not serve"
    failed=$((failed + 1))
    continue
  fi
  load "load-$run"
  # Read before the stop: the stop snapshot is a stopped core's, with nothing to pause.
  if [ "$run" = every ]; then
    on1 "grep '\"event\":\"snapshot\"' $DIR/logs/node-$run.log" > "$RESULTS/snapshots.jsonl"
    on1 "ls -l $DATA/*.snapshot 2>/dev/null | awk '{s[\$NF]=\$5} END {for (f in s) t+=s[f]; \
      print \"snapshot files: \" length(s) \", \" t \" bytes\"}'" | tee -a "$LOG"
  fi
  stop_node || say "  the node did not stop in 120 s"
  latency "load-$run" | sed "s/^/  $run: /" | tee -a "$LOG"
done
mkdir -p "$RESULTS/1"
scp -q "${SSH[@]}" "$H1:$DIR/logs/*" "$RESULTS/1/"
[ "$FOLDER" = shm ] && on1 "rm -rf -- '/dev/shm/${DIR:?}'"

if [ -s "$RESULTS/snapshots.jsonl" ]; then
  awk '{
      for (k = 1; k <= 4; k++) {
        name = (k == 1 ? "pause_us" : k == 2 ? "capture_us" : k == 3 ? "write_ms" : "ms")
        if (match($0, "\"" name "\":[0-9]+")) {
          v = substr($0, RSTART + length(name) + 3, RLENGTH - length(name) - 3) + 0
          n[k]++; sum[k] += v; if (v > top[k]) top[k] = v; label[k] = name
        }
      }
    }
    END {
      if (n[1] == 0) { print "no snapshot logged a pause: an older node?"; exit 1 }
      printf "%d snapshots\n", n[1]
      for (k = 1; k <= 4; k++) if (n[k]) printf "  %-10s mean %.0f, worst %d\n", label[k], sum[k] / n[k], top[k]
    }' "$RESULTS/snapshots.jsonl" | tee -a "$LOG" || failed=$((failed + 1))
else
  say "no snapshot was logged"
  failed=$((failed + 1))
fi
if [ "$failed" -eq 0 ]; then say "snapshot pause: done"; else say "snapshot pause: $failed failed"; fi
[ "$failed" -eq 0 ]
