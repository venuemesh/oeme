#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Recovery time against the journal's length, on one host H1. Usage: recovery-time.sh; reads
# H1 KEY DIR SIZES RATE LOAD_CPUS DAY_COMMANDS SNAPSHOT_COMMANDS SCENARIO_FILE RESULTS.
set -u
H1=${H1:?set H1: the ssh target of the host, as user@address}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-rtime}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SIZES=${SIZES:-1000000 2000000 4000000 8000000}
RATE=${RATE:-200000}
LOAD_CPUS=${LOAD_CPUS:-0-3}
DAY_COMMANDS=${DAY_COMMANDS:-3000000000}
SNAPSHOT_COMMANDS=${SNAPSHOT_COMMANDS:-90000000}
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/recovery-time.toml}
RESULTS=${RESULTS:-build/recovery-time-$(date +%Y%m%d-%H%M)}
SHM=/dev/shm/$DIR
mkdir -p "$RESULTS"
LOG=$RESULTS/recovery-time.log
TABLE=$RESULTS/recovery-time.csv
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }

# No replication: a replicated primary's restart also waits for its standby, which is not recovery.
SETS="--set journal.dir=$SHM/data --set node.reference=\$HOME/$DIR/prep/reference.toml"
SETS+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
SETS+=" --set snapshot.interval_s=0"
SETS+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6 --set cpu.compress=0,1,3"

start_node() {
  on1 "cd $DIR || exit 1; date +%s%3N > logs/$1.start; nohup taskset -c 0-15 bin/oeme-node \
    prep/node.toml $SETS < /dev/null > logs/$1.log 2>&1 & echo \$! > node.pid"
}
wait_for() {
  on1 "for i in \$(seq 1 $(($3 * 5))); do grep -q '\"event\":\"$2\"' $DIR/logs/$1.log && exit 0; \
    sleep 0.2; done; exit 1"
}
stop_node() {
  on1 "cd $DIR && p=\$(cat node.pid 2>/dev/null) && kill -$1 \$p 2>/dev/null; \
    for i in \$(seq 1 600); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; exit 1"
}
# after LOG EVENT: ms from the node's start to the first EVENT in its log.
after() {
  on1 "t=\$(grep -m1 '\"event\":\"$2\"' $DIR/logs/$1.log | sed -n 's/^{\"time\":\"\([^\"]*\)\".*/\1/p'); \
    [ -n \"\$t\" ] && echo \$((\$(date -d \"\$t\" +%s%3N) - \$(cat $DIR/logs/$1.start)))"
}
# field LOG EVENT NAME: a number field of the first EVENT in the log.
field() {
  on1 "grep -m1 '\"event\":\"$2\"' $DIR/logs/$1.log | sed -n 's/.*\"$3\":\([0-9-]*\).*/\1/p'"
}

say "recovery time: sizes $SIZES at $RATE/s"
on1 "cd '${DIR:?}' 2>/dev/null || exit 1; p=\$(cat node.pid 2>/dev/null) && kill -9 \$p 2>/dev/null; \
  rm -rf -- '$SHM' logs prep node.pid; mkdir -p logs prep" >/dev/null 2>&1
busy=$(on1 "ss -ltnH | awk '{print \$4}' | grep -E ':9500\$'")
if [ -n "$busy" ]; then
  say "the gateway's port is held: $busy"
  exit 1
fi
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H1:$DIR/recovery-time.toml"
on1 "cd $DIR && bin/oeme-load prepare --scenario recovery-time.toml --folder prep \
  --gateway-port 9500" >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }
echo "commands,recovered_ms,to_recovered_ms,to_serving_ms" > "$TABLE"
failed=0
for size in $SIZES; do
  seconds=$(((size + RATE - 1) / RATE))
  say "$size commands: $seconds s at $RATE/s"
  on1 "rm -rf -- '$SHM' && mkdir -p '$SHM/data'"
  start_node "prep-$size"
  if ! wait_for "prep-$size" serving 120; then
    say "  FAILED: the node does not serve"
    failed=$((failed + 1))
    continue
  fi
  on1 "cd $DIR && taskset -c $LOAD_CPUS bin/oeme-load run --scenario recovery-time.toml \
    --set run.duration=$seconds --set run.rate=$RATE --warmup-s 0 --gateway 127.0.0.1:9500 \
    --sessions prep/sessions > logs/load-$size.out 2> logs/load-$size.err" \
    || say "  the load's criteria did not hold (logs/load-$size.out); the journal holds what was answered"
  # SIGKILL, so that no stop snapshot is taken.
  stop_node 9
  start_node "recover-$size"
  if ! wait_for "recover-$size" serving 600; then
    say "  FAILED: the node does not serve again"
    failed=$((failed + 1))
    stop_node 9
    continue
  fi
  stop_node TERM
  # A restarted core numbers its commands from 0: the reference data's plus the load's.
  sent=$(on1 "sed -n 's/^S-e2e through .*: \([0-9]*\) commands sent.*/\1/p' $DIR/logs/load-$size.out")
  commands=$(($(field "prep-$size" reference_applied commands) + ${sent:-0}))
  recovered=$(field "recover-$size" recovered ms)
  to_recovered=$(after "recover-$size" recovered)
  to_serving=$(after "recover-$size" serving)
  say "  journal $commands commands: recovered in $recovered ms; from the start, $to_recovered ms" \
    "to recovered, $to_serving ms to serving"
  echo "$commands,$recovered,$to_recovered,$to_serving" >> "$TABLE"
  on1 "du -sh $SHM/data" >> "$LOG" 2>&1
done
mkdir -p "$RESULTS/1"
scp -q "${SSH[@]}" "$H1:$DIR/logs/*" "$RESULTS/1/"
on1 "rm -rf -- '$SHM'"

line=$(awk -F, -v day="$DAY_COMMANDS" -v snap="$SNAPSHOT_COMMANDS" 'NR > 1 && $1 != "" && $4 != "" {
    n++; x += $1; y += $4; xx += $1 * $1; xy += $1 * $4
  }
  END {
    if (n < 2 || n * xx == x * x) { print "fewer than two sizes measured: no line"; exit 1 }
    b = (n * xy - x * y) / (n * xx - x * x); a = (y - b * x) / n
    printf "start to serving = %.0f ms + %.4f us a command (%.2f M commands/s replayed)\n", a, b * 1000, (b > 0 ? 1e-3 / b : 0)
    printf "  %.3g commands (a day, no snapshot): %.1f min\n", day, (a + b * day) / 60000
    printf "  %.3g commands (a snapshot interval): %.1f s\n", snap, (a + b * snap) / 1000
  }' "$TABLE") || failed=$((failed + 1))
echo "$line" | tee -a "$LOG"
if [ "$failed" -eq 0 ]; then say "recovery time: done"; else say "recovery time: $failed failed"; fi
[ "$failed" -eq 0 ]
