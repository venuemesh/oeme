#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# D-day on two hosts, the node interrupted on a timeline. Usage: d-day.sh [SECONDS] (5400).
# Reads H1 H2 D1 D2 W2 KEY DIR SCENARIO_FILE RATE RESULTS METRICS_PORT and the *_AT parts.
set -u
DAY=${1:-5400}
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
D1=${D1:?set D1: host 1 on the direct link}
D2=${D2:?set D2: host 2 on the direct link}
W2=${W2:?set W2: host 2 on the ordinary network, where the witness listens}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-dday}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/d-day.toml}
RESULTS=${RESULTS:-build/d-day-$(date +%Y%m%d-%H%M)}
RUN="--set run.duration=$DAY${RATE:+ --set run.rate=$RATE}"
STANDBY_AT=${STANDBY_AT:-0.10}
STANDBY_DOWN_S=${STANDBY_DOWN_S:-60}
RESTART_AT=${RESTART_AT:-0.35}
FAILOVER_AT=${FAILOVER_AT:-0.60}
mkdir -p "$RESULTS"
LOG=$RESULTS/d-day.log
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
on2() { ssh -n "${SSH[@]}" "$H2" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }
began=$(date +%s)
since() { echo $(($(date +%s) - began)); }
until_part() {
  local at
  at=$(awk -v d="$DAY" -v p="$1" 'BEGIN { printf "%d", d * p }')
  while [ "$(since)" -lt "$at" ]; do sleep 5; done
}

COMMON="--set journal.dir=\$HOME/$DIR/data --set node.reference=\$HOME/$DIR/prep/reference.toml"
COMMON+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
COMMON+=" --set replication.enabled=true --set replication.address=0.0.0.0 --set replication.port=9100"
COMMON+=" --set replication.on_loss=DEGRADE"
COMMON+=" --set replication.loss_timeout_ms=200 --set replication.retained_bytes=4294967296"
COMMON+=" --set standby.ack=WRITTEN --set standby.silence_ms=100"
COMMON+=" --set snapshot.interval_s=300 --set snapshot.keep=2"
COMMON+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6"
COMMON+=" --set cpu.compress=0,1,3 --set cpu.replica=5"
if [ -n "${METRICS_PORT:-}" ]; then
  COMMON+=" --set metrics.address=0.0.0.0 --set metrics.port=$METRICS_PORT"
fi
# node.state, once written, wins over node.role and node.epoch: the same settings serve every start.
NODE1="--set node.role=PRIMARY --set node.id=1 --set node.epoch=1 --set standby.of=$D2:9100"
NODE1+=" --set witness.address=$W2:9300"
NODE2="--set node.role=STANDBY --set node.id=2 --set node.epoch=1 --set standby.of=$D1:9100"
NODE2+=" --set witness.address=127.0.0.1:9300"

starts=0
start_node() {
  local on=$1 name=$2 sets=$3
  starts=$((starts + 1))
  $on "cd $DIR || exit 1; nohup taskset -c 0-15 bin/oeme-node prep/node.toml $COMMON $sets \
    < /dev/null > logs/$name-$starts.log 2>&1 & echo \$! > $name.pid; echo logs/$name-$starts.log"
}
# seen ON NAME EVENT: how many times the newest log of NAME says EVENT, a grep pattern.
seen() {
  $1 "grep -c '\"event\":\"$3\"' \$(ls -t $DIR/logs/$2-*.log | head -1)"
}
# BEFORE: the count to exceed, since a primary's log outlives its standby's starts.
wait_for() {
  local on=$1 name=$2 event=$3 seconds=$4 before=${5:-0}
  $on "f=\$(ls -t $DIR/logs/$name-*.log | head -1); for i in \$(seq 1 $((seconds * 5))); do \
    [ \$(grep -c '\"event\":\"$event\"' \$f) -gt $before ] && exit 0; sleep 0.2; done; exit 1"
}
same_state() { # same_state A B: two --state-hash lines with one hash, of two roles
  [ -n "${1##*state_hash }" ] && [ "${1##*state_hash }" = "${2##*state_hash }" ] && [ "$1" != "$2" ]
}
stop_node() {
  local on=$1 name=$2 signal=$3
  $on "cd $DIR && p=\$(cat $name.pid 2>/dev/null) && kill -$signal \$p 2>/dev/null; \
    for i in \$(seq 1 1500); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; exit 1"
}
signal_node() {
  $1 "kill -$3 \$(cat $DIR/$2.pid)"
}
drives() {
  for on in on1 on2; do
    $on "echo == \$(hostname) \$(date -Is); for d in /dev/nvme[0-9]; do sudo nvme smart-log \$d \
      | grep -E 'Data Units Written|percentage_used|Percentage Used'; done; grep -E ' nvme[0-9]+n[0-9]+ ' /proc/diskstats"
  done
}
failed=0
check() {
  local what=$1
  shift
  if "$@"; then say "  $what"; else say "  FAILED: $what"; failed=$((failed + 1)); fi
}

say "D-day: $DAY s; standby killed at $STANDBY_AT, primary restarted at $RESTART_AT, failover at $FAILOVER_AT"
for on in on1 on2; do
  $on "cd '${DIR:?}' 2>/dev/null || exit 1; for f in *.pid; do [ -f \$f ] && kill -9 \$(cat \$f) 2>/dev/null; done; \
    rm -rf data witness logs prep *.pid; mkdir -p logs prep" >/dev/null 2>&1
done
# Each node may take any of the ports, a standby the replication port when it is promoted: one
# another program holds fails the failover hours later, so it fails the start instead.
for on in on1 on2; do
  busy=$($on "ss -ltnH | awk '{print \$4}' | grep -E ':(9100|9300|9500|${METRICS_PORT:-9500})\$'")
  if [ -n "$busy" ]; then
    say "a port the nodes take is held on $($on hostname): $(echo "$busy" | tr "\n" " ")"
    exit 1
  fi
done
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H2:$DIR/d-day.toml"
on2 "cd $DIR && bin/oeme-load prepare --scenario d-day.toml $RUN --folder prep \
  --gateway-port 9500" >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }
scp -3 -q "${SSH[@]}" "$H2:$DIR/prep/*" "$H1:$DIR/prep/"
on2 "cd $DIR && printf '[node]\nrole = \"WITNESS\"\nname = \"witness\"\nid = 1\nepoch = 1\n[journal]\ndir = \"%s\"\n[witness]\nlisten_address = \"0.0.0.0\"\nport = 9300\nlease_ms = 300\n' \$HOME/$DIR/witness > witness.toml && mkdir -p witness"
drives > "$RESULTS/drive-before.txt" 2>&1

on2 "cd $DIR || exit 1; nohup bin/oeme-node witness.toml < /dev/null > logs/witness-0.log 2>&1 & echo \$! > witness.pid"
start_node on1 node1 "$NODE1" >/dev/null
check "the primary serves" wait_for on1 node1 serving 120
start_node on2 node2 "$NODE2" >/dev/null
check "the standby is whole" wait_for on1 node1 standby_whole 300
on2 "cd $DIR || exit 1; nohup sh -c 'taskset -c 0-7 bin/oeme-load run --scenario d-day.toml \
  $RUN --gateway $D1:9500,$D2:9500 --sessions prep/sessions --reconnect-s 300 \
  --json logs/load.json > logs/load.out 2> logs/load.err; echo \$? > logs/load.exit' < /dev/null >/dev/null 2>&1 & \
  echo \$! > load.pid"
began=$(date +%s)
say "the load runs"

until_part "$STANDBY_AT"
say "at $(since) s: the standby killed"
whole=$(seen on1 node1 standby_whole)
stop_node on2 node2 9
sleep "$STANDBY_DOWN_S"
start_node on2 node2 "$NODE2" >/dev/null
check "the standby is back" wait_for on2 node2 primary_connected 120
check "the standby is whole again" wait_for on1 node1 standby_whole 600 "$whole"

until_part "$RESTART_AT"
say "at $(since) s: the primary restarted, its standby running"
alone=$(seen on1 node1 answering_alone)
heard=$(seen on2 witness holder_alone)
next=$(seen on2 node2 next_run)
# A stopped primary keeps its lease, so the witness would grant the standby the line: freeze it
# until the witness has heard the primary answer alone, and thaw it before the restart.
check "the standby frozen" signal_node on2 node2 STOP
check "the primary answers alone" wait_for on1 node1 answering_alone 30 "$alone"
check "the witness has heard so" wait_for on2 witness holder_alone 30 "$heard"
check "the primary stopped" stop_node on1 node1 TERM
check "the standby runs again" signal_node on2 node2 CONT
start_node on1 node1 "$NODE1" >/dev/null
check "the primary recovered" wait_for on1 node1 recovered 600
check "the primary began the next run" wait_for on1 node1 run_begun 120
check "the primary met its standby" wait_for on1 node1 '\(standby_caught_up\|standby_met\|fetched\)' 1
check "the primary serves again" wait_for on1 node1 serving 120
check "the standby began the run from its own state" wait_for on2 node2 next_run 120 "$next"
check "the standby is whole" wait_for on1 node1 standby_whole 600

until_part "$FAILOVER_AT"
say "at $(since) s: the primary killed"
promoted=$(seen on2 node2 promoted)
serving=$(seen on2 node2 serving)
whole=$(seen on2 node2 standby_whole)
stop_node on1 node1 9
check "the standby is promoted" wait_for on2 node2 promoted 60 "$promoted"
check "the new primary serves" wait_for on2 node2 serving 120 "$serving"
start_node on1 node1 "$NODE1 --rejoin" >/dev/null
check "host 1 follows the new primary" wait_for on1 node1 primary_connected 120
check "host 1 rejoined over the link" wait_for on1 node1 '\(next_run\|seeded\)' 600
check "host 1 is whole" wait_for on2 node2 standby_whole 600 "$whole"

say "waiting for the load to end"
# A new connection every 30 s: one held for hours may drop and end the day there.
until on2 "[ -f $DIR/logs/load.exit ]"; do sleep 30; done
say "at $(since) s: the load ended, exit $(on2 "cat $DIR/logs/load.exit")"
check "the load's criteria hold" on2 "[ \$(cat $DIR/logs/load.exit) = 0 ]"
check "host 1's standby stopped" stop_node on1 node1 TERM
check "host 2's primary stopped" stop_node on2 node2 TERM
on2 "kill \$(cat $DIR/witness.pid)"
h1=$(on1 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $NODE1 --state-hash" 2>&1)
h2=$(on2 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $NODE2 --state-hash" 2>&1)
say "  host 1: $h1"
say "  host 2: $h2"
check "the two folders say the same state" same_state "$h1" "$h2"
drives > "$RESULTS/drive-after.txt" 2>&1
for on in on1 on2; do
  host=$(eval echo \$H${on#on})
  mkdir -p "$RESULTS/${on#on}"
  scp -r -q "${SSH[@]}" "$host:$DIR/logs/*" "$RESULTS/${on#on}/"
  $on "grep -h '\"event\":\"\(halted\|failed\|cannot_start\)\"' $DIR/logs/*.log" | tee -a "$LOG"
done
tail -n 30 "$RESULTS/2/load.out" >> "$LOG"
if [ "$failed" -eq 0 ]; then say "D-day: PASS"; else say "D-day: FAIL ($failed)"; fi
[ "$failed" -eq 0 ]
