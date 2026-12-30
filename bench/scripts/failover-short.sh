#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Every failover path on two hosts under load, folders on tmpfs; MEASURE=1: the latency alone.
# Reads d-day.sh's H1 H2 D1 D2 W2 KEY, and DIR SCENARIO_FILE RESULTS ACK RATE and the *_S times.
set -u
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
D1=${D1:?set D1: host 1 on the direct link}
D2=${D2:?set D2: host 2 on the direct link}
W2=${W2:?set W2: host 2 on the ordinary network, where the witness listens}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-fshort}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/failover-short.toml}
ACK=${ACK:-WRITTEN}
MEASURE=${MEASURE:-0}
RATE=${RATE:-100000}
LOAD_S=${LOAD_S:-360}
WARM_S=${WARM_S:-20}
GAP_S=${GAP_S:-15}
MEASURE_S=${MEASURE_S:-60}
MEASURE_WARMUP_S=${MEASURE_WARMUP_S:-10}
case "$ACK" in
  RECEIVED | WRITTEN | DURABLE) ;;
  *) echo "ACK is RECEIVED, WRITTEN or DURABLE, not $ACK" >&2; exit 2 ;;
esac
if [ "$MEASURE" = 1 ]; then
  RESULTS=${RESULTS:-build/failover-short-measure-$ACK-$(date +%Y%m%d-%H%M)}
  RUN="--set run.duration=$MEASURE_S --set run.rate=$RATE"
else
  RESULTS=${RESULTS:-build/failover-short-$ACK-$(date +%Y%m%d-%H%M)}
  RUN="--set run.duration=$LOAD_S --set run.rate=$RATE"
fi
SHM=/dev/shm/$DIR
mkdir -p "$RESULTS"
LOG=$RESULTS/failover-short.log
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
on2() { ssh -n "${SSH[@]}" "$H2" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }
began=$(date +%s)
since() { echo $(($(date +%s) - began)); }

# A snapshot a minute, so that the steps cross journal bases.
COMMON="--set journal.dir=$SHM/data --set node.reference=\$HOME/$DIR/prep/reference.toml"
COMMON+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
COMMON+=" --set replication.enabled=true --set replication.address=0.0.0.0 --set replication.port=9100"
COMMON+=" --set replication.on_loss=DEGRADE"
COMMON+=" --set replication.loss_timeout_ms=200 --set replication.retained_bytes=4294967296"
COMMON+=" --set replication.key_file=\$HOME/$DIR/prep/cluster.key --set replication.cluster=failover-short"
COMMON+=" --set standby.ack=$ACK --set standby.silence_ms=100"
COMMON+=" --set snapshot.interval_s=60 --set snapshot.keep=2"
COMMON+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6"
COMMON+=" --set cpu.compress=0,1,3 --set cpu.replica=5"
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
    < /dev/null > logs/$name-$starts.log 2>&1 & echo \$! > $name.pid"
}
# seen ON NAME EVENT: how many times the newest log of NAME says EVENT, a grep pattern.
seen() {
  $1 "grep -c '\"event\":\"$3\"' \$(ls -t $DIR/logs/$2-*.log | head -1)"
}
wait_for() {
  local on=$1 name=$2 event=$3 seconds=$4 before=${5:-0}
  $on "f=\$(ls -t $DIR/logs/$name-*.log | head -1); for i in \$(seq 1 $((seconds * 5))); do \
    [ \$(grep -c '\"event\":\"$event\"' \$f) -gt $before ] && exit 0; sleep 0.2; done; exit 1"
}
stop_node() {
  $1 "cd $DIR && p=\$(cat $2.pid 2>/dev/null) && kill -$3 \$p 2>/dev/null; \
    for i in \$(seq 1 600); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; exit 1"
}
signal_node() {
  $1 "kill -$3 \$(cat $DIR/$2.pid)"
}
admin() {
  $1 "cd $DIR && bin/oeme-config admin $SHM/data/admin.sock $2" >> "$LOG" 2>&1
}
same_state() { # same_state A B: two --state-hash lines with one hash, of two roles
  [ -n "${1##*state_hash }" ] && [ "${1##*state_hash }" = "${2##*state_hash }" ] && [ "$1" != "$2" ]
}
failed=0
check() {
  local what=$1
  shift
  if "$@"; then say "  $what"; else say "  FAILED: $what"; failed=$((failed + 1)); fi
}

if [ "$MEASURE" = 1 ]; then
  say "failover-short, MEASURE: standby.ack=$ACK, $MEASURE_S s at $RATE/s"
else
  say "failover-short: standby.ack=$ACK, $LOAD_S s at $RATE/s"
fi
for on in on1 on2; do
  $on "cd '${DIR:?}' 2>/dev/null || exit 1; for f in *.pid; do [ -f \$f ] && kill -9 \$(cat \$f) 2>/dev/null; done; \
    pkill -9 -x oeme-load; rm -rf -- '$SHM' logs prep *.pid; mkdir -p logs prep '$SHM/data'" >/dev/null 2>&1
  busy=$($on "ss -ltnH | awk '{print \$4}' | grep -E ':(9100|9300|9500)\$'")
  if [ -n "$busy" ]; then
    say "a port the nodes take is held on $($on hostname): $(echo "$busy" | tr "\n" " ")"
    exit 1
  fi
done
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H2:$DIR/failover-short.toml"
on2 "cd $DIR && bin/oeme-load prepare --scenario failover-short.toml $RUN --folder prep \
  --gateway-port 9500" >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }
on2 "cd $DIR && (umask 077 && od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > prep/cluster.key)"
scp -3 -q "${SSH[@]}" "$H2:$DIR/prep/*" "$H1:$DIR/prep/"
on1 "chmod 600 $DIR/prep/cluster.key"
on2 "cd $DIR && printf '[node]\nrole = \"WITNESS\"\nname = \"witness\"\nid = 1\nepoch = 1\n[journal]\ndir = \"%s\"\n[witness]\nlisten_address = \"0.0.0.0\"\nport = 9300\nlease_ms = 300\n[replication]\nkey_file = \"%s\"\ncluster = \"failover-short\"\n' $SHM/witness \$HOME/$DIR/prep/cluster.key > witness.toml && mkdir -p $SHM/witness"
on2 "cd $DIR || exit 1; nohup bin/oeme-node witness.toml < /dev/null > logs/witness-0.log 2>&1 & echo \$! > witness.pid"
start_node on1 node1 "$NODE1"
check "host 1 serves" wait_for on1 node1 serving 120
start_node on2 node2 "$NODE2"
check "host 2 is its whole standby" wait_for on1 node1 standby_whole 120
check "the peers proved the cluster's key" wait_for on1 node1 peers_authenticated 10

if [ "$MEASURE" = 1 ]; then
  say "the load runs"
  on2 "cd $DIR && taskset -c 0-7 bin/oeme-load run --scenario failover-short.toml $RUN \
    --gateway $D1:9500 --sessions prep/sessions --warmup-s $MEASURE_WARMUP_S \
    --json logs/load.json > logs/load.out 2> logs/load.err"
  code=$?
  say "the load ended, exit $code"
  check "the load's criteria hold" [ "$code" -eq 0 ]
  m=$(on2 "cat $DIR/logs/load.out")
  value() { echo "$m" | awk -v k="$1" '$1 == k {print $2}'; }
  say "standby.ack=$ACK at $RATE/s: p50 $(value latency_p50_us) us, p99 $(value latency_p99_us) us," \
    "p99.9 $(value latency_p999_us) us, p99.99 $(value latency_p9999_us) us," \
    "worst $(value latency_worst_us) us; achieved $(value achieved_per_s)/s," \
    "unanswered $(value unanswered)"
else
  on2 "cd $DIR || exit 1; nohup sh -c 'taskset -c 0-7 bin/oeme-load run --scenario failover-short.toml \
    $RUN --gateway $D1:9500,$D2:9500 --sessions prep/sessions --reconnect-s 120 \
    --json logs/load.json > logs/load.out 2> logs/load.err; echo \$? > logs/load.exit' < /dev/null >/dev/null 2>&1 &"
  began=$(date +%s)
  say "the load runs"
  sleep "$WARM_S"

  say "at $(since) s: (a) a switchover to host 2"
  promoted=$(seen on2 node2 promoted)
  next=$(seen on1 node1 next_run)
  whole=$(seen on2 node2 standby_whole)
  check "(a) host 1 asked to switch over" admin on1 switchover
  check "(a) host 1 handed over" wait_for on1 node1 handed_over 30
  check "(a) host 2 promoted" wait_for on2 node2 promoted 30 "$promoted"
  check "(a) host 1 follows it into the new run" wait_for on1 node1 next_run 60 "$next"
  check "(a) host 1 is host 2's whole standby" wait_for on2 node2 standby_whole 120 "$whole"
  sleep "$GAP_S"
  say "at $(since) s: (a) and back to host 1"
  promoted=$(seen on1 node1 promoted)
  next=$(seen on2 node2 next_run)
  whole=$(seen on1 node1 standby_whole)
  check "(a) host 2 asked to switch over" admin on2 switchover
  check "(a) host 1 promoted" wait_for on1 node1 promoted 30 "$promoted"
  check "(a) host 2 follows it into the new run" wait_for on2 node2 next_run 60 "$next"
  check "(a) host 2 is host 1's whole standby" wait_for on1 node1 standby_whole 120 "$whole"
  sleep "$GAP_S"

  say "at $(since) s: (b) host 1 restarted, its standby running"
  alone=$(seen on1 node1 answering_alone)
  heard=$(seen on2 witness holder_alone)
  next=$(seen on2 node2 next_run)
  # A stopped primary keeps its lease, so the witness would grant the standby the line: freeze it
  # until the witness has heard the primary answer alone, and thaw it before the restart.
  check "(b) host 2 frozen" signal_node on2 node2 STOP
  check "(b) host 1 answers alone" wait_for on1 node1 answering_alone 10 "$alone"
  check "(b) the witness has heard so" wait_for on2 witness holder_alone 10 "$heard"
  check "(b) host 1 stopped" stop_node on1 node1 TERM
  check "(b) host 2 runs again" signal_node on2 node2 CONT
  start_node on1 node1 "$NODE1"
  check "(b) host 1 recovered" wait_for on1 node1 recovered 120
  check "(b) host 1 began the next run" wait_for on1 node1 run_begun 60
  check "(b) host 1 met its standby" wait_for on1 node1 '\(standby_caught_up\|standby_met\|fetched\)' 1
  check "(b) host 1 serves" wait_for on1 node1 serving 30
  check "(b) host 2 began the run from its own state" wait_for on2 node2 next_run 60 "$next"
  check "(b) host 2 is whole" wait_for on1 node1 standby_whole 120
  sleep "$GAP_S"

  say "at $(since) s: (c) host 2 killed, its folder wiped"
  whole=$(seen on1 node1 standby_whole)
  check "(c) host 2 killed" stop_node on2 node2 9
  on2 "rm -rf -- '$SHM/data' && mkdir -p '$SHM/data'"
  start_node on2 node2 "$NODE2"
  check "(c) host 2 seeded over the link" wait_for on2 node2 seeded 120
  check "(c) host 2 is whole" wait_for on1 node1 standby_whole 120 "$whole"
  sleep "$GAP_S"

  say "at $(since) s: (d) host 1 killed"
  promoted=$(seen on2 node2 promoted)
  serving=$(seen on2 node2 serving)
  whole=$(seen on2 node2 standby_whole)
  check "(d) host 1 killed" stop_node on1 node1 9
  check "(d) host 2 promoted" wait_for on2 node2 promoted 30 "$promoted"
  check "(d) host 2 serves" wait_for on2 node2 serving 30 "$serving"
  start_node on1 node1 "$NODE1 --rejoin"
  check "(d) host 1 follows host 2" wait_for on1 node1 primary_connected 30
  check "(d) host 1 rejoined over the link" wait_for on1 node1 '\(next_run\|seeded\)' 120
  check "(d) host 1 is whole" wait_for on2 node2 standby_whole 120 "$whole"
  say "at $(since) s: the steps ended"
  check "the steps ended while the load ran" on2 "[ ! -f $DIR/logs/load.exit ]"

  until on2 "[ -f $DIR/logs/load.exit ]"; do sleep 10; done
  say "at $(since) s: the load ended, exit $(on2 "cat $DIR/logs/load.exit")"
  check "the load's criteria hold" on2 "[ \$(cat $DIR/logs/load.exit) = 0 ]"
fi

if [ "$MEASURE" = 1 ]; then standby=on2 primary=on1; else standby=on1 primary=on2; fi
check "the standby stopped" stop_node $standby node${standby#on} TERM
check "the primary stopped" stop_node $primary node${primary#on} TERM
on2 "kill \$(cat $DIR/witness.pid)"
h1=$(on1 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $NODE1 --state-hash" 2>&1)
h2=$(on2 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $NODE2 --state-hash" 2>&1)
say "  host 1: $h1"
say "  host 2: $h2"
check "the two folders say the same state" same_state "$h1" "$h2"
for on in on1 on2; do
  host=$(eval echo \$H${on#on})
  mkdir -p "$RESULTS/${on#on}"
  scp -r -q "${SSH[@]}" "$host:$DIR/logs/*" "$RESULTS/${on#on}/"
  $on "grep -h '\"event\":\"\(halted\|failed\|cannot_start\|switchover_failed\|fetch_failed\|seed_failed\)\"' $DIR/logs/*.log" | tee -a "$LOG"
  $on "rm -rf -- '$SHM'"
done
tail -n 30 "$RESULTS/2/load.out" >> "$LOG"
if [ "$failed" -eq 0 ]; then say "failover-short: PASS"; else say "failover-short: FAIL ($failed)"; fi
[ "$failed" -eq 0 ]
