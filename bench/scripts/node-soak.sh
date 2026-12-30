#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A day on two hosts, folders on tmpfs, resources sampled. Usage: node-soak.sh [SECONDS] (86400).
# Reads d-day.sh's H1 H2 D1 D2 W2 KEY, and DIR SCENARIO_FILE RATE RESULTS PYTHON and the limits.
set -u
RUN_S=${1:-86400}
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
D1=${D1:?set D1: host 1 on the direct link}
D2=${D2:?set D2: host 2 on the direct link}
W2=${W2:?set W2: host 2 on the ordinary network, where the witness listens}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-nsoak}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/node-soak.toml}
RESULTS=${RESULTS:-build/node-soak-$(date +%Y%m%d-%H%M)}
RUN="--set run.duration=$RUN_S${RATE:+ --set run.rate=$RATE}"
SAMPLE_S=${SAMPLE_S:-60}
# At least 300 s: oeme-load's own buffers fill for four or five minutes, then stay flat.
WARMUP_S=${WARMUP_S:-$((RUN_S / 10 < 300 ? 300 : RUN_S / 10 < 3600 ? RUN_S / 10 : 3600))}
RSS_GROWTH_PCT=${RSS_GROWTH_PCT:-10}
FD_GROWTH=${FD_GROWTH:-16}
DATA_MAX_GB=${DATA_MAX_GB:-12}
SNAPSHOT_INTERVAL_S=${SNAPSHOT_INTERVAL_S:-300}
SNAPSHOT_AGE_MAX_S=${SNAPSHOT_AGE_MAX_S:-$((2 * SNAPSHOT_INTERVAL_S + 60))}
METRICS_PORT=${METRICS_PORT:-9464}
PYTHON=${PYTHON:-python3}
SHM=/dev/shm/$DIR
mkdir -p "$RESULTS"
LOG=$RESULTS/node-soak.log
SAMPLES=$RESULTS/samples.csv
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
on2() { ssh -n "${SSH[@]}" "$H2" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }

COMMON="--set journal.dir=$SHM/data --set node.reference=\$HOME/$DIR/prep/reference.toml"
COMMON+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
COMMON+=" --set replication.enabled=true --set replication.address=0.0.0.0 --set replication.port=9100"
COMMON+=" --set replication.on_loss=DEGRADE"
COMMON+=" --set replication.loss_timeout_ms=200 --set replication.retained_bytes=4294967296"
COMMON+=" --set standby.ack=WRITTEN --set standby.silence_ms=100"
COMMON+=" --set snapshot.interval_s=$SNAPSHOT_INTERVAL_S --set snapshot.keep=2"
COMMON+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6"
COMMON+=" --set cpu.compress=0,1,3 --set cpu.replica=5"
COMMON+=" --set metrics.address=127.0.0.1 --set metrics.port=$METRICS_PORT"
# The cluster's key, new each run: a day of frames sealed and checked, as in production.
COMMON+=" --set replication.key_file=\$HOME/$DIR/prep/cluster.key --set replication.cluster=node-soak"
PRIMARY1="--set node.role=PRIMARY --set node.id=1 --set node.epoch=1 --set witness.address=$W2:9300"
STANDBY2="--set node.role=STANDBY --set node.id=2 --set node.epoch=1 --set standby.of=$D1:9100"
STANDBY2+=" --set witness.address=127.0.0.1:9300"

start_node() {
  local on=$1 name=$2 sets=$3
  $on "cd $DIR || exit 1; nohup taskset -c 0-15 bin/oeme-node prep/node.toml $COMMON $sets \
    < /dev/null > logs/$name.log 2>&1 & echo \$! > $name.pid"
}
wait_for() {
  $1 "for i in \$(seq 1 $(($4 * 5))); do grep -q '\"event\":\"$3\"' $DIR/logs/$2.log && exit 0; \
    sleep 0.2; done; exit 1"
}
stop_node() {
  $1 "cd $DIR && p=\$(cat $2.pid 2>/dev/null) && kill -$3 \$p 2>/dev/null; \
    for i in \$(seq 1 1500); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; exit 1"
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

sample() {
  local on=$1 t=$2
  shift 2
  $on "cd $DIR || exit 0; h=\$(hostname); for n in $*; do \
      if [ \$n = load ]; then p=\$(pgrep -x oeme-load | head -1); else p=\$(cat \$n.pid 2>/dev/null); fi; \
      [ -n \"\$p\" ] && [ -d /proc/\$p ] || continue; \
      rss=\$(awk '/^VmRSS:/ {print \$2}' /proc/\$p/status); thr=\$(awk '/^Threads:/ {print \$2}' /proc/\$p/status); \
      fds=\$(ls /proc/\$p/fd 2>/dev/null | wc -l); echo $t,\$h,\$n,\$rss,\$fds,\$thr,; done; \
    [ -d $SHM/data ] && echo $t,\$h,data_bytes,,,,\$(du -sb $SHM/data | cut -f1); \
    m=\$(python3 -c \"import sys, urllib.request; sys.stdout.write(urllib.request.urlopen('http://127.0.0.1:$METRICS_PORT/metrics', timeout=2).read().decode())\" 2>/dev/null); \
    for k in oeme_snapshot_age_seconds oeme_process_open_fds oeme_replication_lag_commands; do \
      v=\$(echo \"\$m\" | awk -v k=\$k '\$1 == k {print \$2}'); [ -n \"\$v\" ] && echo $t,\$h,\$k,,,,\$v; done" \
    >> "$SAMPLES" 2>/dev/null
}

say "node soak: $RUN_S s, a sample every $SAMPLE_S s, warm-up $WARMUP_S s"
for on in on1 on2; do
  $on "cd '${DIR:?}' 2>/dev/null || exit 1; for f in *.pid; do [ -f \$f ] && kill -9 \$(cat \$f) 2>/dev/null; done; \
    pkill -9 -x oeme-load; rm -rf -- '$SHM' logs prep *.pid; mkdir -p logs prep '$SHM'" >/dev/null 2>&1
  busy=$($on "ss -ltnH | awk '{print \$4}' | grep -E ':(9100|9300|9500|$METRICS_PORT)\$'")
  if [ -n "$busy" ]; then
    say "a port the nodes take is held on $($on hostname): $(echo $busy)"
    exit 1
  fi
  free=$($on "df --output=avail -B1G /dev/shm | tail -1 | tr -d ' '")
  if [ "$free" -le "$DATA_MAX_GB" ]; then
    say "$($on hostname): /dev/shm has $free GB, not more than DATA_MAX_GB ($DATA_MAX_GB)"
    exit 1
  fi
done
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H2:$DIR/node-soak.toml"
on2 "cd $DIR && bin/oeme-load prepare --scenario node-soak.toml $RUN --folder prep \
  --gateway-port 9500" >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }
on2 "cd $DIR && (umask 077 && od -An -tx1 -N32 /dev/urandom | tr -d ' \n' > prep/cluster.key)"
scp -3 -q "${SSH[@]}" "$H2:$DIR/prep/*" "$H1:$DIR/prep/"
on1 "chmod 600 $DIR/prep/cluster.key"
on2 "cd $DIR && printf '[node]\nrole = \"WITNESS\"\nname = \"witness\"\nid = 1\nepoch = 1\n[journal]\ndir = \"%s\"\n[witness]\nlisten_address = \"0.0.0.0\"\nport = 9300\nlease_ms = 300\n[replication]\nkey_file = \"%s\"\ncluster = \"node-soak\"\n' $SHM/witness \$HOME/$DIR/prep/cluster.key > witness.toml && mkdir -p $SHM/witness"
on2 "cd $DIR || exit 1; nohup bin/oeme-node witness.toml < /dev/null > logs/witness.log 2>&1 & echo \$! > witness.pid"
start_node on1 primary "$PRIMARY1"
check "the primary serves" wait_for on1 primary serving 120
start_node on2 standby "$STANDBY2"
check "the standby is whole" wait_for on1 primary standby_whole 300
check "the peers proved the cluster's key" wait_for on1 primary peers_authenticated 10
on2 "cd $DIR || exit 1; nohup sh -c 'taskset -c 0-7 bin/oeme-load run --scenario node-soak.toml \
  $RUN --gateway $D1:9500 --sessions prep/sessions --reconnect-s 300 \
  --json logs/load.json > logs/load.out 2> logs/load.err; echo \$? > logs/load.exit' < /dev/null >/dev/null 2>&1 &"
began=$(date +%s)
say "the load runs"
echo "t,host,what,rss_kb,fds,threads,value" > "$SAMPLES"

until on2 "[ -f $DIR/logs/load.exit ]"; do
  t=$(($(date +%s) - began))
  sample on1 "$t" primary
  sample on2 "$t" standby witness load
  sleep "$SAMPLE_S"
done
say "at $(($(date +%s) - began)) s: the load ended, exit $(on2 "cat $DIR/logs/load.exit")"

check "the load's criteria hold" on2 "[ \$(cat $DIR/logs/load.exit) = 0 ]"
check "the standby stopped" stop_node on2 standby TERM
check "the primary stopped" stop_node on1 primary TERM
on2 "kill \$(cat $DIR/witness.pid)"
h1=$(on1 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $PRIMARY1 --state-hash" 2>&1)
h2=$(on2 "cd $DIR && bin/oeme-node prep/node.toml $COMMON $STANDBY2 --state-hash" 2>&1)
say "  host 1: $h1"
say "  host 2: $h2"
check "the two folders say the same state" same_state "$h1" "$h2"
check "the resources held (soak-check.py)" "$PYTHON" bench/scripts/soak-check.py "$SAMPLES" \
  --warmup-s "$WARMUP_S" --rss-growth-pct "$RSS_GROWTH_PCT" --fd-growth "$FD_GROWTH" \
  --data-max-gb "$DATA_MAX_GB" --snapshot-age-max-s "$SNAPSHOT_AGE_MAX_S"
"$PYTHON" bench/scripts/soak-check.py "$SAMPLES" --warmup-s "$WARMUP_S" --report >> "$LOG" 2>&1
for on in on1 on2; do
  host=$(eval echo \$H${on#on})
  mkdir -p "$RESULTS/${on#on}"
  scp -r -q "${SSH[@]}" "$host:$DIR/logs/*" "$RESULTS/${on#on}/"
  $on "grep -h '\"event\":\"\(halted\|failed\|cannot_start\|answering_alone\)\"' $DIR/logs/*.log" | tee -a "$LOG"
  $on "rm -rf -- '$SHM'"
done
tail -n 30 "$RESULTS/2/load.out" >> "$LOG"
if [ "$failed" -eq 0 ]; then say "node soak: PASS"; else say "node soak: FAIL ($failed)"; fi
[ "$failed" -eq 0 ]
