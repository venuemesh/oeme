#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# S-e2e: a node on host 1, oeme-load on host 2 over the direct link. Usage: e2e.sh [SECONDS].
# Reads H1 H2 (ssh targets), D1 (host 1 on the link), KEY DIR SCENARIO_FILE RESULTS METRICS_PORT
set -u
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
D1=${D1:?set D1: host 1 on the direct link}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
DIR=${DIR:-e2e}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
SCENARIO_FILE=${SCENARIO_FILE:-bench/scenarios/e2e.toml}
RESULTS=${RESULTS:-build/e2e-$(date +%Y%m%d-%H%M)}
RUN=${1:+--set run.duration=$1}
mkdir -p "$RESULTS"
LOG=$RESULTS/e2e.log
SSH=(-i "$KEY" -o BatchMode=yes)
on1() { ssh -n "${SSH[@]}" "$H1" "$@"; }
on2() { ssh -n "${SSH[@]}" "$H2" "$@"; }
say() { echo "$(date -Is) $*" | tee -a "$LOG"; }

SETS="--set journal.dir=\$HOME/$DIR/data --set node.reference=\$HOME/$DIR/prep/reference.toml"
SETS+=" --set gateway.sessions=\$HOME/$DIR/prep/sessions --set gateway.port=9500 --set gateway.cpu=2"
SETS+=" --set cpu.stages=8-15,4,5 --set cpu.flush=7 --set cpu.sync=6 --set cpu.compress=0,1,3"
if [ -n "${METRICS_PORT:-}" ]; then
  SETS+=" --set metrics.address=0.0.0.0 --set metrics.port=$METRICS_PORT"
fi
drives() {
  for on in on1 on2; do
    $on "echo == \$(hostname) \$(date -Is); for d in /dev/nvme[0-9]; do sudo nvme smart-log \$d \
      | grep -E 'Data Units Written|percentage_used|Percentage Used'; done"
  done
}

say "S-e2e: $(basename "$SCENARIO_FILE")${1:+, $1 s}"
for on in on1 on2; do
  $on "cd '${DIR:?}' 2>/dev/null || exit 1; for f in *.pid; do [ -f \$f ] && kill -9 \$(cat \$f) 2>/dev/null; done; \
    rm -rf data logs prep *.pid; mkdir -p logs prep" >/dev/null 2>&1
done
scp -q "${SSH[@]}" "$SCENARIO_FILE" "$H2:$DIR/e2e.toml"
on2 "cd $DIR && bin/oeme-load prepare --scenario e2e.toml $RUN --folder prep --gateway-port 9500" \
  >> "$LOG" 2>&1 || { say "prepare failed"; exit 1; }
scp -3 -q "${SSH[@]}" "$H2:$DIR/prep/*" "$H1:$DIR/prep/"
drives > "$RESULTS/drive-before.txt" 2>&1

on1 "cd $DIR || exit 1; nohup taskset -c 0-15 bin/oeme-node prep/node.toml $SETS \
  < /dev/null > logs/node.log 2>&1 & echo \$! > node.pid"
if ! on1 "for i in \$(seq 1 600); do grep -q '\"event\":\"serving\"' $DIR/logs/node.log && exit 0; sleep 0.2; done; exit 1"; then
  say "the node does not serve"
  on1 "tail -20 $DIR/logs/node.log" | tee -a "$LOG"
  exit 1
fi
say "the node serves; the load runs"
on2 "cd $DIR && taskset -c 0-7 bin/oeme-load run --scenario e2e.toml $RUN --gateway $D1:9500 \
  --sessions prep/sessions --json logs/load.json > logs/load.out 2> logs/load.err"
code=$?
say "the load ended, exit $code"
on1 "cd $DIR && p=\$(cat node.pid) && kill -TERM \$p; for i in \$(seq 1 1500); do kill -0 \$p 2>/dev/null || exit 0; sleep 0.2; done; kill -9 \$p"
drives > "$RESULTS/drive-after.txt" 2>&1
mkdir -p "$RESULTS/1" "$RESULTS/2"
scp -q "${SSH[@]}" "$H1:$DIR/logs/*" "$RESULTS/1/"
scp -q "${SSH[@]}" "$H2:$DIR/logs/*" "$RESULTS/2/"
cp "$RESULTS/2/load.json" "$RESULTS/load.json" 2> /dev/null
tail -n 30 "$RESULTS/2/load.out" | tee -a "$LOG"
if [ "$code" -eq 0 ]; then say "S-e2e: PASS"; else say "S-e2e: FAIL"; fi
exit "$code"
