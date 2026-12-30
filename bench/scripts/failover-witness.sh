#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Witness failover and partitions on two hosts. Usage: failover-witness.sh SCENARIO CYCLES [SECONDS]
# [RATE]; reads H1 H2 W1 W2 D1 D2 KEY BIN DIR LEASE, and SCENARIO_FILE for duration, rate, criteria.
set -u
SCENARIO=${1:?kill, cut, cut2, isolate or freeze}
CYCLES=${2:-10}
SECONDS_RUN=${3:-8}
RATE=${4:-200000}
SESSIONS=${SESSIONS:-64}
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
W2=${W2:?set W2: host 2 on the ordinary network, where the witness listens}
W1=${W1:?set W1: host 1 on the ordinary network}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
BIN=${BIN:-rep/oeme_failover}
D1=${D1:?set D1: host 1 on the direct link}
D2=${D2:?set D2: host 2 on the direct link}
DIR=${DIR:-fw}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
LEASE=${LEASE:-300}
LOG=${LOG:-build/failover-witness.log}
mkdir -p "$(dirname "$LOG")"
on1() { ssh -n -i "$KEY" -o BatchMode=yes "$H1" "$@"; }
on2() { ssh -n -i "$KEY" -o BatchMode=yes "$H2" "$@"; }

CRITERIA=""
if [ -n "${SCENARIO_FILE:-}" ]; then
  SECONDS_RUN=$(awk -F' *= *' '/^\[/{run=($0=="[run]")} run && $1=="duration"{print $2}' "$SCENARIO_FILE")
  RATE=$(awk -F' *= *' '/^\[/{run=($0=="[run]")} run && $1=="rate"{print $2}' "$SCENARIO_FILE")
  scp -q -i "$KEY" -o BatchMode=yes "$SCENARIO_FILE" "$H2:scenario-failover.toml"
  CRITERIA="--scenario scenario-failover.toml"
fi

CUT_DIRECT="sudo iptables -I INPUT -s $D2 -j DROP; sudo iptables -I OUTPUT -d $D2 -j DROP"
HEAL_DIRECT="sudo iptables -D INPUT -s $D2 -j DROP; sudo iptables -D OUTPUT -d $D2 -j DROP"
CUT_WITNESS="sudo iptables -I OUTPUT -d $W2 -p tcp --dport 9300 -j DROP"
HEAL_WITNESS="sudo iptables -D OUTPUT -d $W2 -p tcp --dport 9300 -j DROP"
heal() {
  on1 "$HEAL_DIRECT" >/dev/null 2>&1
  on1 "$HEAL_WITNESS" >/dev/null 2>&1
}
trap heal EXIT

OF="$D1:9100"
TO="$D1:9200,127.0.0.1:9200"
if [ "$SCENARIO" = cut2 ]; then
  OF="$D1:9100,$W1:9100"
  TO="$D1:9200,$W1:9200,127.0.0.1:9200"
fi
pass=0
fail=0
for cycle in $(seq 1 "$CYCLES"); do
  at=$(awk -v s="$RANDOM" -v t="$SECONDS_RUN" 'BEGIN { srand(s); printf "%.2f", 1.0 + rand() * (t - 4.0) }')
  heal
  on2 "pkill -x oeme_failov; rm -rf -- '${DIR:?}'; mkdir -p '$DIR/s' '$DIR/w'" >/dev/null 2>&1
  on1 "pkill -x oeme_failov; rm -rf -- '${DIR:?}'; mkdir -p '$DIR/p'" >/dev/null 2>&1
  on2 "nohup $BIN witness --folder $DIR/w --epoch 1 --node 1 --lease-ms $LEASE > $DIR/witness.log 2>&1 &" >/dev/null
  spid=$(on2 "nohup $BIN standby --of $OF --folder $DIR/s --epoch 1 --node 2 --witness 127.0.0.1:9300 --detect-ms 100 --loss-ms 200 > $DIR/standby.log 2>&1 & echo \$!")
  ppid=$(on1 "nohup $BIN primary --folder $DIR/p --epoch 1 --node 1 --witness $W2:9300 --on-loss degrade --loss-ms 200 > $DIR/primary.log 2>&1 & echo \$!")
  for _ in $(seq 1 100); do
    on1 "grep -q 'taking orders' $DIR/primary.log" && break
    sleep 0.1
  done
  gpid=$(on2 "nohup $BIN gateway --to $TO --seconds $SECONDS_RUN --rate $RATE --sessions $SESSIONS --seed $cycle --out $DIR/acks.bin > $DIR/gateway.log 2>&1 & echo \$!")
  sleep "$at"
  case "$SCENARIO" in
    kill)
      on1 "kill -9 $ppid"
      ;;
    cut|cut2)
      on1 "$CUT_DIRECT"
      sleep 3
      on1 "$HEAL_DIRECT"
      ;;
    isolate)
      on1 "$CUT_DIRECT; $CUT_WITNESS"
      sleep 3
      on1 "$HEAL_DIRECT; $HEAL_WITNESS"
      ;;
    freeze)
      on1 "kill -STOP $ppid"
      sleep 3
      on1 "kill -CONT $ppid"
      ;;
  esac
  for _ in $(seq 1 900); do
    on2 "kill -0 $gpid 2>/dev/null" || break
    sleep 0.2
  done
  # A standby that still follows is given a moment to hold all of it.
  sleep 2
  # The standby first: one that outlives its primary claims the role and the witness grants it.
  on2 "kill -TERM $spid; for i in \$(seq 1 100); do kill -0 $spid 2>/dev/null || break; sleep 0.1; done" >/dev/null 2>&1
  on1 "kill -TERM $ppid 2>/dev/null; sleep 1; kill -9 $ppid 2>/dev/null" >/dev/null 2>&1
  on2 "pkill -x oeme_failov" >/dev/null 2>&1
  journals=$(on2 "ls -dv $DIR/s/run-* | sed 's/\$/:standby/' | paste -sd, -")
  result=$(on2 "$BIN verify --journals $journals --acks $DIR/acks.bin $CRITERIA 2>&1 | grep -v '^scenario' | tail -8; grep -h 'grants\|PROMOTED\|went\|gateway: [0-9]' $DIR/standby.log $DIR/gateway.log | tail -5; grep -h granted $DIR/witness.log | tail -2"; on1 "grep -h 'fenced\|halted\|primary:' $DIR/primary.log | tail -3")
  if echo "$result" | grep -q 'verify: PASS'; then
    pass=$((pass + 1))
    status=PASS
  else
    fail=$((fail + 1))
    status=FAIL
    on2 "mkdir -p fw-failed/$SCENARIO-$cycle && cp -r $DIR/*.log $DIR/acks.bin fw-failed/$SCENARIO-$cycle/" >/dev/null 2>&1
  fi
  {
    echo "$SCENARIO cycle $cycle: $status (at $at s)"
    echo "$result" | sed 's/^/    /'
  } | tee -a "$LOG"
done
echo "$SCENARIO: passed $pass, failed $fail" | tee -a "$LOG"
on1 "pkill -x oeme_failov" >/dev/null 2>&1
on2 "pkill -x oeme_failov" >/dev/null 2>&1
