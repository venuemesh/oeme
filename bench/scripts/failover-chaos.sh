#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Primary killed under load, standby promoted by hand (SIGUSR1), answers verified. Usage:
# failover-chaos.sh CYCLES [SECONDS] [RATE]; reads H1 H2 KEY BIN D1 D2 DIR SESSIONS LOG.
set -u
CYCLES=${1:-10}
SECONDS_RUN=${2:-8}
RATE=${3:-50000}
SESSIONS=${SESSIONS:-16}
H1=${H1:?set H1: the ssh target of host 1, as user@address}
H2=${H2:?set H2: the ssh target of host 2, as user@address}
KEY=${KEY:-$HOME/.ssh/id_ed25519}
BIN=${BIN:-rep/oeme_failover}
D1=${D1:?set D1: host 1 on the direct link}
D2=${D2:?set D2: host 2 on the direct link}
DIR=${DIR:-fo}
# DIR is the hosts' working folder, which the remote commands empty or remove and quote: never
# empty, the root or a dot, and no quote in it.
case $DIR in ''|/|.|..|*\'*) echo "DIR=$DIR: not a folder to remove" >&2; exit 2 ;; esac
LOG=${LOG:-build/failover-chaos.log}
mkdir -p "$(dirname "$LOG")"
on1() { ssh -n -i "$KEY" -o BatchMode=yes "$H1" "$@"; }
on2() { ssh -n -i "$KEY" -o BatchMode=yes "$H2" "$@"; }

pass=0
fail=0
for cycle in $(seq 1 "$CYCLES"); do
  kill_after=$(awk -v s="$RANDOM" -v t="$SECONDS_RUN" 'BEGIN { srand(s); printf "%.2f", 1.0 + rand() * (t - 2.5) }')
  promote_after=$(awk -v s="$RANDOM" 'BEGIN { srand(s); printf "%.3f", rand() * 0.5 }')
  on2 "pkill -x oeme_failov; rm -rf -- '${DIR:?}'; mkdir -p '$DIR/s'" >/dev/null 2>&1
  on1 "pkill -x oeme_failov; rm -rf -- '${DIR:?}'; mkdir -p '$DIR/p'" >/dev/null 2>&1
  spid=$(on2 "nohup $BIN standby --of $D1:9100 --folder $DIR/s --epoch 1 > $DIR/standby.log 2>&1 & echo \$!")
  ppid=$(on1 "nohup $BIN primary --folder $DIR/p --epoch 1 --on-loss wait > $DIR/primary.log 2>&1 & echo \$!")
  for _ in $(seq 1 100); do
    on1 "grep -q 'taking orders' $DIR/primary.log" && break
    sleep 0.1
  done
  gpid=$(on2 "nohup $BIN gateway --to $D1:9200,127.0.0.1:9200 --seconds $SECONDS_RUN --rate $RATE --sessions $SESSIONS --seed $cycle --out $DIR/acks.bin > $DIR/gateway.log 2>&1 & echo \$!")
  sleep "$kill_after"
  on1 "kill -9 $ppid"
  sleep "$promote_after"
  on2 "kill -USR1 $spid"
  for _ in $(seq 1 900); do
    on2 "kill -0 $gpid 2>/dev/null" || break
    sleep 0.2
  done
  on2 "kill -TERM $spid; for i in \$(seq 1 100); do kill -0 $spid 2>/dev/null || break; sleep 0.1; done"
  journals=$(on2 "ls -dv $DIR/s/run-* | sed 's/\$/:standby/' | paste -sd, -")
  result=$(on2 "$BIN verify --journals $journals --acks $DIR/acks.bin 2>&1 | tail -3; grep -h 'PROMOTED\|gateway:' $DIR/standby.log $DIR/gateway.log | tail -4")
  if echo "$result" | grep -q 'verify: PASS'; then
    pass=$((pass + 1))
    status=PASS
  else
    fail=$((fail + 1))
    status=FAIL
    on2 "mkdir -p fo-failed/$cycle && cp -r $DIR/*.log $DIR/acks.bin fo-failed/$cycle/" >/dev/null 2>&1
  fi
  {
    echo "cycle $cycle: $status (killed after $kill_after s, promoted $promote_after s later)"
    echo "$result" | sed 's/^/    /'
  } | tee -a "$LOG"
done
echo "passed $pass, failed $fail" | tee -a "$LOG"
on1 "pkill -x oeme_failov" >/dev/null 2>&1
on2 "pkill -x oeme_failov" >/dev/null 2>&1
