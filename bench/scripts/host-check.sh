#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Checks that a Linux host is set up to measure latency. Usage: host-check.sh [--apply]
# --apply also sets what needs no reboot; the report gives the kernel command line for the rest.
set -uo pipefail

APPLY=0
[ "${1:-}" = "--apply" ] && APPLY=1

# Four stages at one shard each, the benchmark's producer, and a spare for stray kernel threads.
WANT_CORES=6

ok()   { printf '  \033[32mok\033[0m    %s\n' "$1"; }
bad()  { printf '  \033[31mno\033[0m    %s\n' "$1"; }
note() { printf '        %s\n' "$1"; }

FAULTS=0
fault() { bad "$1"; FAULTS=$((FAULTS + 1)); }

echo "host check for oeme_bench"
echo

echo "kernel command line"

ISOLATED=$(cat /sys/devices/system/cpu/isolated 2>/dev/null || echo "")
if [ -n "$ISOLATED" ]; then
    ok "cores isolated from the scheduler: $ISOLATED"
else
    fault "no isolated cores"
    note "the stage threads share the machine with everything else, which is"
    note "what makes a tail latency a measurement of the scheduler"
fi

if grep -q "nohz_full=" /proc/cmdline; then
    ok "nohz_full is set: $(sed -n 's/.*\(nohz_full=[^ ]*\).*/\1/p' /proc/cmdline)"
else
    fault "no nohz_full: the timer tick still interrupts a spinning stage"
fi

if grep -q "rcu_nocbs=" /proc/cmdline; then
    ok "rcu_nocbs is set"
else
    fault "no rcu_nocbs: RCU callbacks still run on the isolated cores"
fi

if grep -qw "idle=poll" /proc/cmdline; then
    ok "idle=poll: no C-state wake-up latency"
else
    fault "no idle=poll: a core that idles pays microseconds to come back"
fi

echo
echo "topology"

# Cores come from the online list: nproc sees only housekeeping CPUs, nproc --all nosmt's too.
count_cpus() {
    echo "$1" | tr ',' '\n' \
        | awk -F- 'NF==2 {n+=$2-$1+1} NF==1 && $1!="" {n+=1} END {print n+0}'
}

ONLINE=$(count_cpus "$(cat /sys/devices/system/cpu/online 2>/dev/null || echo "")")
[ "$ONLINE" -eq 0 ] && ONLINE=$(nproc --all)
CONFIGURED=$(nproc --all)
VISIBLE=$(nproc)
THREADS_PER_CORE=$(lscpu | awk -F: '/Thread\(s\) per core/ {gsub(/ /,"",$2); print $2}')

if [ "${THREADS_PER_CORE:-1}" = "1" ]; then
    ok "one thread per core: $ONLINE logical CPUs, all of them physical"
else
    fault "$THREADS_PER_CORE threads per core: a stage can share a core with another stage"
    # Which CPUs share a core is the machine's to say: 0 and 1 on one host, 0 and 16 on another.
    PAIR=$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list 2>/dev/null || echo "")
    note "add nosmt to the kernel command line, or pin to one CPU of each core"
    [ -n "$PAIR" ] && note "(CPU 0 shares its core with: $PAIR)"
fi

ISO_COUNT=$(count_cpus "$ISOLATED")

if [ "$ISO_COUNT" -gt "$ONLINE" ]; then
    fault "$ISO_COUNT isolated cores on a machine with $ONLINE: one of these is wrong"
elif [ "$ISO_COUNT" -ge "$WANT_CORES" ]; then
    ok "$ISO_COUNT isolated cores of $ONLINE, and the pipeline needs $WANT_CORES"
else
    fault "$ISO_COUNT isolated cores of $ONLINE, and the pipeline needs $WANT_CORES"
    note "four stage threads (grouping, risk, matching, results), the benchmark's"
    note "producer, and one spare"
fi

if [ "$VISIBLE" != "$ONLINE" ]; then
    note "this shell may use $VISIBLE of them, which is what isolcpus is for"
fi

# Stages spread over two last-level caches (two CCDs) run at a fraction of the rate on one.
L3_DOMAINS=$(cat /sys/devices/system/cpu/cpu*/cache/index3/shared_cpu_list 2>/dev/null | sort -u -t- -k1,1n)
L3_COUNT=$(echo "$L3_DOMAINS" | grep -c . || true)
# The last L3 domain's CPUs, which also keeps CPU 0 and its interrupts away.
SUGGEST="4-9"
if [ "$L3_COUNT" -gt 1 ]; then
    SUGGEST=$(echo "$L3_DOMAINS" | tail -1 | cut -d, -f1)
    note "$L3_COUNT last-level caches; a pipeline's stages must all sit under one:"
    echo "$L3_DOMAINS" | while read -r domain; do note "  $domain"; done
    if [ -n "$ISOLATED" ]; then
        SPANNED=0
        while read -r domain; do
            for cpu in $(echo "$ISOLATED" | tr ',' '\n' | awk -F- 'NF==2 {for (i=$1;i<=$2;i++) print i} NF==1 {print $1}'); do
                if echo "$domain" | tr ',' '\n' | awk -F- -v c="$cpu" 'NF==2 && c>=$1 && c<=$2 {f=1} NF==1 && c==$1 {f=1} END {exit !f}'; then
                    SPANNED=$((SPANNED + 1))
                    break
                fi
            done
        done <<< "$L3_DOMAINS"
        if [ "$SPANNED" -gt 1 ]; then
            fault "the isolated cores span $SPANNED last-level caches"
            note "pin a pipeline within one, or every slot crosses between them"
        else
            ok "the isolated cores share one last-level cache"
        fi
    fi
fi
if [ "$CONFIGURED" != "$ONLINE" ]; then
    note "$((CONFIGURED - ONLINE)) more are configured but switched off, which is nosmt"
fi

echo
echo "frequency"
GOV=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "")
if [ "$GOV" = "performance" ]; then
    ok "governor is performance"
elif [ -n "$GOV" ]; then
    fault "governor is $GOV: the clock moves while you measure"
    if [ "$APPLY" = "1" ]; then
        for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
            echo performance > "$g" 2>/dev/null
        done
        if [ "$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)" \n             = "performance" ]; then
            note "set to performance"
            FAULTS=$((FAULTS - 1))
        else
            note "could not set it"
        fi
    fi
else
    fault "no cpufreq: this is probably a virtual machine, and the host owns the clock"
fi

TURBO=/sys/devices/system/cpu/intel_pstate/no_turbo
if [ -f "$TURBO" ]; then
    if [ "$(cat $TURBO)" = "1" ]; then
        ok "turbo is off: the frequency is fixed rather than fast"
    else
        fault "turbo is on: the frequency varies with temperature, so runs are not comparable"
        if [ "$APPLY" = "1" ]; then
            echo 1 > "$TURBO" 2>/dev/null
            if [ "$(cat $TURBO)" = "1" ]; then
                note "turned off"
                FAULTS=$((FAULTS - 1))
            else
                note "could not turn it off -- compare cycles/op rather than ns/op"
            fi
        fi
    fi
fi

echo
echo "interrupts"
if pgrep -x irqbalance > /dev/null 2>&1; then
    fault "irqbalance is running and will move interrupts back onto the isolated cores"
    if [ "$APPLY" = "1" ]; then
        systemctl stop irqbalance 2>/dev/null || pkill -x irqbalance 2>/dev/null
        note "stopped"
        FAULTS=$((FAULTS - 1))
    fi
else
    ok "irqbalance is not running"
fi

if [ -n "$ISOLATED" ] && [ "$APPLY" = "1" ]; then
    FIRST=$(echo "$ISOLATED" | cut -d, -f1 | cut -d- -f1)
    HOUSEKEEPING="0-$((FIRST - 1))"
    MOVED=0
    for irq in /proc/irq/*/smp_affinity_list; do
        echo "$HOUSEKEEPING" > "$irq" 2>/dev/null && MOVED=$((MOVED + 1))
    done
    note "moved $MOVED interrupt affinities to CPUs $HOUSEKEEPING"
fi

echo
echo "what is on the isolated cores now"
if [ -n "$ISOLATED" ]; then
    FIRST=$(echo "$ISOLATED" | cut -d, -f1 | cut -d- -f1)
    # Per-CPU kernel threads (no command line in ps) cannot move; counting them buries real strays.
    STRAYS=$(ps -eLo psr,comm,args --no-headers 2>/dev/null \
             | awk -v f="$FIRST" '$1 >= f && $3 !~ /^\[/ && NF > 2' | wc -l)
    if [ "$STRAYS" -eq 0 ]; then
        ok "no userspace threads (per-CPU kernel threads are there and always will be)"
    else
        fault "$STRAYS userspace threads are scheduled on isolated cores"
        ps -eLo psr,comm,args --no-headers 2>/dev/null \
            | awk -v f="$FIRST" '$1 >= f && $3 !~ /^\[/ && NF > 2 {print $1, $2}' \
            | sort -u | head -10 | sed 's/^/        /'
    fi
fi

# With EEE on, an idle port can answer hundreds of ms late, longer than a standby waits to connect.
echo
echo "wired links"
for dev in /sys/class/net/*; do
    name=$(basename "$dev")
    [ "$name" = lo ] || [ -d "$dev/wireless" ] || [ ! -e "$dev/device" ] && continue
    [ "$(cat "$dev/operstate" 2>/dev/null)" = up ] || continue
    eee=$(ethtool --show-eee "$name" 2>/dev/null | sed -n 's/^.*EEE status: *//p')
    if [ -z "$eee" ]; then
        note "$name: EEE unknown (ethtool --show-eee needs root, or the driver does not say)"
    elif [ "${eee#enabled}" != "$eee" ]; then
        fault "$name: Energy-Efficient Ethernet is on ($eee)"
        if [ "$APPLY" = "1" ] && ethtool --set-eee "$name" eee off 2>/dev/null; then
            note "turned off"
            FAULTS=$((FAULTS - 1))
        else
            note "turn it off: ethtool --set-eee $name eee off"
        fi
    else
        ok "$name: Energy-Efficient Ethernet is off"
    fi
    # r8169 with TSO can hang its transmit queue for seconds under load, dropping a standby's link;
    # TSO off, GSO on avoids it at the same latency.
    driver=$(basename "$(readlink -f "$dev/device/driver" 2>/dev/null)")
    tso=$(ethtool -k "$name" 2>/dev/null | sed -n 's/^tcp-segmentation-offload: *//p')
    if [ "$driver" = r8169 ] && [ "${tso#on}" != "$tso" ]; then
        fault "$name: r8169 segments TCP itself (TSO on)"
        if [ "$APPLY" = "1" ] && ethtool -K "$name" tso off 2>/dev/null; then
            note "turned off"
            FAULTS=$((FAULTS - 1))
        else
            note "turn it off: ethtool -K $name tso off"
        fi
    elif [ "$driver" = r8169 ]; then
        ok "$name: TSO is off"
    fi
    timeouts=$( (dmesg 2>/dev/null || journalctl -k -b --no-pager 2>/dev/null) \
                | grep -c "$name: NETDEV WATCHDOG")
    if [ "$timeouts" -gt 0 ]; then
        fault "$name: its transmit queue timed out $timeouts times since boot (NETDEV WATCHDOG)"
        note "since boot: with EEE and TSO off, see whether the count grows under load"
    fi
done

# Under madvise glibc asks for huge pages only if GLIBC_TUNABLES says so, per process: report only.
echo
echo "memory"
THP=$(sed -n 's/.*\[\(.*\)\].*/\1/p' /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null)
case "$THP" in
    always)  ok "transparent huge pages: always" ;;
    madvise) ok "transparent huge pages: madvise -- the benchmark asks through GLIBC_TUNABLES" ;;
    *)       fault "transparent huge pages: ${THP:-unavailable}, so the core runs on 4 KiB pages"
             note "set /sys/kernel/mm/transparent_hugepage/enabled to madvise" ;;
esac

echo
if [ "$FAULTS" -eq 0 ]; then
    echo "ready. to measure:"
else
    echo "$FAULTS thing(s) above still wrong. to measure once they are fixed:"
fi

if [ -n "$ISOLATED" ]; then
    echo "  GLIBC_TUNABLES=glibc.malloc.hugetlb=1 \\"
    echo "    taskset -c $ISOLATED ./oeme_bench --pin $ISOLATED --ramp --messages 200000 --warmup 3 --repeat 3"
    echo
    echo "  --pin is not optional and taskset does not replace it. isolcpus turns off"
    echo "  load balancing on these cores, so a process merely *confined* to a range"
    echo "  leaves every thread where it was created -- all of them on one core, with"
    echo "  the rest idle. Under a spinning wait strategy that is a five hundredfold"
    echo "  collapse, not a slowdown. --pin gives each stage a core of its own."
    echo
    echo "  Verify while it runs:  ps -eLo psr,comm | grep ec-"
else
    echo "  add this to the kernel command line, reboot, and run this script again:"
    echo "    nosmt isolcpus=nohz,domain,$SUGGEST nohz_full=$SUGGEST rcu_nocbs=$SUGGEST idle=poll"
fi
