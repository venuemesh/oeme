#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# A long run under systemd, on the bench host.
#
#   soak.sh install                      install oeme-soak@.service (needs sudo)
#   soak.sh start NAME BINARY [ARGS...]  prepare NAME's folder and start the run as oeme-soak@NAME
#   soak.sh status NAME                  the unit's state and the run's last lines
#   soak.sh stop NAME                    stop the run; after.sh still records how it ended
# Reads SOAK_ROOT (~/soak) and TASKSET (0-15); the run is root's, as perf-check.sh's runs are.
set -euo pipefail

ROOT=${SOAK_ROOT:-$HOME/soak}
TASKSET=${TASKSET:-0-15}
HERE=$(cd "$(dirname "$0")" && pwd)
LINKS=/var/lib/oeme-soak

usage() { sed -n '4,9p' "$0"; exit 2; }

drives() {
    echo "== $(date -Is)"
    if command -v nvme > /dev/null; then
        for dev in /dev/nvme[0-9]; do
            [ -e "$dev" ] || continue
            echo "-- $dev $(cat "/sys/class/nvme/$(basename "$dev")/model" 2> /dev/null | xargs)"
            sudo nvme smart-log "$dev" 2>&1 || true
        done
    else
        echo "nvme-cli is not installed: no written-data counter (sudo apt-get install nvme-cli)"
    fi
    echo "-- /proc/diskstats"
    grep -E ' nvme[0-9]+n[0-9]+ ' /proc/diskstats || true
}

case ${1:-} in
install)
    sudo install -m 0644 "$HERE/oeme-soak@.service" /etc/systemd/system/oeme-soak@.service
    sudo mkdir -p "$LINKS"
    sudo systemctl daemon-reload
    echo "installed oeme-soak@.service"
    ;;

start)
    [ $# -ge 3 ] || usage
    name=$2 bin=$3
    shift 3
    [[ $name =~ ^[A-Za-z0-9._-]+$ ]] || { echo "NAME: letters, digits, '.', '_' and '-'"; exit 2; }
    [ -x "$bin" ] || { echo "no binary at $bin"; exit 2; }
    [ -f /etc/systemd/system/oeme-soak@.service ] || { echo "run '$0 install' first"; exit 2; }
    if systemctl is-active --quiet "oeme-soak@$name"; then
        echo "oeme-soak@$name is running"; exit 1
    fi
    dir=$ROOT/$name
    [ -e "$dir" ] && { echo "$dir exists: a run's folder is never reused"; exit 1; }
    mkdir -p "$dir"
    cp "$bin" "$dir/oeme_bench"
    {
        echo "started by $(id -un) on $(hostname) at $(date -Is)"
        printf 'taskset -c %s ./oeme_bench' "$TASKSET"
        printf ' %q' "$@"
        printf ' --set report.json=%q\n' "$dir/report.json"
    } > "$dir/command.txt"
    {
        echo "== $(date -Is) $(hostname)"
        uname -a
        echo "cmdline: $(cat /proc/cmdline)"
        lscpu | grep -E 'Model name|^CPU\(s\)|On-line|Thread|MHz' || true
        free -g
        df -h "$dir"
        echo "the run's folder is on $(findmnt -n -o SOURCE --target "$dir")"
        for cpu in 8 15; do
            echo "cpu$cpu governor $(cat /sys/devices/system/cpu/cpu$cpu/cpufreq/scaling_governor 2> /dev/null)"
        done
        if [ -x "$HERE/host-check.sh" ]; then
            echo "== host-check.sh"
            "$HERE/host-check.sh" 2>&1 || true
        fi
    } > "$dir/host.txt"
    {
        sha256sum "$dir/oeme_bench"
        ls -l --time-style=full-iso "$bin"
    } > "$dir/build.txt"
    drives > "$dir/drive-before.txt"

    {
        echo '#!/bin/bash'
        echo "cd $(printf '%q' "$dir")"
        echo 'echo "== started $(date -Is)" >> output.txt'
        printf 'exec env GLIBC_TUNABLES=glibc.malloc.hugetlb=1 taskset -c %q ./oeme_bench' "$TASKSET"
        printf ' %q' "$@"
        printf ' --set report.json=%q >> output.txt 2>&1\n' "$dir/report.json"
    } > "$dir/run.sh"
    {
        echo '#!/bin/bash'
        echo "cd $(printf '%q' "$dir")"
        echo '{ echo "ended $(date -Is)"; echo "result ${SERVICE_RESULT:-}"; echo "exit ${EXIT_CODE:-} ${EXIT_STATUS:-}"; } > exit.txt'
        declare -f drives
        echo 'drives > drive-after.txt'
        echo "chown -R $(id -u):$(id -g) ."
    } > "$dir/after.sh"
    sudo ln -sfn "$dir" "$LINKS/$name"
    sudo systemctl start "oeme-soak@$name"
    echo "started oeme-soak@$name; its folder is $dir"
    ;;

status)
    [ $# -ge 2 ] || usage
    name=$2
    systemctl status --no-pager --lines=0 "oeme-soak@$name" || true
    dir=$ROOT/$name
    [ -f "$dir/exit.txt" ] && cat "$dir/exit.txt"
    [ -f "$dir/output.txt" ] && tail -n 5 "$dir/output.txt"
    ;;

stop)
    [ $# -ge 2 ] || usage
    sudo systemctl stop "oeme-soak@$2"
    ;;

*)
    usage
    ;;
esac
