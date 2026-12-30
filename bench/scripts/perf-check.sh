#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# A performance regression check of one build against another, on a bench host.
#
#   bench/scripts/perf-check.sh BASE CANDIDATE [ROUNDS]
#
# BASE and CANDIDATE are oeme_bench binaries -- two release builds (bench/scripts/pgo.sh), the
# base the one the candidate must not be slower than. Run on the bench host, from the folder that
# holds them, with the host set up as bench/scripts/host-check.sh checks. Each round runs both, in
# an order that alternates, on a fixed configuration (the venue, 2 risk x 4 matching on CPUs 8-15,
# batches of 64, busy polling, journal off), and then the matching shards alone; five measured
# runs each, the median kept. ROUNDS defaults to 6.
#
# A difference is a regression when the candidate's median of medians is below the base's by more
# than THRESHOLD percent (default 1.5) AND it is lower in at least all but one of the rounds; a
# difference inside the spread of two builds of the same code (~1%) is not one. Exit status: 0 no
# regression, 1 a regression, 2 a usage error.
# The raw numbers of every run are printed, so that the verdict can be checked.
#
# Two builds a side make a verdict sound (PGO builds of one code differ by ~1%): give two of each,
# comma-separated, `perf-check.sh a1,a2 b1,b2`, and the rounds rotate through all four.
#
# Then the core's latency targets: each candidate build runs the same
# configuration paced at LAT_RATE commands a second (default 1000000), LAT_RUNS times (default 3),
# and the median of the runs' p99 and p99.9 must be at most LAT_P99_US (default 2) and LAT_P999_US
# (default 5) microseconds. Above either is a failure, exit status 1, reported as LATENCY. LATENCY=0
# skips it. The targets are the in-process core's; the network's are not checked here.
#
# The CPUs suit a host with 16: CPUS (default 7-15) bounds every run, PIN (default 8-15,7) gives
# the stage threads (as cpu.stages: grouping, risk, matching, results) and MATCHING_PIN (default
# 11,12,13,14) the shards when run alone.
set -euo pipefail

if [[ $# -lt 2 ]]; then
    sed -n '3,32p' "$0"
    exit 2
fi
IFS=, read -r -a BASE <<< "$1"
IFS=, read -r -a CAND <<< "$2"
ROUNDS=${3:-6}
THRESHOLD=${THRESHOLD:-1.5}
CPUS=${CPUS:-7-15}
PIN=${PIN:-8-15,7}
MATCHING_PIN=${MATCHING_PIN:-11,12,13,14}
E=(sudo env GLIBC_TUNABLES=glibc.malloc.hugetlb=1 taskset -c "$CPUS")
VENUE=(--rate 0 --pin "$PIN" --venue --risk 2 --matching 4 --batch 64 --wait busy)
MATCHING=(--matching-only --venue --matching 4 --pin "$MATCHING_PIN" --messages 2000000)
LATENCY=${LATENCY:-1}
LAT_RATE=${LAT_RATE:-1000000}
LAT_RUNS=${LAT_RUNS:-3}
LAT_P99_US=${LAT_P99_US:-2}
LAT_P999_US=${LAT_P999_US:-5}
PACED=(--rate "$LAT_RATE" --pin "$PIN" --venue --risk 2 --matching 4 --batch 64 --wait busy)

ALL=("${BASE[@]}" "${CAND[@]}")
n=${#ALL[@]}
out=$(mktemp)
for mode in venue matching; do
    for ((i = 0; i < ROUNDS; i++)); do
        for ((k = 0; k < n; k++)); do
            b=${ALL[$(((i + k) % n))]}
            side=base
            for c in "${CAND[@]}"; do [[ "$c" == "$b" ]] && side=candidate; done
            if [[ $mode == venue ]]; then args=("${VENUE[@]}"); else args=("${MATCHING[@]}"); fi
            rate=$("${E[@]}" "./$b" "${args[@]}" 2>&1 | grep -E '^  throughput' | awk '{print $2}')
            printf '%s %d %s %s %s\n' "$mode" "$i" "$side" "$b" "$rate" | tee -a "$out"
        done
    done
done

verdict=0
for mode in venue matching; do
    awk -v mode="$mode" -v threshold="$THRESHOLD" '
        $1 == mode { sum[$3, $2] += $5; cnt[$3, $2]++; all[$3] = all[$3] " " $5; rounds[$2] = 1 }
        function median(list,   a, m, i, j, t) {
            m = split(list, a, " ")
            for (i = 1; i <= m; i++) for (j = i + 1; j <= m; j++) if (a[j] < a[i]) { t = a[i]; a[i] = a[j]; a[j] = t }
            return m % 2 ? a[(m + 1) / 2] : (a[m / 2] + a[m / 2 + 1]) / 2
        }
        END {
            lower = 0; total = 0
            for (r in rounds) {
                total++
                if (sum["candidate", r] / cnt["candidate", r] < sum["base", r] / cnt["base", r]) lower++
            }
            b = median(all["base"]); c = median(all["candidate"])
            change = (c / b - 1) * 100
            regressed = change < -threshold && lower >= total - 1
            printf "%-8s base %.2f  candidate %.2f  %+.2f%%  candidate lower in %d of %d rounds  %s\n",
                   mode, b, c, change, lower, total, regressed ? "REGRESSION" : "ok"
            exit regressed ? 1 : 0
        }' "$out" || verdict=1
done
rm -f "$out"

if [[ "$LATENCY" != 0 ]]; then
    # A paced run's row: rate, achieved, p50 p90 p95 p99 p99.9 p99.99 worst, then "(us)".
    lat=$(mktemp)
    for b in "${CAND[@]}"; do
        for ((i = 0; i < LAT_RUNS; i++)); do
            row=$("${E[@]}" "./$b" "${PACED[@]}" 2>&1 | grep -E '^ +[0-9]+K .*\(us\)$' | head -1 || true)
            if [[ -z "$row" ]]; then
                echo "latency  $b run $i: no latency row in the output"
                verdict=1
                continue
            fi
            printf 'latency %d %s %s\n' "$i" "$b" "$(awk '{print $6, $7}' <<< "$row")" | tee -a "$lat"
        done
    done
    awk -v p99="$LAT_P99_US" -v p999="$LAT_P999_US" -v rate="$LAT_RATE" '
        { a = a " " $4; b = b " " $5 }
        function median(list,   v, m, i, j, t) {
            m = split(list, v, " ")
            for (i = 1; i <= m; i++) for (j = i + 1; j <= m; j++) if (v[j] + 0 < v[i] + 0) { t = v[i]; v[i] = v[j]; v[j] = t }
            return m % 2 ? v[(m + 1) / 2] : (v[m / 2] + v[m / 2 + 1]) / 2
        }
        END {
            if (NR == 0) { print "latency  no runs"; exit 1 }
            m99 = median(a); m999 = median(b)
            failed = m99 > p99 || m999 > p999
            printf "latency  at %d/s  p99 %.2f us (target %s)  p99.9 %.2f us (target %s)  %s\n",
                   rate, m99, p99, m999, p999, failed ? "LATENCY" : "ok"
            exit failed ? 1 : 0
        }' "$lat" || verdict=1
    rm -f "$lat"
fi
exit $verdict
