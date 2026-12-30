#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs tests many times under load and says which fail, how often, and whether they pass alone.
# Run it where the tests are built, in the
# development container:
#
#   ./dev.sh tools/ci/flaky.sh [--build-dir DIR] [--rounds N] [--jobs J] [--load K] [--timeout S]
#                              [--out DIR] (--watch | -R REGEX | -L LABEL) [ctest args]
#
#   --build-dir  the build tree (default build/gcc-debug)
#   --rounds     how many times the selection runs (default 20)
#   --jobs       ctest -j (default: the CPUs)
#   --load       busy loops beside the tests, so that they run on a loaded host (default: half
#                the CPUs; 0 for none)
#   --timeout    per test, seconds (default 600)
#   --out        where the logs and the summary go (default build/flaky)
#   --watch      the tests of tools/ci/flaky-watch.txt
#   --select WORDS
#                the selection as one argument, split at blanks and never expanded as a file
#                pattern: what a CI variable holds ("--watch", "-R Overload.*"), quoted
#   anything else is ctest's: -R, -E, -L, -LE, ...
#
# Each round runs the whole selection at once with ctest -j; a failure is kept with its output
# (round-N.log). After the rounds, each test that failed is run alone three times: one that passes
# all three is flaky under load, one that fails alone is broken. summary.{md,tsv} say it per test.
#
# Exit status: 0 nothing failed; 1 only tests that pass alone failed; 2 a test fails alone too, or
# the run could not be made.
set -euo pipefail

BUILD=build/gcc-debug
ROUNDS=20
JOBS=$(nproc)
LOAD=$(( $(nproc) / 2 ))
TIMEOUT=600
OUT=build/flaky
WATCH=0
SELECT=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --build-dir) BUILD=$2; shift 2 ;;
        --rounds) ROUNDS=$2; shift 2 ;;
        --jobs) JOBS=$2; shift 2 ;;
        --load) LOAD=$2; shift 2 ;;
        --timeout) TIMEOUT=$2; shift 2 ;;
        --out) OUT=$2; shift 2 ;;
        --watch) WATCH=1; shift ;;
        --select)
            read -r -a words <<< "$2"
            for word in "${words[@]}"; do
                if [[ "$word" == --watch ]]; then WATCH=1; else SELECT+=("$word"); fi
            done
            shift 2 ;;
        -h|--help) sed -n '3,30p' "$0"; exit 0 ;;
        *) SELECT+=("$1"); shift ;;
    esac
done

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ $WATCH -eq 1 ]]; then
    patterns=$(grep -v '^[[:space:]]*\(#\|$\)' "$HERE/flaky-watch.txt" | paste -sd '|' -)
    SELECT+=(-R "$patterns")
fi
if [[ ${#SELECT[@]} -eq 0 ]]; then
    echo "flaky.sh: say which tests: --watch, -R REGEX or -L LABEL" >&2
    exit 2
fi
if [[ ! -f "$BUILD/CTestTestfile.cmake" ]]; then
    echo "flaky.sh: $BUILD is not a build tree with tests" >&2
    exit 2
fi
mkdir -p "$OUT"
rm -f "$OUT"/round-*.log "$OUT"/alone-*.log "$OUT"/summary.* "$OUT"/failures.txt

hogs=()
stop_hogs() {
    if [[ ${#hogs[@]} -gt 0 ]]; then
        kill "${hogs[@]}" 2>/dev/null || true
        wait "${hogs[@]}" 2>/dev/null || true
    fi
    hogs=()
}
trap stop_hogs EXIT
for (( i = 0; i < LOAD; i++ )); do
    ( while :; do :; done ) &
    hogs+=($!)
done

listed=$(ctest --test-dir "$BUILD" -N "${SELECT[@]}" | sed -n 's/^Total Tests: //p')
echo "flaky.sh: ${listed:-0} tests, $ROUNDS rounds, -j$JOBS, $LOAD busy loops; logs in $OUT"
if [[ "${listed:-0}" -eq 0 ]]; then
    echo "flaky.sh: the selection names no test" >&2
    exit 2
fi

failed_log="$BUILD/Testing/Temporary/LastTestsFailed.log"
began=$(date +%s)
for (( round = 1; round <= ROUNDS; round++ )); do
    rm -f "$failed_log"
    if ctest --test-dir "$BUILD" -j "$JOBS" --timeout "$TIMEOUT" --output-on-failure \
            "${SELECT[@]}" > "$OUT/round-$round.log" 2>&1; then
        echo "  round $round: passed"
        rm -f "$OUT/round-$round.log"
        continue
    fi
    if [[ -s "$failed_log" ]]; then
        # "<index>:<name>" a line
        cut -d: -f2- "$failed_log" | sed "s/^/$round\t/" >> "$OUT/failures.txt"
        echo "  round $round: $(wc -l < "$failed_log") failed: $(cut -d: -f2- "$failed_log" | paste -sd ' ' -)"
    else
        echo "  round $round: ctest failed with no test named; see $OUT/round-$round.log"
        printf '%s\t%s\n' "$round" "(ctest itself)" >> "$OUT/failures.txt"
    fi
done
stop_hogs
elapsed=$(( $(date +%s) - began ))

{
    echo "# Flaky tests: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo
    echo "$(git rev-parse --short HEAD 2>/dev/null || echo '?') in $BUILD; ${listed} tests, $ROUNDS rounds"
    echo "at -j$JOBS beside $LOAD busy loops, ${elapsed} s."
    echo
} > "$OUT/summary.md"
printf 'test\tfailed\trounds\talone\tverdict\n' > "$OUT/summary.tsv"

status=0
if [[ ! -s "$OUT/failures.txt" ]]; then
    echo "Every round passed." >> "$OUT/summary.md"
    echo "flaky.sh: every round passed"
    exit 0
fi

echo "| Test | Failed | Alone (3 runs) | Verdict |" >> "$OUT/summary.md"
echo "|---|---|---|---|" >> "$OUT/summary.md"
index=0
while IFS= read -r name; do
    count=$(awk -F'\t' -v n="$name" '$2 == n' "$OUT/failures.txt" | wc -l)
    passes=0
    verdict="flaky under load"
    if [[ "$name" == "(ctest itself)" ]]; then
        verdict="see the round's log"
        status=2
    else
        index=$(( index + 1 ))
        exact="^$(printf '%s' "$name" | sed 's/[][\.*^$+?()|]/\\&/g')\$"
        for (( run = 1; run <= 3; run++ )); do
            if ctest --test-dir "$BUILD" --timeout "$TIMEOUT" --output-on-failure -R "$exact" \
                    >> "$OUT/alone-$index.log" 2>&1 < /dev/null; then
                passes=$(( passes + 1 ))
            fi
        done
        if [[ $passes -lt 3 ]]; then
            verdict="fails alone"
            status=2
        elif [[ $status -eq 0 ]]; then
            status=1
        fi
    fi
    echo "| \`$name\` | $count of $ROUNDS | $passes of 3 passed | $verdict |" >> "$OUT/summary.md"
    printf '%s\t%s\t%s\t%s\t%s\n' "$name" "$count" "$ROUNDS" "$passes" "$verdict" >> "$OUT/summary.tsv"
done < <(cut -f2 "$OUT/failures.txt" | sort | uniq -c | sort -rn | sed 's/^ *[0-9]* //')

cat "$OUT/summary.md"
exit $status
