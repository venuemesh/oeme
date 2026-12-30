#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Fuzzes every libFuzzer target, or those named, its corpus kept in CORPUS (default fuzz/corpus).
# Env: SECONDS_EACH (600), WORKERS (4), TOTAL_SECONDS (0: one round), MERGE (1), BUILD.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BUILD="${BUILD:-$ROOT/build/clang-fuzz}"
SECONDS_EACH="${SECONDS_EACH:-600}"
WORKERS="${WORKERS:-4}"
TOTAL_SECONDS="${TOTAL_SECONDS:-0}"
CORPUS="${CORPUS:-$ROOT/fuzz/corpus}"
SEEDS="$ROOT/test/fuzz/corpus"
MERGE="${MERGE:-1}"

if [ $# -gt 0 ]; then
    TARGETS=("$@")
else
    mapfile -t TARGETS < <(sed -n "/^set(oeme_fuzz_targets/,/)/p" "$ROOT/fuzz/CMakeLists.txt" | grep -oE "\b[a-z_]+_fuzz\b")
fi

cmake -S "$ROOT" -B "$BUILD" -G Ninja \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_C_COMPILER=clang-19 -DCMAKE_CXX_COMPILER=clang++-19 \
    -DOEME_ENABLE_SANITIZERS=ON \
    -DOEME_BUILD_FUZZERS=ON \
    -DOEME_BUILD_BENCH=OFF > "$BUILD.configure.log"
cmake --build "$BUILD" --target "${TARGETS[@]}" > "$BUILD.build.log"

found=()
run_target() {
    local target=$1 seconds=$2
    local name="${target%_fuzz}"
    local corpus="$CORPUS/$name"
    local findings="$ROOT/build/fuzz-findings/$name"
    mkdir -p "$corpus" "$findings"
    local inputs=("$corpus")
    [ -d "$SEEDS/$name" ] && inputs+=("$SEEDS/$name")
    echo "== $target: ${seconds} s, ${WORKERS} workers ($(date +%T))"
    if ! (cd "$findings" && ASAN_OPTIONS=abort_on_error=1 UBSAN_OPTIONS=abort_on_error=1:print_stacktrace=1 \
            "$BUILD/fuzz/$target" -max_total_time="$seconds" -jobs="$WORKERS" -workers="$WORKERS" \
            -artifact_prefix="$findings/" "${inputs[@]}" >> "$findings/run.log" 2>&1); then
        found+=("$target")
    fi
    if compgen -G "$findings/crash-*" > /dev/null || compgen -G "$findings/timeout-*" > /dev/null \
            || compgen -G "$findings/oom-*" > /dev/null; then
        found+=("$target")
    fi
}

merge_target() {
    local target=$1
    local name="${target%_fuzz}"
    local corpus="$CORPUS/$name"
    local fresh="$CORPUS/$name.merging"
    rm -rf "$fresh"
    mkdir -p "$fresh"
    if "$BUILD/fuzz/$target" -merge=1 "$fresh" "$corpus" > "$ROOT/build/fuzz-findings/$name/merge.log" 2>&1; then
        rm -rf "$corpus"
        mv "$fresh" "$corpus"
        echo "   $target: corpus $(find "$corpus" -type f | wc -l) inputs after the merge"
    else
        rm -rf "$fresh"
        echo "   $target: the merge failed; the corpus is left as it was"
    fi
}

start=$(date +%s)
round=0
while :; do
    round=$((round + 1))
    for target in "${TARGETS[@]}"; do
        seconds=$SECONDS_EACH
        if [ "$TOTAL_SECONDS" -gt 0 ]; then
            left=$((start + TOTAL_SECONDS - $(date +%s)))
            [ "$left" -le 0 ] && break 2
            [ "$left" -lt "$seconds" ] && seconds=$left
        fi
        run_target "$target" "$seconds"
    done
    if [ "$TOTAL_SECONDS" -le 0 ] || [ ${#found[@]} -ne 0 ]; then
        break
    fi
    echo "== round $round done ($(date +%T))"
done

if [ "$MERGE" = 1 ]; then
    for target in "${TARGETS[@]}"; do
        merge_target "$target"
    done
fi

if [ ${#found[@]} -ne 0 ]; then
    echo "found something: $(printf '%s\n' "${found[@]}" | sort -u | tr '\n' ' ')(build/fuzz-findings/)"
    exit 1
fi
echo "nothing found"
