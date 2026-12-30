#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Writes under build/coverage/ the lines and branches of the core no test runs; in the dev image:
# coverage.sh [MODULE...] (default persistence replication node); REPORT_ONLY=1 reuses the profiles.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BUILD="${BUILD:-$ROOT/build/clang-cov}"
OUT="$ROOT/build/coverage"
MODULES=("$@")
[ ${#MODULES[@]} -eq 0 ] && MODULES=(persistence replication node)

if [ -z "${REPORT_ONLY:-}" ]; then
    cmake -S "$ROOT" -B "$BUILD" -G Ninja \
        -DCMAKE_BUILD_TYPE=Debug \
        -DCMAKE_C_COMPILER=clang-19 -DCMAKE_CXX_COMPILER=clang++-19 \
        -DOEME_ENABLE_COVERAGE=ON \
        -DOEME_BUILD_BENCH=OFF > "$BUILD.configure.log"
    cmake --build "$BUILD" > "$BUILD.build.log"

    rm -rf "$OUT" "$BUILD/profiles"
    mkdir -p "$OUT" "$BUILD/profiles"
    # %p: one file per process, since ctest runs many at once; %m: per binary.
    (cd "$BUILD" && LLVM_PROFILE_FILE="$BUILD/profiles/%m-%p.profraw" ctest -j"$(nproc)" --timeout 600 \
        > "$OUT/ctest.log" 2>&1) || echo "some tests failed (build/coverage/ctest.log); the report covers what ran"
fi

llvm-profdata-19 merge -sparse "$BUILD"/profiles/*.profraw -o "$BUILD/all.profdata"

# Each test binary links the core, so each is an object of the report: llvm-cov takes the first
# as its own argument, before any source files, and the rest as -object.
objects=()
while IFS= read -r binary; do
    if [ ${#objects[@]} -eq 0 ]; then
        objects+=("$binary")
    else
        objects+=(-object "$binary")
    fi
done < <(find "$BUILD/test" "$BUILD/fuzz" -type f -perm -u+x \( -name '*_test' -o -name '*_fuzz' \) | sort)

ignore='(_deps|/test/|/fuzz/|/bench/)'
llvm-cov-19 report "${objects[@]}" -instr-profile="$BUILD/all.profdata" \
    -ignore-filename-regex="$ignore" > "$OUT/summary.txt"
llvm-cov-19 show "${objects[@]}" -instr-profile="$BUILD/all.profdata" \
    -ignore-filename-regex="$ignore" -format=html -show-branches=count -output-dir="$OUT/html" > /dev/null

for module in "${MODULES[@]}"; do
    # Only what is missed: a line with a zero count, or a branch taken one way only.
    llvm-cov-19 show "${objects[@]}" -instr-profile="$BUILD/all.profdata" \
        -show-branches=count -show-line-counts-or-regions \
        $(find "$ROOT/src/core/$module" -name '*.cpp' -o -name '*.hpp' | sort) -ignore-filename-regex="$ignore" \
        | grep -E '^ *[0-9]+\| *0\||Branch \(.*\[True: 0|False: 0\]|^/' > "$OUT/uncovered-$module.txt" || true
done
echo "build/coverage/summary.txt, build/coverage/uncovered-*.txt, build/coverage/html/index.html"
