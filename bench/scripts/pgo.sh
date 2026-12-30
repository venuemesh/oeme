#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Release build from a venue profile into build/pgo-use; run from the repository root. Reads
# PGO_CXX PGO_PROFILE PGO_TARGETS PGO_USE_ARGS PGO_HARDENING[_ARGS] PGO_STATIC PGO_DPDK PGO_*_DIR.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${PGO_OUT:-${ROOT}/build/pgo}"
GEN_DIR="${PGO_GEN_DIR:-${ROOT}/build/pgo-gen}"
USE_DIR="${PGO_USE_DIR:-${ROOT}/build/pgo-use}"
# g++: the fastest build on the target layout, without the clang build's worst-latency tail.
PGO_CXX="${PGO_CXX:-g++-14}"
case "$PGO_CXX" in
    clang*) PGO_CC="${PGO_CC:-${PGO_CXX/clang++/clang}}"; KIND=clang ;;
    *)      PGO_CC="${PGO_CC:-${PGO_CXX/g++/gcc}}"; KIND=gcc ;;
esac
PROFDATA="${PROFDATA:-llvm-profdata-19}"

common=(-G Ninja -DCMAKE_BUILD_TYPE=Release
        -DCMAKE_C_COMPILER="$PGO_CC" -DCMAKE_CXX_COMPILER="$PGO_CXX"
        -DOEME_BUILD_TESTS=OFF
        -DOEME_HARDENING="${PGO_HARDENING:-ON}")
# To both builds: a profile is read only by objects built with the flags that wrote it.
# shellcheck disable=SC2206 # a list of settings
common+=(${PGO_HARDENING_ARGS:-})
# The profile run does not use DPDK, and it adds code only behind --dpdk.
if [[ "${PGO_DPDK:-0}" == 1 ]]; then
    common+=(-DOEME_DPDK=ON)
fi
if [[ "${PGO_STATIC:-0}" == 1 ]]; then
    common+=(-DCMAKE_EXE_LINKER_FLAGS=-static)
fi
if command -v ccache > /dev/null 2>&1 && [[ "$KIND" == clang ]]; then
    # Not for g++: its per-object counts do not fit an object ccache built with other flags.
    common+=(-DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache)
fi

mkdir -p "$OUT"
if [[ -n "${PGO_PROFILE:-}" ]]; then
    # A kept profile rebuilds a release byte for byte; two trainings differ by ~1%.
    [[ -e "$PGO_PROFILE" ]] || { echo "no profile at $PGO_PROFILE"; exit 2; }
    profile="$(cd "$(dirname "$PGO_PROFILE")" && pwd)/$(basename "$PGO_PROFILE")"
    echo "1-2/3  the kept profile $profile"
elif [[ "$KIND" == clang ]]; then
    mkdir -p "${OUT}/raw"
    rm -f "${OUT}"/raw/*.profraw "${OUT}/venue.profdata"
    profile="${OUT}/venue.profdata"
else
    rm -rf "${OUT}/gcda"
    mkdir -p "${OUT}/gcda"
    profile="${OUT}/gcda"
fi

if [[ -z "${PGO_PROFILE:-}" ]]; then
echo "1/3  instrumented build ($PGO_CXX)"
gen=(-DOEME_PGO=GENERATE)
[[ "$KIND" == gcc ]] && gen+=(-DOEME_PGO_PROFILE="$profile")
# --fresh: a folder configured for the other compiler would lose its cache and be configured
# again without these options -- a Debug build with no profile, silently.
cmake --fresh -S "$ROOT" -B "$GEN_DIR" "${common[@]}" "${gen[@]}" > "${OUT}/gen.configure.log"
cmake --build "$GEN_DIR" --target clean > /dev/null
cmake --build "$GEN_DIR" --target oeme_bench > "${OUT}/gen.build.log"

echo "2/3  training on the venue"
BENCH="${GEN_DIR}/bench/oeme_bench"
[[ "$KIND" == clang ]] && export LLVM_PROFILE_FILE="${OUT}/raw/%p-%m.profraw"
export GLIBC_TUNABLES=glibc.malloc.hugetlb=1
# Unpinned and blocking: the counts do not depend on the CPU, and a small machine stays usable.
"$BENCH" --venue --risk 2 --matching 4 --batch 64 --wait block --rate 0 > "${OUT}/train.log"
if [[ "$KIND" == clang ]]; then
    unset LLVM_PROFILE_FILE
    "$PROFDATA" merge -o "$profile" "${OUT}"/raw/*.profraw
fi
fi

echo "3/3  build from the profile"
# shellcheck disable=SC2086 # a list of settings
cmake --fresh -S "$ROOT" -B "$USE_DIR" "${common[@]}" -DOEME_PGO=USE \
      -DOEME_PGO_PROFILE="$profile" ${PGO_USE_ARGS:-} > "${OUT}/use.configure.log"
# Objects built against an older profile must not be reused.
cmake --build "$USE_DIR" --target clean > /dev/null
PGO_TARGETS="${PGO_TARGETS:-oeme_bench}"
# shellcheck disable=SC2086 # a list of targets
cmake --build "$USE_DIR" --target ${PGO_TARGETS} > "${OUT}/use.build.log"

echo "done: ${PGO_TARGETS} in ${USE_DIR}"
