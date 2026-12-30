#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Every configuration that must be green: ./dev.sh ./ci.sh [--fresh] [--only STEP]...
# --fresh deletes each build folder first; STEP is one of STEPS below; JUnit goes to build/.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FAILED=()
FRESH=0
ONLY=()
while [ $# -gt 0 ]; do
    case "$1" in
        --fresh) FRESH=1 ;;
        --only) ONLY+=("${2:?--only needs a step}"); shift ;;
        *) echo "ci.sh: unknown argument $1" >&2; exit 2 ;;
    esac
    shift
done
STEPS=" tree observability gcc-debug consumer gcc-release clang-debug clang-release clang-tidy clang-asan clang-tsan "
for step in "${ONLY[@]}"; do
    if [[ "$STEPS" != *" $step "* ]]; then
        echo "ci.sh: no step $step; the steps are:$STEPS" >&2
        exit 2
    fi
done
want() {
    [ ${#ONLY[@]} -eq 0 ] && return 0
    local step
    for step in "${ONLY[@]}"; do
        [ "$step" = "$1" ] && return 0
    done
    return 1
}

run_config() {
    local name="$1"
    local dir="${ROOT}/build/${name}"
    want "$name" || return 0

    [ "$FRESH" = "1" ] && rm -rf "$dir"

    echo
    echo "=============================================================="
    echo "  ${name}"
    echo "=============================================================="

    if ! cmake --preset "$name" > "${dir}.configure.log" 2>&1; then
        tail -30 "${dir}.configure.log"
        FAILED+=("${name} (configure)")
        return
    fi

    if ! cmake --build --preset "$name"; then
        FAILED+=("${name} (build)")
        return
    fi

    if ! ctest --preset "$name" --output-junit "${dir}.junit.xml"; then
        FAILED+=("${name} (test)")
        return
    fi
}

cd "$ROOT"
mkdir -p "${ROOT}/build"

if want tree; then
    echo
    echo "=============================================================="
    echo "  tree"
    echo "=============================================================="
    if ! python3 "${ROOT}/tools/check_tree.py"; then
        FAILED+=("tree checks")
    fi
    if ! python3 -m unittest discover -s "${ROOT}/tools/console" -p 'test_*.py'; then
        FAILED+=("scenario console tests")
    fi
fi

if want observability; then
    echo
    echo "=============================================================="
    echo "  observability"
    echo "=============================================================="
    if ! "${ROOT}/tools/ci/observability.sh"; then
        FAILED+=("observability checks")
    fi
fi

run_config gcc-debug

if want consumer; then
echo
echo "=============================================================="
echo "  consumer"
echo "=============================================================="
if ! { rm -rf "${ROOT}/build/gcc-debug-install" "${ROOT}/build/consumer" \
       && cmake --install "${ROOT}/build/gcc-debug" --prefix "${ROOT}/build/gcc-debug-install" > /dev/null \
       && cmake -S "${ROOT}/test/consumer" -B "${ROOT}/build/consumer" -G Ninja \
                -DCMAKE_CXX_COMPILER=g++-14 -DCMAKE_PREFIX_PATH="${ROOT}/build/gcc-debug-install" > /dev/null \
       && cmake --build "${ROOT}/build/consumer" \
       && "${ROOT}/build/consumer/consumer"; }; then
    FAILED+=("consumer of the installed package")
fi
fi

run_config gcc-release

run_config clang-debug

run_config clang-release

if want clang-tidy; then
echo
echo "=============================================================="
echo "  clang-tidy (reported, not yet blocking)"
echo "=============================================================="
run-clang-tidy-19 -p "${ROOT}/build/clang-debug" -quiet "src/core/.*\.cpp$" > "${ROOT}/build/clang-tidy.log" 2>&1 || true
echo "  $(grep 'warning:' "${ROOT}/build/clang-tidy.log" | sort -u | wc -l) distinct warnings, in build/clang-tidy.log"
fi

# Sanitizers under clang: better runtime reports, and each compiler carries a job of its own.
run_config clang-asan

run_config clang-tsan

echo
echo "=============================================================="
if [ ${#FAILED[@]} -eq 0 ]; then
    echo "  all configurations green"
    exit 0
fi
echo "  FAILED: ${#FAILED[@]} configuration(s)"
printf '    - %s\n' "${FAILED[@]}"
exit 1
