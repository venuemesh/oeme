#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Builds the suite as a release is built (pgo.sh: g++, venue profile, LTO, hardening) and runs it.
# ./dev.sh tools/ci/release-tests.sh [ctest args]; env RELEASE_TESTS_PROFILE, _ARGS, _JOBS.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DIR="${ROOT}/build/release-tests"
OUT="${ROOT}/build/release-tests-pgo"
JOBS="${RELEASE_TESTS_JOBS:-$(nproc)}"

echo "== the release build of the tests (pgo.sh: g++, the venue's profile, LTO, hardening)"
if ! PGO_OUT="$OUT" PGO_GEN_DIR="${ROOT}/build/release-tests-gen" PGO_USE_DIR="$DIR" \
     PGO_PROFILE="${RELEASE_TESTS_PROFILE:-}" PGO_TARGETS=all \
     PGO_USE_ARGS="-DOEME_BUILD_TESTS=ON ${RELEASE_TESTS_ARGS:-}" \
     "${ROOT}/bench/scripts/pgo.sh"; then
    for log in gen.configure gen.build train use.configure use.build; do
        if [[ -s "${OUT}/${log}.log" ]]; then
            echo "---- ${OUT}/${log}.log (its end)"
            tail -40 "${OUT}/${log}.log"
        fi
    done
    echo "release-tests: the build failed" >&2
    exit 2
fi
if ! grep -Eq '^OEME_PGO:[A-Z]+=USE$' "${DIR}/CMakeCache.txt" \
   || ! grep -Eq '^OEME_BUILD_TESTS:[A-Z]+=ON$' "${DIR}/CMakeCache.txt"; then
    echo "release-tests: ${DIR} is not a build from the profile with the tests" >&2
    exit 2
fi

echo "== the suite"
if ! ctest --test-dir "$DIR" -j "$JOBS" --timeout 300 --output-on-failure --no-tests=error \
     --output-junit "${ROOT}/build/release-tests.junit.xml" "$@"; then
    echo "release-tests: tests failed (build/release-tests.junit.xml)" >&2
    exit 1
fi
echo "release-tests: the suite passed in the release build"
