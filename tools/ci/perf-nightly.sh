#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Nightly perf check on the bench host's runner: HEAD against the last commit that passed here.
# Env: PERF_STATE (last passed), PERF_BASE_REF (no state: HEAD~1), PERF_LOCK, PERF_ROUNDS.
set -euo pipefail

STATE=${PERF_STATE:-$HOME/.oeme-perf/last-passed}
LOCK=${PERF_LOCK:-/tmp/oeme-bench.lock}
HEAD=$(git rev-parse HEAD)
BASE=${PERF_BASE_REF:-HEAD~1}
if [[ -s "$STATE" ]] && git cat-file -e "$(cat "$STATE")^{commit}" 2>/dev/null; then
    BASE=$(cat "$STATE")
fi
if [[ "$(git rev-parse "$BASE")" == "$HEAD" ]]; then
    echo "perf-nightly: $HEAD was measured already"
    exit 0
fi
echo "perf-nightly: $(git rev-parse --short "$BASE") -> $(git rev-parse --short HEAD)"

# The dependencies the worktree of the base copies (perf-ci.sh): a configure fetches them.
./dev.sh cmake --preset gcc-release > /dev/null

exec 9> "$LOCK"
flock 9
set +e
bench/scripts/perf-ci.sh "$BASE" local "${PERF_ROUNDS:-6}"
status=$?
set -e
if [[ $status -eq 0 ]]; then
    mkdir -p "$(dirname "$STATE")"
    echo "$HEAD" > "$STATE"
fi
exit $status
