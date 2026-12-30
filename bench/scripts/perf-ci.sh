#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# A performance regression check of the working tree against a commit, end to end.
#
#   bench/scripts/perf-ci.sh BASE_REF USER@HOST [ROUNDS]
#
# Builds the release binary (bench/scripts/pgo.sh, static) of BASE_REF, in a git worktree of its
# own, and of the working tree, BUILDS of each (default 2: two PGO builds of one code differ ~1%);
# copies them to the bench host USER@HOST (ssh key in BENCH_KEY, default ~/.ssh/id_ed25519) as
# oeme_bench.base1, .base2, .cand1, .cand2; and runs bench/scripts/perf-check.sh there with ROUNDS
# (default 6). Its exit status is perf-check's: 0 no regression, 1 a regression, 2 a usage error.
# HOST `local` runs perf-check here, without ssh, as a CI job on the bench host itself would.
# perf-check's latency check (the core's latency targets) runs too;
# LATENCY, LAT_RATE, LAT_RUNS, LAT_P99_US and LAT_P999_US are passed on to it.
#
# Run from the repository root on the development machine (it uses ./dev.sh for the builds). The
# host must pass bench/scripts/host-check.sh. tools/ci/perf-nightly.sh runs it as a nightly job;
# by hand it is the same check.
set -euo pipefail

if [[ $# -lt 2 ]]; then
    sed -n '3,20p' "$0"
    exit 2
fi
BASE_REF=$1
HOST=$2
ROUNDS=${3:-6}
BUILDS=${BUILDS:-2}
KEY=${BENCH_KEY:-$HOME/.ssh/id_ed25519}
ROOT=$(pwd)
WORK=$(mktemp -d)
trap 'git -C "$ROOT" worktree remove --force "$WORK/base" > /dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

git -C "$ROOT" worktree add --detach "$WORK/base" "$BASE_REF" > /dev/null
# The dependencies the build fetched once, so that the worktree builds offline as the tree does.
mkdir -p "$WORK/base/build"
cp -r "$ROOT/build/_deps-shared" "$WORK/base/build/"

build() {
    local tree=$1 name=$2
    echo "== build $name ($(date +%T))"
    # An older BASE_REF has its pgo.sh in bench/.
    local pgo=bench/scripts/pgo.sh
    [ -f "$tree/$pgo" ] || pgo=bench/pgo.sh
    (cd "$tree" && ./dev.sh bash -c "PGO_STATIC=1 bash $pgo" > "$WORK/$name.log" 2>&1) || {
        echo "build $name failed:"; tail -20 "$WORK/$name.log"; exit 2; }
    cp "$tree/build/pgo-use/bench/oeme_bench" "$WORK/oeme_bench.$name"
}
base=() cand=()
for ((i = 1; i <= BUILDS; i++)); do
    build "$WORK/base" "base$i"
    build "$ROOT" "cand$i"
    base+=("base$i"); cand+=("cand$i")
done

lat_env="LATENCY=${LATENCY:-1} LAT_RATE=${LAT_RATE:-1000000} LAT_RUNS=${LAT_RUNS:-3}"
lat_env+=" LAT_P99_US=${LAT_P99_US:-2} LAT_P999_US=${LAT_P999_US:-5}"

set +e
if [[ "$HOST" == local ]]; then
    cp "$ROOT/bench/scripts/perf-check.sh" "$WORK/"
    (cd "$WORK" && for b in "${base[@]}" "${cand[@]}"; do ln -sf "oeme_bench.$b" "$b"; done \
        && env $lat_env bash perf-check.sh "$(IFS=,; echo "${base[*]}")" "$(IFS=,; echo "${cand[*]}")" "$ROUNDS")
    status=$?
else
    scp -q -i "$KEY" "$WORK"/oeme_bench.* "$ROOT/bench/scripts/perf-check.sh" "$HOST:"
    ssh -i "$KEY" "$HOST" "chmod +x oeme_bench.* perf-check.sh; for b in ${base[*]} ${cand[*]}; do ln -sf oeme_bench.\$b \$b; done"
    ssh -i "$KEY" "$HOST" "env $lat_env bash perf-check.sh $(IFS=,; echo "${base[*]}") $(IFS=,; echo "${cand[*]}") $ROUNDS"
    status=$?
fi
set -e
echo "perf-check exit status $status"
exit $status
