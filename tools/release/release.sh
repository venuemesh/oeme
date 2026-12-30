#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Builds a release's artifacts, lists them in SHA256SUMS and signs that list.
#
#   tools/release/release.sh [--key KEYID] [--out DIR] [--no-build] [--allow-dirty] [--pgo 0|1]
#
# From the repository's root, on a host with Docker, git, python3 and sha256sum:
#   1. one build of deploy/node/Dockerfile, with COMMIT set: its `artifacts` stage, the stripped
#      binaries and their symbols (the .debug files and build-packages.tsv), exported;
#   2. the node image made from those binaries (--build-context artifacts=...), tagged
#      oeme-node:VERSION and saved as oeme-node-VERSION-image.tar.gz; the binaries and the
#      symbols, with LICENSE, NOTICE and THIRD-PARTY-NOTICES beside them, as
#      oeme-node-VERSION-linux-amd64.tar.gz, once the binaries in the image are
#      checked to be the build's and their build ids to match the symbols' (readelf and objcopy
#      are required: a release whose symbols are not checked is not made);
#   3. the source of the commit, oeme-VERSION-src.tar.gz (git archive);
#   4. the SBOM, oeme-VERSION.cdx.json (tools/release/sbom.py, with the build's packages);
#   5. SHA256SUMS over every file above, and SHA256SUMS.asc, a detached armoured signature by
#      --key (or $RELEASE_GPG_KEY), when one is given. Without a key nothing is signed, and it says
#      so.
# --no-build skips 1-4 and lists and signs what DIR already holds. Archives are written with fixed
# times (the commit's), owners and order, so the same build gives the same bytes.
#
# The output goes to build/release/VERSION unless --out names another folder. Nothing is pushed.

set -euo pipefail

key="${RELEASE_GPG_KEY:-}"
out=""
build=1
allow_dirty=0
pgo=1
while [ $# -gt 0 ]; do
    case "$1" in
        --key) key="$2"; shift 2 ;;
        --out) out="$2"; shift 2 ;;
        --no-build) build=0; shift ;;
        --allow-dirty) allow_dirty=1; shift ;;
        --pgo) pgo="$2"; shift 2 ;;
        -h|--help) sed -n '4,26p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "release.sh: unknown argument $1" >&2; exit 2 ;;
    esac
done

root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"

need() {
    command -v "$1" >/dev/null 2>&1 || { echo "release.sh: missing $1" >&2; exit 2; }
}
need git
need python3
need sha256sum

version="$(sed -n 's/^[[:space:]]*VERSION[[:space:]]\{1,\}\([0-9][0-9.]*\).*/\1/p' CMakeLists.txt | head -n 1)"
[ -n "$version" ] || { echo "release.sh: no VERSION in CMakeLists.txt" >&2; exit 2; }
commit="$(git rev-parse HEAD)"
short="$(git rev-parse --short=12 HEAD)"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
    if [ "$allow_dirty" = 1 ]; then
        echo "release.sh: the tree has changes; the release is of $short with them (--allow-dirty)" >&2
        short="$short-dirty"
    else
        echo "release.sh: the tree has changes; commit them, or pass --allow-dirty" >&2
        exit 1
    fi
fi
export SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct HEAD)}"
out="${out:-build/release/$version}"
mkdir -p "$out"

pack() {
    local archive="$1" dir="$2"
    shift 2
    tar --sort=name --mtime="@$SOURCE_DATE_EPOCH" --owner=0 --group=0 --numeric-owner \
        --pax-option=exthdr.name=%d/PaxHeaders/%f,delete=atime,delete=ctime \
        -C "$dir" -cf - "$@" | gzip -n -9 > "$archive"
}

if [ "$build" = 1 ]; then
    need docker
    # The build ids of the binaries against their symbols' (deploy/node/check-debug-symbols.sh):
    # not optional, so asked for before an hour of building.
    need readelf
    need objcopy
    image="oeme-node:$version"
    stage="$(mktemp -d)"
    trap 'rm -rf "$stage"' EXIT
    echo "== the build (commit $short, PGO=$pgo): binaries and symbols"
    docker build -f deploy/node/Dockerfile --build-arg COMMIT="$short" --build-arg PGO="$pgo" \
        --target artifacts -o "$stage/artifacts" .
    echo "== the image ($image) from those binaries"
    docker build -f deploy/node/Dockerfile --build-context artifacts="$stage/artifacts" \
        -t "$image" .
    container="$(docker create "$image")"
    mkdir -p "$stage/image-bin"
    docker cp "$container:/usr/local/bin/." "$stage/image-bin/" >/dev/null
    docker rm "$container" >/dev/null
    mv "$stage/artifacts/bin" "$stage/bin"
    mv "$stage/artifacts/symbols" "$stage/symbols"
    for binary in "$stage"/bin/*; do
        if ! cmp -s "$binary" "$stage/image-bin/$(basename "$binary")"; then
            echo "release.sh: the image's $(basename "$binary") is not the build's" >&2
            exit 1
        fi
    done

    # The stripped binaries against their symbols, without running them: the core dump check
    # needs the image's Debian (deploy/node/check-debug-symbols.sh).
    deploy/node/check-debug-symbols.sh --no-core --symbols "$stage/symbols" "$stage/bin"

    echo "== the artifacts"
    mkdir -p "$stage/dist/oeme-node-$version"
    cp -R "$stage/bin" "$stage/symbols" "$stage/dist/oeme-node-$version/"
    # The licences travel with the binaries: LZ4's BSD licence requires its text in a binary
    # distribution, and Apache-2.0 requires LICENSE and NOTICE.
    for notice in LICENSE NOTICE THIRD-PARTY-NOTICES; do
        cp "$notice" "$stage/dist/oeme-node-$version/"
    done
    pack "$out/oeme-node-$version-linux-amd64.tar.gz" "$stage/dist" "oeme-node-$version"
    docker save "$image" | gzip -n -9 > "$out/oeme-node-$version-image.tar.gz"
    docker image inspect --format '{{.Id}}' "$image" > "$out/oeme-node-$version-image.id"
    git archive --format=tar --prefix="oeme-$version/" "$commit" \
        | gzip -n -9 > "$out/oeme-$version-src.tar.gz"
    python3 tools/release/sbom.py --commit "$commit" \
        --packages "$stage/symbols/build-packages.tsv" \
        --output "$out/oeme-$version.cdx.json"
fi

echo "== SHA256SUMS"
(
    cd "$out"
    rm -f SHA256SUMS SHA256SUMS.asc
    files=()
    for file in *; do
        [ -f "$file" ] && files+=("$file")
    done
    [ "${#files[@]}" -gt 0 ] || { echo "release.sh: nothing in $out to list" >&2; exit 1; }
    sha256sum -- "${files[@]}" > SHA256SUMS
    cat SHA256SUMS
)

if [ -n "$key" ]; then
    need gpg
    gpg --batch --yes --local-user "$key" --armor --detach-sign \
        --output "$out/SHA256SUMS.asc" "$out/SHA256SUMS"
    echo "signed: $out/SHA256SUMS.asc by $key"
else
    echo "not signed: no --key given (nor RELEASE_GPG_KEY); SHA256SUMS lists the files, nothing vouches for it"
fi

cat <<EOF

release $version ($short) in $out
verify:  cd $out && sha256sum -c SHA256SUMS${key:+ && gpg --verify SHA256SUMS.asc SHA256SUMS}
EOF
