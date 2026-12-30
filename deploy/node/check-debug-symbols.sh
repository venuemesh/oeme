#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Checks that a release's stripped binaries can be read in a core dump with their split debug
# symbols, as a release must before it ships.
#
#   deploy/node/check-debug-symbols.sh [--symbols DIR] [--no-core] TARGET
#
# TARGET is a folder holding the binaries (an install prefix's bin/, or a folder of them), or a
# Docker image built from deploy/node/Dockerfile, whose /usr/local/bin is copied out. --symbols
# names the folder of .debug files (the Dockerfile's `symbols` stage, exported with
# `docker build -f deploy/node/Dockerfile --target symbols -o symbols .`); without it they are
# looked for beside each binary and in its .debug/ folder.

set -euo pipefail

usage() {
    sed -n '4,13p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

symbols=""
core=1
target=""
while [ $# -gt 0 ]; do
    case "$1" in
        --symbols) [ $# -ge 2 ] || usage; symbols="$2"; shift 2 ;;
        --no-core) core=0; shift ;;
        -h|--help) usage ;;
        -*) echo "unknown option $1" >&2; usage ;;
        *) [ -z "$target" ] || usage; target="$1"; shift ;;
    esac
done
[ -n "$target" ] || usage

need() {
    command -v "$1" >/dev/null 2>&1 || { echo "missing tool: $1 ($2)" >&2; exit 2; }
}
need readelf "binutils"
need python3 "for the debug link's CRC"
[ "$core" = 0 ] || need gdb "for the core dump check; or pass --no-core"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*"; failures=$((failures + 1)); }
note() { printf '      %s\n' "$*"; }

bindir=""
if [ -d "$target" ]; then
    if [ -d "$target/bin" ]; then bindir="$target/bin"; else bindir="$target"; fi
elif command -v docker >/dev/null 2>&1 && docker image inspect "$target" >/dev/null 2>&1; then
    container="$(docker create "$target")"
    mkdir -p "$work/image"
    docker cp "$container:/usr/local/bin/." "$work/image/" >/dev/null
    docker rm "$container" >/dev/null
    bindir="$work/image"
    note "binaries copied out of image $target"
else
    echo "$target is neither a folder nor a Docker image here" >&2
    exit 2
fi

build_id() {
    readelf -n "$1" 2>/dev/null | sed -n 's/^[[:space:]]*Build ID:[[:space:]]*//p' | head -n 1
}

has_section() {
    # Not `grep -q`: it leaves at the first match, and readelf, still writing a large file's list,
    # dies of SIGPIPE, which pipefail reports as the section missing.
    readelf -S -W "$1" 2>/dev/null | grep "[[:space:]]$2[[:space:]]" > /dev/null
}

link_name() {
    python3 - "$1" <<'EOF'
import subprocess, sys, tempfile, os
with tempfile.TemporaryDirectory() as d:
    out = os.path.join(d, "link")
    subprocess.run(["objcopy", "--dump-section", ".gnu_debuglink=" + out, sys.argv[1],
                    os.path.join(d, "copy")], check=True, capture_output=True)
    data = open(out, "rb").read()
print(data.split(b"\0", 1)[0].decode())
EOF
}

link_crc_matches() {
    python3 - "$1" "$2" <<'EOF'
import subprocess, sys, tempfile, os, zlib
binary, debug = sys.argv[1], sys.argv[2]
with tempfile.TemporaryDirectory() as d:
    out = os.path.join(d, "link")
    subprocess.run(["objcopy", "--dump-section", ".gnu_debuglink=" + out, binary,
                    os.path.join(d, "copy")], check=True, capture_output=True)
    data = open(out, "rb").read()
end = data.index(b"\0")
at = (end + 4) & ~3  # the name, NUL-padded to four bytes, then the CRC
recorded_le = int.from_bytes(data[at:at + 4], "little")
recorded_be = int.from_bytes(data[at:at + 4], "big")
crc = zlib.crc32(open(debug, "rb").read()) & 0xFFFFFFFF
sys.exit(0 if crc in (recorded_le, recorded_be) else 1)
EOF
}

need objcopy "binutils"

checked=0
for name in oeme-node oeme-config oeme-journal; do
    binary="$bindir/$name"
    [ -f "$binary" ] || continue
    checked=$((checked + 1))
    echo "== $name"

    if has_section "$binary" .debug_info; then
        fail "$name carries its own .debug_info: it was not stripped"
    else
        pass "$name is stripped"
    fi

    if ! has_section "$binary" .gnu_debuglink; then
        fail "$name has no .gnu_debuglink: its symbols were not split off"
        continue
    fi
    link="$(link_name "$binary")"
    pass "$name links to $link"

    debug=""
    for place in ${symbols:+"$symbols/$link"} "$bindir/$link" "$bindir/.debug/$link"; do
        if [ -f "$place" ]; then debug="$place"; break; fi
    done
    if [ -z "$debug" ]; then
        fail "$link not found (looked in ${symbols:+$symbols, }$bindir, $bindir/.debug)"
        continue
    fi

    if has_section "$debug" .debug_info; then
        pass "$debug holds .debug_info"
    else
        fail "$debug holds no .debug_info: built without OEME_DEBUG_INFO?"
    fi

    id_binary="$(build_id "$binary")"
    id_debug="$(build_id "$debug")"
    if [ -z "$id_binary" ]; then
        fail "$name has no build-id note"
    elif [ "$id_binary" = "$id_debug" ]; then
        pass "build-id $id_binary matches"
    else
        fail "build-id differs: $name $id_binary, $link ${id_debug:-none}"
    fi

    if link_crc_matches "$binary" "$debug"; then
        pass "the link's CRC is $link's"
    else
        fail "the link's CRC is not $link's: gdb would ignore it"
    fi

    [ "$core" = 1 ] || continue

    # Side by side, because gdb looks for a debug link's file beside the binary.
    side="$work/$name"
    mkdir -p "$side"
    cp "$binary" "$side/$name"
    cp "$debug" "$side/$link"
    if ! "$side/$name" --version >/dev/null 2>&1; then
        fail "$name does not run here (another libc or libstdc++?): run this in the image's Debian"
        continue
    fi
    corefile="$side/core"
    gdb -batch -nx -q \
        -ex 'set pagination off' \
        -ex 'set confirm off' \
        -ex 'break main' \
        -ex 'run' \
        -ex "generate-core-file $corefile" \
        -ex 'kill' \
        --args "$side/$name" --version >"$side/make.log" 2>&1 || true
    if [ ! -s "$corefile" ]; then
        fail "gdb wrote no core for $name (see below)"
        sed 's/^/      /' "$side/make.log" | tail -n 15
        continue
    fi
    gdb -batch -nx -q -ex 'set pagination off' -ex 'bt 5' "$side/$name" "$corefile" \
        >"$side/read.log" 2>&1 || true
    if grep -Eq 'main \(.*\) at [^ ]+\.(cpp|cc|hpp|h):[0-9]+' "$side/read.log"; then
        pass "a core of $name resolves main to $(grep -Eo 'at [^ ]+:[0-9]+' "$side/read.log" | head -n 1 | cut -c4-)"
    else
        fail "a core of $name does not resolve main to a source line"
        sed 's/^/      /' "$side/read.log" | tail -n 15
    fi
    if grep -q 'No symbol table is loaded\|no debugging symbols found' "$side/read.log"; then
        fail "gdb found no symbols for $name's core"
    fi
done

if [ "$checked" = 0 ]; then
    echo "no oeme-node, oeme-config or oeme-journal in $bindir" >&2
    exit 2
fi
if [ "$failures" = 0 ]; then
    echo "all checks passed for $checked binaries"
    exit 0
fi
echo "$failures checks failed"
exit 1
