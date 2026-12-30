#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A journal.archive_command for a mounted archive: archive-copy.sh %p %f DEST
# Exit 0 lets the node delete FILE, so it comes only once the copy is synced and renamed into place.
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: $0 FILE RELATIVE DEST" >&2
  exit 64
fi
file=$1
relative=$2
dest=$3

case "/$relative/" in
  */../*) echo "$0: $relative leaves $dest" >&2; exit 64 ;;
esac

target="$dest/$relative"
mkdir -p "$(dirname "$target")"
cp -- "$file" "$target.partial"
sync -- "$target.partial"
mv -f -- "$target.partial" "$target"
sync -- "$(dirname "$target")"
