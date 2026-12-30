#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# restore.sh ARCHIVE JOURNAL_DIR [EPOCH]: rebuild journal.dir to start as primary of EPOCH (newest).
# The partition being written at the loss is not restored; check with oeme-node FILE --state-hash.
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
  echo "usage: $0 ARCHIVE JOURNAL_DIR [EPOCH]" >&2
  exit 64
fi
archive=$1
journal_dir=$2

if [[ ! -d "$archive" ]]; then
  echo "$0: no archive at $archive" >&2
  exit 66
fi
mkdir -p "$journal_dir"
if compgen -G "$journal_dir/run-*" >/dev/null || [[ -e "$journal_dir/node.state" ]]; then
  echo "$0: $journal_dir already holds a node's runs; restore into an empty folder" >&2
  exit 73
fi

newest=0
for run in "$archive"/run-*; do
  [[ -d "$run" ]] || continue
  epoch=${run##*/run-}
  [[ "$epoch" =~ ^[0-9]+$ ]] || continue
  (( epoch > newest )) && newest=$epoch
done
epoch=${3:-$newest}
if [[ ! "$epoch" =~ ^[0-9]+$ || "$epoch" -eq 0 || ! -d "$archive/run-$epoch" ]]; then
  echo "$0: no run-$epoch in $archive" >&2
  exit 66
fi

files=0
for run in "$archive"/run-*; do
  [[ -d "$run" ]] || continue
  name=${run##*/}
  mkdir -p "$journal_dir/$name"
  for file in "$run"/*.snapshot "$run"/*.journal; do
    [[ -f "$file" ]] || continue
    cp -- "$file" "$journal_dir/$name/"
    files=$((files + 1))
  done
done
sync -f -- "$journal_dir" 2>/dev/null || sync

printf 'role PRIMARY\nepoch %s\n' "$epoch" > "$journal_dir/node.state.new"
mv -f -- "$journal_dir/node.state.new" "$journal_dir/node.state"
echo "restored $files files; the node starts as the primary of epoch $epoch"
