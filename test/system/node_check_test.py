#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""oeme-node --check on a primary's folder in each state that decides what the check reads.

The reference file is read by a first start alone: a check of a node whose store holds
a run warns of a bad reference file rather than refuse, since that start never reads it; a check of
a first start refuses it. A node.state that is there and not a role and an epoch refuses the check
either way: taken for absent, the configuration's older epoch would begin a run.

Usage: node_check_test.py --node PATH/oeme-node. Exits 0 when every case gets its verdict.
"""

import argparse
import os
import subprocess
import sys
import tempfile


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def check(node, folder):
    config = os.path.join(folder, "node.toml")
    return subprocess.run([node, config, "--check"], capture_output=True, text=True, timeout=30)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--node", required=True)
    args = parser.parse_args()

    failures = []

    def expect(case, run, code, stream, word):
        text = run.stdout if stream == "stdout" else run.stderr
        if run.returncode != code or word not in text:
            failures.append(f"{case}: exit {run.returncode} (want {code}), {stream} without "
                            f"{word!r}\n--- stdout\n{run.stdout}--- stderr\n{run.stderr}")

    with tempfile.TemporaryDirectory(prefix="node_check_") as folder:
        data = os.path.join(folder, "data")
        reference = os.path.join(folder, "reference.toml")
        # Not reference data: a table the format does not have.
        write(reference, "[[not_a_table]]\nid = 1\n")
        write(os.path.join(folder, "node.toml"), f"""[node]
role = "PRIMARY"
name = "oeme"
epoch = 1
reference = "{reference}"
[journal]
enabled = true
dir = "{data}"
""")
        os.chmod(os.path.join(folder, "node.toml"), 0o600)

        expect("first start", check(args.node, folder), 1, "stderr", "reference.toml")

        # A recovery: run-1 holds a snapshot, so the start never reads the file; warned of.
        snapshot = os.path.join(data, "run-1", "oeme_1_SD0.snapshot")
        write(snapshot, "the check looks at the name alone\n")
        recovery = check(args.node, folder)
        expect("recovery", recovery, 0, "stdout", "WARN reference data, not read by this start")
        expect("recovery", recovery, 0, "stdout", ": ok")

        # A node.state promoted to epoch 2, whose run holds nothing yet: a first start again.
        state = os.path.join(data, "node.state")
        write(state, "role PRIMARY\nepoch 2\n")
        expect("promoted, run-2 empty", check(args.node, folder), 1, "stderr", "reference.toml")

        write(state, "role PRIMARY\nepoch x\n")
        expect("damaged node.state", check(args.node, folder), 1, "stderr", "node.state")
        write(reference, "")
        expect("damaged node.state, good reference", check(args.node, folder), 1, "stderr",
               "node.state")

        write(state, "role PRIMARY\nepoch 1\n")
        expect("node.state put right", check(args.node, folder), 0, "stdout", ": ok")

    for failure in failures:
        print(failure, file=sys.stderr)
    print(f"node_check: {'FAIL' if failures else 'PASS'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
