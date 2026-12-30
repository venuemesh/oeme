#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""bench/scripts/soak-check.py on samples made up for each verdict: a soak's judge is code, and a
judge that passes everything would let a day of growth through unnoticed.

Usage: soak_check_test.py --script PATH/soak-check.py. Exits 0 when every case gets its verdict.
"""

import argparse
import os
import subprocess
import sys
import tempfile

WARMUP = 600
STEP = 60
END = 7200
BASE_RSS = 2_000_000  # kB


def samples(rss=lambda t: BASE_RSS, fds=lambda t: 1012, data=lambda t: 5e9,
            snapshot_age=lambda t: 200.0, end=END):
    lines = ["t,host,what,rss_kb,fds,threads,value"]
    for t in range(0, end + 1, STEP):
        lines.append(f"{t},h1,primary,{int(rss(t))},{int(fds(t))},20,")
        lines.append(f"{t},h2,witness,3600,5,1,")
        lines.append(f"{t},h1,data_bytes,,,,{data(t):.0f}")
        lines.append(f"{t},h1,oeme_snapshot_age_seconds,,,,{snapshot_age(t)}")
    return "\n".join(lines) + "\n"


CASES = [
    # (name, samples, expected exit, a word the verdict must say)
    ("flat", samples(), 0, "resources: PASS"),
    ("small noise", samples(rss=lambda t: BASE_RSS * (1.0 + 0.01 * ((t // STEP) % 3)),
                            fds=lambda t: 1012 + (t // STEP) % 4), 0, "PASS"),
    ("growth in the warm-up only", samples(rss=lambda t: BASE_RSS * min(1.0, 0.5 + t / (2 * WARMUP))),
     0, "PASS"),
    ("a snapshot's copy lifts one sample", samples(rss=lambda t: BASE_RSS * (1.5 if t == 4200 else 1.0)),
     0, "PASS"),
    ("a slow leak", samples(rss=lambda t: BASE_RSS * (1.0 + 0.3 * t / END)), 1, "primary memory"),
    ("memory at its end only", samples(rss=lambda t: BASE_RSS * (1.25 if t > END - 800 else 1.0)),
     1, "primary memory"),
    ("a descriptor a few minutes", samples(fds=lambda t: 1012 + max(0, t - WARMUP) // 300), 1,
     "primary descriptors"),
    ("retention over its bound", samples(data=lambda t: 5e9 + 2e6 * t), 1, "h1 data_bytes"),
    ("a snapshot late", samples(snapshot_age=lambda t: 900.0 if t == 3000 else 200.0), 1,
     "oeme_snapshot_age_seconds"),
    ("too short to judge", samples(end=WARMUP + 2 * STEP), 2, "too few"),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--script", required=True)
    args = parser.parse_args()
    failed = 0
    with tempfile.TemporaryDirectory() as folder:
        for name, text, expected, word in CASES:
            path = os.path.join(folder, "samples.csv")
            with open(path, "w", newline="") as f:
                f.write(text)
            done = subprocess.run([sys.executable, args.script, path, "--warmup-s", str(WARMUP),
                                   "--rss-growth-pct", "10", "--fd-growth", "16",
                                   "--data-max-gb", "12", "--snapshot-age-max-s", "660"],
                                  capture_output=True, text=True)
            ok = done.returncode == expected and word in done.stdout
            print(f"{'ok  ' if ok else 'FAIL'} {name}: exit {done.returncode} (want {expected})")
            if not ok:
                print(done.stdout + done.stderr)
                failed += 1
        report = subprocess.run([sys.executable, args.script, path, "--report"],
                                capture_output=True, text=True)
        if report.returncode != 0 or "h1 primary" not in report.stdout:
            print("FAIL --report:\n" + report.stdout + report.stderr)
            failed += 1
    print(f"{len(CASES) + 1 - failed} of {len(CASES) + 1} cases hold")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
