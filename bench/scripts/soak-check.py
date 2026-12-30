#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Judges a soak's resource samples: what must stay flat after the warm-up, and what is bounded.

    soak-check.py SAMPLES.csv [--warmup-s N] [--rss-growth-pct P] [--fd-growth N]
                  [--data-max-gb G] [--snapshot-age-max-s S] [--report]

SAMPLES.csv is bench/scripts/node-soak.sh's: t,host,what,rss_kb,fds,threads,value, a line a
process (rss_kb, fds, threads) or a measure (value) a sample.

For each process on each host, the samples after the warm-up are compared:
  memory      the median of the last tenth of the run (three samples at least) against the
              median of the first tenth after the warm-up; growth above --rss-growth-pct fails.
              Medians, because a snapshot's copy lifts the memory for its while.
  descriptors the most open after the warm-up against the most open in the warm-up's last
              samples; growth above --fd-growth fails. A leak of one a minute is 1,440 a day.
For every sample after the warm-up:
  data_bytes                     each node folder's size at most --data-max-gb.
  oeme_snapshot_age_seconds  at most --snapshot-age-max-s.

Exits 0 when everything holds, 1 when anything fails, 2 when the samples cannot be judged (too
few after the warm-up). --report prints each series' first, last and most, and judges nothing.
"""

import argparse
import csv
import statistics
import sys
from collections import defaultdict


def load(path):
    processes = defaultdict(list)
    measures = defaultdict(list)
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            t = int(row["t"])
            key = (row["host"], row["what"])
            if row["rss_kb"]:
                processes[key].append((t, int(row["rss_kb"]), int(row["fds"]), int(row["threads"])))
            elif row["value"]:
                measures[key].append((t, float(row["value"])))
    return processes, measures


def report(processes, measures):
    for (host, what), rows in sorted(processes.items()):
        first, last = rows[0], rows[-1]
        print(f"{host} {what}: {len(rows)} samples; rss {first[1] / 1024:.0f} -> {last[1] / 1024:.0f} MB "
              f"(most {max(r[1] for r in rows) / 1024:.0f}); fds {first[2]} -> {last[2]} "
              f"(most {max(r[2] for r in rows)}); threads {first[3]} -> {last[3]}")
    for (host, what), rows in sorted(measures.items()):
        values = [v for _, v in rows]
        print(f"{host} {what}: {len(rows)} samples; {values[0]:g} -> {values[-1]:g} "
              f"(least {min(values):g}, most {max(values):g})")


def judge(processes, measures, args):
    failures = []
    judged = 0
    for (host, what), rows in sorted(processes.items()):
        warm = [r for r in rows if r[0] < args.warmup_s]
        after = [r for r in rows if r[0] >= args.warmup_s]
        if len(after) < 6:
            print(f"{host} {what}: {len(after)} samples after the warm-up, too few to judge")
            continue
        judged += 1
        tenth = max(3, len(after) // 10)
        start = statistics.median(r[1] for r in after[:tenth])
        end = statistics.median(r[1] for r in after[-tenth:])
        growth = (end - start) * 100.0 / start if start > 0 else 0.0
        verdict = "pass" if growth <= args.rss_growth_pct else "FAIL"
        print(f"{host} {what}: memory {start / 1024:.0f} -> {end / 1024:.0f} MB, {growth:+.1f}% "
              f"(at most {args.rss_growth_pct:g}%): {verdict}")
        if verdict == "FAIL":
            failures.append(f"{host} {what} memory")
        base = max(r[2] for r in (warm[-3:] if warm else after[:1]))
        most = max(r[2] for r in after)
        verdict = "pass" if most - base <= args.fd_growth else "FAIL"
        print(f"{host} {what}: descriptors {base} -> most {most} "
              f"(at most {args.fd_growth} more): {verdict}")
        if verdict == "FAIL":
            failures.append(f"{host} {what} descriptors")
    bounds = {"data_bytes": args.data_max_gb * 1e9,
              "oeme_snapshot_age_seconds": args.snapshot_age_max_s}
    for (host, what), rows in sorted(measures.items()):
        if what not in bounds:
            continue
        after = [v for t, v in rows if t >= args.warmup_s]
        if not after:
            continue
        most = max(after)
        verdict = "pass" if most <= bounds[what] else "FAIL"
        print(f"{host} {what}: most {most:g} (at most {bounds[what]:g}): {verdict}")
        if verdict == "FAIL":
            failures.append(f"{host} {what}")
    if judged == 0:
        print("no process could be judged")
        return 2
    if failures:
        print("FAILED: " + ", ".join(failures))
        return 1
    print("resources: PASS")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("samples")
    parser.add_argument("--warmup-s", type=int, default=3600)
    parser.add_argument("--rss-growth-pct", type=float, default=10.0)
    parser.add_argument("--fd-growth", type=int, default=16)
    parser.add_argument("--data-max-gb", type=float, default=12.0)
    parser.add_argument("--snapshot-age-max-s", type=float, default=660.0)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    processes, measures = load(args.samples)
    if args.report:
        report(processes, measures)
        return 0
    return judge(processes, measures, args)


if __name__ == "__main__":
    sys.exit(main())
