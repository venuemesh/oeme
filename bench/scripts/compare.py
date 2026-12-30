#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""What moved between two runs of one scenario, from their JSON reports.

    bench/scripts/compare.py base.json new.json
    bench/scripts/compare.py --base a1.json a2.json --new b1.json b2.json

Each side is one report or several (for example two PGO builds a side). For every measure both sides
have, it prints the two values (a side's median when it has several), the change, and whether that
change is outside the spread: the spread is what a side's own reports differ by, or --spread percent
of the base when a side has one report (1% by default, about what two PGO builds of one code differ
by).
A change inside the spread is noise; outside it, a measure where more is better (throughput) or less
is better (latency, lag, memory, pauses, failures) is called better or worse.

It warns when the reports are of different scenarios or configurations, and lists each side's
criteria and verdict. Exit status 1 when a measure is worse outside the spread, so that a script can
stop on it. Nothing to install.
"""
import argparse
import json
import statistics
import sys

MORE_IS_BETTER = ("throughput_mps", "throughput_low_mps", "throughput_high_mps", "achieved_per_s")
LESS_IS_BETTER_PREFIXES = ("latency_", "behind_", "resident_growth", "peak_memory", "pauses", "longest_gap",
                           "snapshot_pause", "timeline_failed", "balances_changed", "probes_disagreed",
                           "stage_failed", "invalid")


def direction(measure: str) -> int:
    """1 when more is better, -1 when less is, 0 when neither (a count of answers, the commands sent)."""
    if measure in MORE_IS_BETTER:
        return 1
    if measure.startswith(LESS_IS_BETTER_PREFIXES):
        return -1
    return 0


def load(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        report = json.load(f)
    if report.get("format") != "oeme-bench-report 1":
        sys.exit(f"{path}: not an oeme_bench report (format {report.get('format')!r})")
    return report


def side_values(reports: list, measure: str) -> list:
    return [r["measures"][measure] for r in reports if r["measures"].get(measure) is not None]


def number(value: float) -> str:
    if value == 0:
        return "0"
    if abs(value) >= 100:
        return f"{value:.0f}"
    if abs(value) >= 1:
        return f"{value:.2f}"
    return f"{value:.4g}"


def compare(base: list, new: list, spread_percent: float, show_answers: bool, out=sys.stdout) -> int:
    names = {r["scenario"]["name"] or "(unnamed)" for r in base + new}
    if len(names) > 1:
        print(f"warning: the reports are of different scenarios: {', '.join(sorted(names))}", file=out)
    prints = {r["configuration"]["fingerprint"] for r in base + new}
    if len(prints) > 1:
        print(f"warning: the core configurations differ (fingerprints {', '.join(sorted(prints))})", file=out)

    measures = sorted(set().union(*(r["measures"].keys() for r in base)) & set().union(*(r["measures"].keys() for r in new)))
    if not show_answers:
        measures = [m for m in measures if not m.startswith("answers.")]
    rows = []
    worse = 0
    for m in measures:
        a, b = side_values(base, m), side_values(new, m)
        if not a or not b:
            continue
        ma, mb = statistics.median(a), statistics.median(b)
        own = max(max(a) - min(a), max(b) - min(b))
        spread = own if len(a) > 1 and len(b) > 1 else abs(ma) * spread_percent / 100.0
        change = mb - ma
        percent = f"{change / ma * 100:+.1f}%" if ma != 0 else ("" if change == 0 else "new")
        if abs(change) <= spread:
            verdict = "within spread"
        else:
            d = direction(m)
            verdict = "moved" if d == 0 else ("better" if change * d > 0 else "WORSE")
            worse += verdict == "WORSE"
        rows.append((m, number(ma), number(mb), percent, verdict))

    if rows:
        widths = [max(len(r[i]) for r in rows + [("measure", "base", "new", "change", "")]) for i in range(5)]
        header = ("measure", "base", "new", "change", "")
        for row in [header] + rows:
            print("  " + row[0].ljust(widths[0]) + "  " + row[1].rjust(widths[1]) + "  " + row[2].rjust(widths[2])
                  + "  " + row[3].rjust(widths[3]) + "  " + row[4], file=out)
    else:
        print("  no measure in common", file=out)

    for label, reports in (("base", base), ("new", new)):
        for r in reports:
            if r["criteria"]:
                failed = [c["measure"] for c in r["criteria"] if not c["passed"]]
                print(f"  {label}: {r['verdict']}" + (f" (failed: {', '.join(failed)})" if failed else ""), file=out)
    return 1 if worse else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("reports", nargs="*", help="BASE NEW: one report a side")
    parser.add_argument("--base", nargs="+", default=[], help="the base side's reports")
    parser.add_argument("--new", nargs="+", default=[], help="the new side's reports")
    parser.add_argument("--spread", type=float, default=1.0,
                        help="percent of the base taken as noise when a side has one report (default 1)")
    parser.add_argument("--answers", action="store_true", help="compare the answer counts too")
    args = parser.parse_args()
    base, new = list(args.base), list(args.new)
    if args.reports:
        if base or new or len(args.reports) != 2:
            parser.error("give BASE NEW, or --base ... --new ...")
        base, new = [args.reports[0]], [args.reports[1]]
    if not base or not new:
        parser.error("give BASE NEW, or --base ... --new ...")
    return compare([load(p) for p in base], [load(p) for p in new], args.spread, args.answers)


if __name__ == "__main__":
    sys.exit(main())
