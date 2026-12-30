#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""A flame graph from `perf script`, with nothing to install.

    sudo perf record -g --call-graph dwarf -C 11-14 -o perf.data -- ./oeme_bench ...
    sudo perf script -i perf.data | bench/scripts/flamegraph.py --title "matching, venue" > matching.svg

Reads perf script's text (one sample: a header line, then one frame a line, innermost first, then a
blank line), folds every sample's stack into `outer;...;inner count`, and draws the folded stacks as
an SVG flame graph: one box a frame, as wide as the share of samples it was on the stack for, the
outermost at the bottom. `--folded` writes the folded stacks instead, which other tools read.

Frames are shortened for reading: template arguments and parameter lists are dropped, so that
`oeme::core::OrderBookLean::move_order(oeme::core::CoreCommand&)` is
`OrderBookLean::move_order`. `--min-width` (default 0.1%) leaves out boxes too narrow to read.
"""
import argparse
import html
import re
import sys
from collections import defaultdict


def short(frame: str) -> str:
    """The function's name without its namespace, template arguments or parameters."""
    name = frame
    # Strip the address and the module: "  ffffffff8100 name+0x1a (module)".
    m = re.match(r"\s*[0-9a-f]+\s+(.*?)(\+0x[0-9a-f]+)?\s+\((.*)\)\s*$", frame)
    if m:
        name = m.group(1)
    if name in ("[unknown]", ""):
        return "[unknown]"
    # A call operator keeps its name; then parameters and templates, balanced.
    name = name.replace("operator()", "operator@CALL@")
    out, depth = [], 0
    for ch in name:
        if ch in "(<":
            depth += 1
        elif ch in ")>":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(ch)
    name = "".join(out).replace("operator@CALL@", "operator()")
    name = re.sub(r"\s*\[clone [^\]]*\]", "", name)
    for prefix in ("oeme::core::", "oeme::bench::", "std::"):
        name = name.replace(prefix, "")
    return name.strip() or "[unknown]"


def fold(lines):
    stacks = defaultdict(int)
    frames = []
    for line in lines:
        line = line.rstrip("\n")
        if not line.strip():
            if frames:
                stacks[";".join(reversed(frames))] += 1
                frames = []
            continue
        if line[0] not in " \t":
            if frames:
                stacks[";".join(reversed(frames))] += 1
            frames = []
            continue
        frames.append(short(line))
    if frames:
        stacks[";".join(reversed(frames))] += 1
    return stacks


def colour(name: str) -> str:
    h = 0
    for ch in name:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    r = 200 + h % 55
    g = 80 + (h >> 8) % 120
    b = 40 + (h >> 16) % 50
    return f"rgb({r},{g},{b})"


def svg(stacks, title: str, min_width: float) -> str:
    root = {"name": "all", "count": 0, "children": {}}
    for stack, count in stacks.items():
        root["count"] += count
        node = root
        for frame in stack.split(";"):
            node = node["children"].setdefault(frame, {"name": frame, "count": 0, "children": {}})
            node["count"] += count
    total = root["count"] or 1
    width, row, top = 1200, 16, 40
    boxes = []

    def depth_of(node):
        return 1 + max((depth_of(c) for c in node["children"].values()), default=0)

    levels = depth_of(root)
    height = top + levels * row + 20

    def place(node, x, level):
        w = node["count"] / total * width
        if w < min_width / 100 * width:
            return
        y = height - 20 - (level + 1) * row
        share = 100.0 * node["count"] / total
        label = node["name"] if w > 40 else ""
        if len(label) * 7 > w:
            label = label[: max(0, int(w / 7) - 2)] + ".." if w > 30 else ""
        boxes.append(
            f'<g><title>{html.escape(node["name"])} ({node["count"]} samples, {share:.2f}%)</title>'
            f'<rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="{row - 1}" fill="{colour(node["name"])}" rx="2"/>'
            f'<text x="{x + 3:.1f}" y="{y + row - 4}">{html.escape(label)}</text></g>'
        )
        cx = x
        for child in sorted(node["children"].values(), key=lambda c: c["name"]):
            place(child, cx, level + 1)
            cx += child["count"] / total * width

    place(root, 0, 0)
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'font-family="monospace" font-size="11">'
        f'<rect width="100%" height="100%" fill="#fdfdf6"/>'
        f'<text x="{width / 2}" y="20" text-anchor="middle" font-size="15">{html.escape(title)}</text>'
        f'<text x="{width / 2}" y="34" text-anchor="middle" fill="#666">{total} samples; '
        f'hover a box for its share</text>' + "".join(boxes) + "</svg>\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--title", default="oeme_bench")
    parser.add_argument("--folded", action="store_true", help="write folded stacks, not an SVG")
    parser.add_argument("--min-width", type=float, default=0.1, help="percent")
    args = parser.parse_args()
    stacks = fold(sys.stdin)
    if args.folded:
        for stack, count in sorted(stacks.items()):
            print(f"{stack} {count}")
    else:
        sys.stdout.write(svg(stacks, args.title, args.min_width))


if __name__ == "__main__":
    main()
