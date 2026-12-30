#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Every metric name the alerts and the dashboards use is one the node emits.

    python3 tools/ci/metric_names.py [-v]

The names used: every `oeme_...` name in deploy/observability/prometheus/rules/*.yml (the
expressions, and the names the annotations mention), and in the queries of
deploy/observability/grafana/dashboards/*.json (`expr`, `query`, `definition`). A name with a colon
is a recording rule's and must be recorded by a rule (`record:`); a name ending in `_` is a prefix
(`oeme_gateway_` in a regex over `__name__`) and must start an emitted name.

The names emitted are read from the sources under src/, with no build, so that the check runs with
the tree checks. The node writes its exposition as text, so a name is in a C++ string literal
(comments are not read), in one of two shapes:

  - whole: `"oeme_books"`, `"# TYPE oeme_replica_sent gauge\\noeme_replica_sent "`;
  - a prefix ending in `_` (`"# TYPE oeme_gateway_"`, `"oeme_futures_"`) that a helper
    of the same file completes with a name it is given as a literal: `add("connections", ...)`.
    Each prefix is completed with every literal of that file that is a bare snake_case word.

A histogram `X` also emits `X_bucket`, `X_sum` and `X_count`. The second shape can accept a name
that a file's word happens to make and the node does not emit; it never refuses one the node
emits in either shape. A name emitted another way (built from pieces in two files, say) is
refused: the fix is to write it out whole, or to extend this reading.

Exit status 0 when every name is emitted, 1 otherwise, listing the missing ones and where.
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
RULES = ROOT / "deploy/observability/prometheus/rules"
DASHBOARDS = ROOT / "deploy/observability/grafana/dashboards"
SOURCES = ROOT / "src"

# C++ tokens that can hold a quote: comments, character literals, raw and plain strings.
CPP_TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|R"(?P<delim>[^(\s]*)\((?P<raw>.*?)\)(?P=delim)"'
    r"|'(?:[^'\\\n]|\\.)*'|\"(?P<plain>(?:[^\"\\\n]|\\.)*)\"",
    re.S)
OEME_NAME = re.compile(r"(?<![A-Za-z0-9_:])oeme_[a-z0-9_]*")
SNAKE_WORD = re.compile(r"[a-z][a-z0-9_]*[a-z0-9]")
USED_NAME = re.compile(r"(?<![A-Za-z0-9_:])[A-Za-z_:][A-Za-z0-9_:]*")
HISTOGRAM_PARTS = ("_bucket", "_sum", "_count")


def literals(text):
    """The C++ string literals of a source, escapes left as written."""
    for match in CPP_TOKEN.finditer(text):
        if match.group("plain") is not None:
            yield match.group("plain")
        elif match.group("raw") is not None:
            yield match.group("raw")


def emitted_names():
    """The whole names, and the names prefixes complete, in the sources' literals."""
    names = set()
    for path in sorted(SOURCES.rglob("*")):
        if path.suffix not in (".cpp", ".hpp") or not path.is_file():
            continue
        strings = list(literals(path.read_text(encoding="utf-8", errors="replace")))
        prefixes = set()
        words = set()
        for string in strings:
            # An escape (\n) is two characters here; split it off so it does not end a name.
            for piece in re.split(r"\\.", string):
                for name in OEME_NAME.findall(piece):
                    (prefixes if name.endswith("_") else names).add(name)
            if SNAKE_WORD.fullmatch(string):
                words.add(string)
        for prefix in prefixes:
            names.update(prefix + word for word in words)
    return names


def is_emitted(name, emitted):
    if name in emitted:
        return True
    return any(name.endswith(part) and name[: -len(part)] in emitted for part in HISTOGRAM_PARTS)


def used_in(text):
    for name in USED_NAME.findall(text):
        if name.startswith("oeme_") or ":oeme_" in name:
            yield name


def rule_uses():
    """(file, name) for every name the rules use, and the names they record."""
    uses = []
    recorded = set()
    for path in sorted(RULES.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        for line_number, line in enumerate(text.splitlines(), 1):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            if stripped.startswith("- record:") or stripped.startswith("record:"):
                recorded.add(stripped.split(":", 1)[1].strip())
                continue
            if stripped.startswith(("runbook:", "runbook_url:")):
                continue
            for name in used_in(line):
                uses.append((f"{path.relative_to(ROOT)}:{line_number}", name))
    return uses, recorded


def dashboard_uses():
    uses = []

    def walk(node, where):
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("expr", "query", "definition") and isinstance(value, str):
                    uses.extend((where, name) for name in used_in(value))
                else:
                    walk(value, where)
        elif isinstance(node, list):
            for item in node:
                walk(item, where)

    for path in sorted(DASHBOARDS.glob("*.json")):
        walk(json.loads(path.read_text(encoding="utf-8")), str(path.relative_to(ROOT)))
    return uses


def main():
    verbose = "-v" in sys.argv[1:]
    emitted = emitted_names()
    uses, recorded = rule_uses()
    uses += dashboard_uses()
    missing = []
    checked = set()
    for where, name in uses:
        if ":" in name:
            ok = name in recorded
        elif name.endswith("_"):
            ok = any(e.startswith(name) for e in emitted)
        else:
            ok = is_emitted(name, emitted)
        checked.add(name)
        if not ok:
            missing.append(f"{where}: {name}")
    print(f"metric names: {len(checked)} used by the rules and dashboards, "
          f"{len(emitted)} read as emitted from src/, {len(missing)} missing")
    if verbose:
        for name in sorted(checked):
            print("  " + name)
    for line in missing:
        print("  " + line)
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
