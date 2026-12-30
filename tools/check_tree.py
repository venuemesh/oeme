#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks of the tree that need no build, run first by ci.sh.

    python3 tools/check_tree.py

1. Every relative link in a Markdown file names a file or folder that exists. So does every
   repository path written in backticks in a Markdown file: `src/app/node.cpp`, `../README.md`.
   Only a backticked span that is one path with a slash in it, ends in one of PATH_SUFFIXES and
   starts at the repository root's own entries (`src/...`, `deploy/...`) or with `./` or `../` is
   taken; it is looked for next to the Markdown file and then from the repository root. Paths
   relative to something else (an include directory: `oeme/core/...`), spans that are no
   file of this tree (absolute paths, `~/...`, placeholders with `<`, `*`, `$`, `{` or `=`,
   anything under build/) and a bare `name.toml` are not checked, nor are the backticks of the
   files BACKTICK_SKIP_FILE lists.
2. No tracked file holds an address of a private network (RFC 1918): scripts take hosts from the
   environment, and examples use the documentation ranges (192.0.2.0/24, 198.51.100.0/24,
   203.0.113.0/24).
3. No tracked file, by its content or its path, holds a token of the deny file: the bench hosts'
   user names and other strings that must not be written into the repository, which is why the
   list lives outside it (deny_file() says where). Without that file the check is skipped with a
   warning.
4. Every source file names its licence in an SPDX line within its first three lines: C++, shell,
   Python, CMake and the Dockerfile, and also the configuration and style files in SPDX_EXTRA
   (TOML, YAML, CSS), which take a comment as well.
5. Every live mutation series still applies to the code (tools/mutation/mutate.py --check), when
   there are series.
6. In a repository with a private part, its public tree builds clean from HEAD (the private
   tool's --check-only); the public tree itself has no private part, and skips this.

Every check runs; each lists all it finds, and the exit status is non-zero when any found one.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
PRIVATE = re.compile(r"(?<![\d.])(10\.\d{1,3}\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}"
                     r"|172\.(1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})(?![\d.])")

PATH_SUFFIXES = (".md", ".cpp", ".hpp", ".py", ".sh", ".toml", ".yml")
BACKTICK = re.compile(r"`([^`\s]+)`")
NOT_A_TREE_PATH = re.compile(r"^(?:/|~|[a-z]+:|build/)|[<>*?${}%|=]|\.\.\.")
# Records of a moment (reviews, logs) name files as they were then: only their links are checked.
BACKTICK_SKIP_FILE = Path("internal", "check_tree.skip")
PRIVATE_SERIES = Path("internal", "mutation", "series")
PUBLIC_TREE_TOOL = Path("internal", "public_tree", "public_tree.py")


def backtick_skip(root):
    try:
        lines = (root / BACKTICK_SKIP_FILE).read_text(encoding="utf-8").splitlines()
    except OSError:
        return ()
    return tuple(t.strip() for t in lines if t.strip() and not t.strip().startswith("#"))

# Kept outside the repository on purpose: its tokens are what must not be published.
DENY_ENV = "PUBLIC_TREE_DENY"
DENY_DEFAULT = Path("~/.config/oeme/public-deny.txt")


def deny_file():
    """The deny file's path: $PUBLIC_TREE_DENY, else ~/.config/oeme/public-deny.txt."""
    return Path(os.environ.get(DENY_ENV) or DENY_DEFAULT).expanduser()


def deny_tokens(warn=True):
    """The deny file's tokens, lower-cased, or None (with a warning on stderr) when it is missing."""
    path = deny_file()
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        if warn:
            print(f"WARNING: no deny file at {path} (set {DENY_ENV} or create it): the check for "
                  "host user names and other forbidden tokens is SKIPPED", file=sys.stderr)
        return None
    return [t.strip().lower() for t in lines if t.strip() and not t.strip().startswith("#")]


def deny_hits(rel, text, tokens):
    """[(line number, token)] of every deny token in a file's path (line 0) or its text."""
    hits = [(0, t) for t in tokens if t in rel.lower()]
    for number, line in enumerate(text.splitlines(), 1):
        low = line.lower()
        hits += [(number, t) for t in tokens if t in low]
    return hits


def tracked(root=ROOT):
    out = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True).stdout
    return [root / p for p in out.decode().split("\0") if p]


def read_text(path):
    """The file's text, or None for a binary file (a NUL byte in it) or one that cannot be read."""
    try:
        data = path.read_bytes()
    except OSError:
        return None
    if b"\0" in data:
        return None
    return data.decode("utf-8", errors="replace")


def markdown_lines(text):
    """(number, line) of a Markdown file's lines outside fenced code blocks."""
    in_code = False
    for number, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith("```"):
            in_code = not in_code
            continue
        if not in_code:
            yield number, line


def links(root, texts):
    problems = []
    top = {p.name for p in root.iterdir()} | {".", ".."}
    skip = backtick_skip(root)
    for path, text in texts.items():
        if path.suffix != ".md" or text is None:
            continue
        rel = path.relative_to(root).as_posix()
        for number, line in markdown_lines(text):
            for target in LINK.findall(re.sub(r"`[^`]*`", "", line)):
                if re.match(r"^[a-z]+:", target) or target.startswith("#"):
                    continue
                file = target.split("#", 1)[0]
                if file and not (path.parent / file).exists():
                    problems.append(f"{rel}:{number}: {target}")
            for span in ([] if skip and rel.startswith(skip) else BACKTICK.findall(line)):
                file = re.sub(r"(?::\d+)+$|#.*$", "", span)
                if ("/" not in file or not file.endswith(PATH_SUFFIXES)
                        or NOT_A_TREE_PATH.search(file) or file.split("/", 1)[0] not in top):
                    continue
                if not ((path.parent / file).exists() or (root / file).exists()):
                    problems.append(f"{rel}:{number}: `{span}`")
    return problems


def private(root, texts):
    problems = []
    for path, text in texts.items():
        if text is None:
            continue
        for number, line in enumerate(text.splitlines(), 1):
            if PRIVATE.search(line):
                problems.append(f"{path.relative_to(root).as_posix()}:{number}: {line.strip()[:120]}")
    return problems


def denied(root, texts, tokens):
    problems = []
    for path, text in texts.items():
        rel = path.relative_to(root).as_posix()
        for number, token in deny_hits(rel, text or "", tokens):
            # The token itself is not printed: the output may end up in a log.
            problems.append(f"{rel}:{number}: deny token #{tokens.index(token) + 1}")
    return problems


SPDX = "SPDX-License-Identifier: Apache-2.0"
SOURCE_SUFFIXES = (".cpp", ".hpp", ".sh", ".py", ".cmake", ".in")
SOURCE_NAMES = ("CMakeLists.txt", "Dockerfile")
# Not code, but they take a comment, so an SPDX line too.
SPDX_EXTRA = (".toml", ".yml", ".yaml", ".css")
# Generated files that are templates for the operator's own: `oeme-config print` writes this
# one, and a licence line would be copied into every configuration made from it.
SPDX_SKIP = ("deploy/config/oeme-node.toml",)


def licence(root, texts):
    problems = []
    for path, text in texts.items():
        if not (path.name.endswith(SOURCE_SUFFIXES + SPDX_EXTRA) or path.name in SOURCE_NAMES):
            continue
        if path.relative_to(root).as_posix() in SPDX_SKIP:
            continue
        head = (text or "").splitlines()[:3]
        if not any(SPDX in line for line in head):
            problems.append(path.relative_to(root).as_posix())
    return problems


def mutation(root):
    """The status of tools/mutation/mutate.py --check; 0 when there is no driver or no series."""
    driver = root / "tools/mutation/mutate.py"
    folders = (root / "tools/mutation/series", root / PRIVATE_SERIES)
    if not driver.is_file():
        print("mutation series: no driver, skipped")
        return 0
    if not any(p.name != "__init__.py" for folder in folders for p in folder.glob("*.py")):
        print("mutation series: none")
        return 0
    return subprocess.run([sys.executable, str(driver), "--check"], cwd=root).returncode


def public_tree(root):
    """The status of the private public-tree tool's --check-only; 0 when there is no such tool."""
    tool = root / PUBLIC_TREE_TOOL
    if not tool.is_file():
        print("public tree: no private part, skipped")
        return 0
    print("public tree:")
    sys.stdout.flush()
    return subprocess.run([sys.executable, "-I", str(tool), "--check-only", "--repo", str(root)],
                          cwd=root).returncode


def main(root=ROOT):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")
    texts = {p: read_text(p) for p in tracked(root) if p.is_file()}
    checks = [("broken links", links(root, texts)), ("private addresses", private(root, texts))]
    tokens = deny_tokens()
    if tokens is not None:
        checks.append(("deny-file tokens", denied(root, texts, tokens)))
    checks.append(("files without an SPDX line", licence(root, texts)))
    failed = False
    for name, problems in checks:
        print(f"{name}: {len(problems)}")
        for p in problems:
            print("  " + p)
        sys.stdout.flush()
        failed |= bool(problems)
    failed |= mutation(root) != 0
    failed |= public_tree(root) != 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
