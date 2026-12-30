#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Mutation passes: each mutant breaks one rule on purpose, and a test must notice.

Run in the development container from the repository root:

    ./dev.sh python3 tools/mutation/mutate.py SERIES            # every mutant of a series
    ./dev.sh python3 tools/mutation/mutate.py SERIES ID...      # some of them, by id
    ./dev.sh python3 tools/mutation/mutate.py --check           # does every live series still apply?
    ./dev.sh python3 tools/mutation/mutate.py --list

A series is a table in tools/mutation/series/<name>.py (see series/__init__.py for its fields).
For each mutant the driver applies the edits, builds the named targets, runs the named tests, says
KILLED or SURVIVED, restores the files and goes on. A mutant is KILLED only when at least one of
its tests ran and at least one of them failed (a failure, a timeout or a crash). A filter that
matches no test is NO-TESTS, and a run that fails without a test failing (a test that could not
be run, ctest's own error) is TEST-ERROR: both are problems, never kills. At the end it rebuilds
what it touched and runs the tests once more on the unchanged tree.

The exit status is non-zero when a mutant survives without a recorded reason, when a mutant
recorded as surviving is killed (the reason is out of date), when a mutant no longer applies to the
code (unless the series is historical), when a mutant meant to be killed by a test does not build,
when a mutant's tests do not run (NO-TESTS, TEST-ERROR), or when the unchanged tree does not build
or pass afterwards.
"""

import argparse
import importlib
import pkgutil
import re
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import series as series_pkg  # noqa: E402
from series import Mutant  # noqa: E402

# A repository with a private part keeps its own series in it, read as part of the package.
PRIVATE_SERIES = HERE.parent.parent / "internal" / "mutation" / "series"
if PRIVATE_SERIES.is_dir():
    series_pkg.__path__.append(str(PRIVATE_SERIES))


def run(cmd):
    r = subprocess.run(cmd, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def all_series():
    return sorted(m.name for m in pkgutil.iter_modules(series_pkg.__path__))


def load(name):
    return importlib.import_module("series." + name)


def apply_edit(src, edit):
    """Returns the mutated text, or None when the edit does not apply exactly."""
    if edit.at == "prepend":
        return edit.new + "\n" + src
    if edit.at == "append":
        return src + edit.new
    if edit.nth is None:
        if src.count(edit.old) != 1:
            return None
        return src.replace(edit.old, edit.new)
    at = -1
    for _ in range(edit.nth + 1):
        at = src.find(edit.old, at + 1)
        if at < 0:
            return None
    return src[:at] + edit.new + src[at + len(edit.old):]


def mutated_files(mutant):
    """{path: (original, mutated)} or a string saying which edit does not apply."""
    files = {}
    for edit in mutant.edits:
        original = files[edit.file][0] if edit.file in files else Path(edit.file).read_text()
        current = files[edit.file][1] if edit.file in files else original
        changed = apply_edit(current, edit)
        if changed is None:
            return f"{edit.file}: {current.count(edit.old)} matches"
        files[edit.file] = (original, changed)
    return files


def failures_in(out):
    return [l.strip() for l in out.splitlines()
            if "***Failed" in l or "Timeout" in l or "Exception" in l or l.startswith(("FAIL:", "ERROR:"))]


SUMMARY = re.compile(r"(\d+)% tests passed, (\d+) tests? failed out of (\d+)")
# A failure line: "  2846 - Suite.Name (Failed)", then the test's labels if it has any ("app slow").
# A parameterized test's name may hold spaces: "Modes/Suite.Name/4-byte object <00-00 00-00>".
FAILED_ENTRY = re.compile(r"^\s*\d+ - (.+?) \(([^()]*)\)(?:\s+[\w-]+)*\s*$")
NOT_FAILURES = ("Not Run", "Disabled", "Skipped")


def ctest_outcome(rc, out):
    """('killed' | 'survived' | 'no-tests' | 'error', the failed tests or what went wrong).

    Killed only when a test ran and failed: ctest's summary counts the tests that ran, and its
    list of failures names each with how it failed. A test that could not be run (`Not Run`) is
    listed there too, but it is no failure of the code."""
    summary = SUMMARY.search(out)
    if "No tests were found" in out or (summary and int(summary.group(3)) == 0):
        return "no-tests", []
    failed, not_run = [], []
    listing = False
    for line in out.splitlines():
        if line.startswith("The following tests FAILED:"):
            listing = True
            continue
        if listing:
            entry = FAILED_ENTRY.match(line)
            if not entry:
                listing = False
                continue
            name, how = entry.groups()
            (not_run if how.startswith(NOT_FAILURES) else failed).append(f"{name} ({how})")
    if failed:
        return "killed", failed
    if not summary:
        return "error", ["no ctest summary"]
    if not_run:
        return "error", not_run
    if rc != 0 or int(summary.group(2)) != 0:
        return "error", [f"ctest exited {rc} with no test failed"]
    return "survived", []


def command_outcome(rc, out):
    """As ctest_outcome, for a series' COMMAND: it kills the mutant when it exits non-zero, unless
    it ran no test (Python's unittest says `Ran 0 tests`)."""
    if re.search(r"^Ran 0 tests", out, re.MULTILINE):
        return "no-tests", []
    if rc != 0:
        return "killed", failures_in(out)
    return "survived", []


def ctest(build_dir, tests, repeat, timeout, exclude):
    cmd = ["ctest", "--test-dir", build_dir, "-j8", "-R", tests, "--timeout", str(timeout), "--no-tests=error"]
    if repeat > 1:
        cmd += ["--repeat", f"until-fail:{repeat}"]
    if exclude:
        cmd += ["-E", exclude]
    return run(cmd)


def test(s, build_dir, tests, repeat, timeout, exclude):
    command = getattr(s, "COMMAND", None)
    if command:
        return run(command)
    return ctest(build_dir, tests, repeat, timeout, exclude)


def run_series(name, only, build_dir_override):
    s = load(name)
    build_dir = build_dir_override or getattr(s, "BUILD", "build/mod-debug")
    historical = getattr(s, "HISTORICAL", None)
    repeat = getattr(s, "REPEAT", 1)
    timeout = getattr(s, "TIMEOUT", 30)
    exclude = getattr(s, "EXCLUDE", None)
    command = getattr(s, "COMMAND", None)
    mutants = [m for m in s.MUTANTS if not only or m.id in only]
    unknown = set(only) - {m.id for m in s.MUTANTS}
    if unknown:
        print("unknown mutant ids:", " ".join(sorted(unknown)))
        return 1

    print(f"== series {name}: {len(mutants)} mutants, build {build_dir}"
          + (f" (historical: {historical})" if historical else ""), flush=True)
    problems = 0
    killed = survived = 0
    touched_targets, touched_tests = set(), []
    for m in mutants:
        if m.retired:
            print(f"{m.id} {m.what}: retired ({m.retired})", flush=True)
            continue
        targets = m.targets or getattr(s, "TARGETS", None) or []
        tests = m.tests or getattr(s, "TESTS", None)
        files = mutated_files(m)
        if isinstance(files, str):
            if historical:
                print(f"{m.id} {m.what}: no longer applies ({files}), historical", flush=True)
            else:
                print(f"{m.id} {m.what}: NOT-APPLIED ({files})", flush=True)
                problems += 1
            continue
        touched_targets.update(targets)
        if tests:
            touched_tests.append(tests)
        started = time.monotonic()
        verdict = None
        try:
            for path, (_, changed) in files.items():
                Path(path).write_text(changed)
            rc, out = run(["cmake", "--build", build_dir, "--target", *targets]) if targets else (0, "")
            if m.kill == "build":
                dead = rc != 0 and (m.expect is None or m.expect in out)
                how = "the build refuses it" if dead else "it builds"
            elif rc != 0:
                print(f"{m.id} {m.what}: BUILD-FAIL\n{out[-800:]}", flush=True)
                problems += 1
                continue
            else:
                rc, out = test(s, build_dir, tests, m.repeat or repeat, m.timeout or timeout, exclude)
                verdict, failed = (command_outcome if command else ctest_outcome)(rc, out)
                dead = verdict == "killed"
                how = f"{len(failed)} failed, e.g. {failed[0] if failed else '(see log)'}" if dead else ""
        finally:
            for path, (original, _) in files.items():
                Path(path).write_text(original)
        took = f"{time.monotonic() - started:.0f} s"
        if verdict == "no-tests":
            print(f"{m.id} {m.what}: NO-TESTS (no test matches {tests!r}; {took})\n{out[-600:]}", flush=True)
            problems += 1
            continue
        if verdict == "error":
            print(f"{m.id} {m.what}: TEST-ERROR ({failed[0]}; {took})\n{out[-600:]}", flush=True)
            problems += 1
            continue
        if dead:
            killed += 1
            if m.survives:
                print(f"{m.id} {m.what}: KILLED, but recorded as surviving ({m.survives}); {how}; {took}", flush=True)
                problems += 1
            else:
                print(f"{m.id} {m.what}: KILLED ({how}; {took})", flush=True)
        else:
            survived += 1
            if m.survives:
                print(f"{m.id} {m.what}: SURVIVED as recorded: {m.survives} ({took})", flush=True)
            else:
                print(f"{m.id} {m.what}: SURVIVED ({took})\n{out[-600:]}", flush=True)
                problems += 1

    if command and mutants:
        rc, out = run(command)
        print("after: the tests pass on the unchanged tree:", "ok" if rc == 0 else "FAILED\n" + out[-800:])
        problems += rc != 0
    elif touched_targets:
        rc, out = run(["cmake", "--build", build_dir, "--target", *sorted(touched_targets)])
        if rc:
            print("after: the unchanged tree does not build\n" + out[-800:])
            problems += 1
        elif touched_tests:
            rc, out = ctest(build_dir, "|".join(touched_tests), 1, max(timeout, 120), exclude)
            print("after: the tests pass on the unchanged tree:", "ok" if rc == 0 else "FAILED\n" + out[-800:])
            problems += rc != 0
    print(f"== {name}: {killed} killed, {survived} survived, {problems} problems", flush=True)
    return problems


def check(names):
    problems = 0
    for name in names:
        s = load(name)
        historical = getattr(s, "HISTORICAL", None)
        stale = [f"{m.id} ({r})" for m in s.MUTANTS if not m.retired and isinstance(r := mutated_files(m), str)]
        state = "historical" if historical else ("ok" if not stale else "STALE")
        print(f"{name}: {len(s.MUTANTS)} mutants, {state}" + (f"; not applying: {', '.join(stale)}" if stale else ""))
        problems += bool(stale) and not historical
    return problems


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("series", nargs="?", help="series name (a file in tools/mutation/series)")
    p.add_argument("ids", nargs="*", help="only these mutants")
    p.add_argument("--build-dir", help="build directory (default: the series' BUILD, else build/mod-debug)")
    p.add_argument("--list", action="store_true", help="list the series and their mutants")
    p.add_argument("--check", action="store_true", help="check that every live series still applies; builds nothing")
    a = p.parse_args()
    if a.list:
        for name in all_series():
            s = load(name)
            print(f"{name}{' (historical)' if getattr(s, 'HISTORICAL', None) else ''}: {s.__doc__.strip().splitlines()[0]}")
            for m in s.MUTANTS:
                print(f"  {m.id:6} {m.what}" + (f"  [survives: {m.survives}]" if m.survives else ""))
        return 0
    if a.check:
        return 1 if check([a.series] if a.series else all_series()) else 0
    if not a.series:
        p.error("name a series, or use --list or --check")
    return 1 if run_series(a.series, a.ids, a.build_dir) else 0


if __name__ == "__main__":
    sys.exit(main())
