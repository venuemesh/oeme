# SPDX-License-Identifier: Apache-2.0
"""Mutation series: one module per part of the code, read by tools/mutation/mutate.py.

A series module has a docstring (its first line is the title) and:

    MUTANTS     a list of Mutant
    TARGETS     default build targets for a mutant that names none
    TESTS       default ctest regular expression for a mutant that names none
    BUILD       build directory (default build/mod-debug)
    REPEAT      run the tests until they fail, up to this many times (default 1)
    TIMEOUT     ctest timeout per test, seconds (default 30)
    EXCLUDE     ctest regular expression of tests not to run
    COMMAND     instead of building and running ctest, the command that tests a mutant (a list),
                for code that is not built: it kills the mutant when it exits non-zero
    HISTORICAL  a reason, when the code the series mutated has since changed: the table is kept as
                the record of what it proved, and mutants that no longer apply are reported but are
                not an error

Paths are relative to the repository root.
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Edit:
    file: str
    old: str = ""
    new: str = ""
    nth: Optional[int] = None  # None: the old text must occur exactly once; n: its n-th occurrence (from 0)
    at: str = "replace"        # replace | prepend (new goes first, on a line of its own) | append


@dataclass
class Mutant:
    id: str
    what: str
    edits: list
    targets: Optional[list] = None
    tests: Optional[str] = None
    kill: str = "test"             # test: a test must fail; build: the build must refuse it
    expect: Optional[str] = None   # kill == "build": text the build's output must contain
    survives: Optional[str] = None # why this mutant is expected to survive; it is then not an error
    retired: Optional[str] = None  # why this mutant is no longer run (its code was replaced); kept as a record
    repeat: Optional[int] = None
    timeout: Optional[int] = None


def M(id, what, file, old, new, nth=None, targets=None, tests=None, **kw):
    """A mutant with one textual replacement, the common case."""
    return Mutant(id, what, [Edit(file, old, new, nth)], targets, tests, **kw)
