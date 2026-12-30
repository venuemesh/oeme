# Contributing

Thank you for wanting to help. This project keeps a few rules that are stricter than usual: they
are what lets a change to a matching engine be trusted, so a change that skips one will be asked
to go back and do it.

Everyone taking part is expected to follow the [code of conduct](CODE_OF_CONDUCT.md). A
vulnerability is reported as [SECURITY.md](SECURITY.md) says, never in a public issue.

## Building and testing

The [README](README.md#building) says how to build, with Docker or without. In short, inside the
development container:

```sh
./dev.sh cmake --preset gcc-debug
./dev.sh cmake --build --preset gcc-debug
./dev.sh ctest --preset gcc-debug
```

Before sending a change, run the full check:

```sh
./dev.sh ./ci.sh
```

It builds and tests every preset (GCC and Clang, Debug and Release, AddressSanitizer with
UndefinedBehaviorSanitizer, ThreadSanitizer), runs the tree checks (`tools/check_tree.py`:
links, SPDX lines, no private addresses), the scenario console's tests and the checks of the
Prometheus rules and dashboard, and builds a project against the installed package. A change is
ready when that is green, not when it compiles.

## The rules

1. **Test first.** A defect gets a test that fails before the fix and passes after it. A new rule
   gets a test that names it. Test names are sentences that say what holds:
   `BucketIdIndex.IdsPickedForTheUnkeyedHashAreScatteredByAKey`.
2. **Mutation testing.** Green tests show that the code does what the tests check, not that the
   tests check what matters. A change that adds or fixes behaviour comes with mutants: each undoes
   one step of the change, and a test must fail for each. They are a table in a series file under
   `tools/mutation/series/` (the format is described in its `__init__.py`), run with
   `./dev.sh python3 tools/mutation/mutate.py <series>`. A mutant that survives needs a test, or a
   recorded reason why no test can tell it apart (`survives=`).
3. **The core is safe against any input.** Any value in any field of a command gets a result code
   and leaves the core consistent. A change that adds a field or a command extends the fuzz target
   that checks this ([fuzz/command_fuzz.cpp](fuzz/command_fuzz.cpp)), and a change to a decoder
   extends its fuzz target in [fuzz/](fuzz/).
4. **Speed is measured.** A change made for speed is measured with the benchmark's realistic
   profile (`oeme_bench --venue`) against the tree before it, on release builds made by
   `bench/scripts/pgo.sh`; `bench/scripts/perf-check.sh` compares two builds. Two builds of the
   same code differ by about 1%, so a smaller gain needs two builds a side. Say in the pull
   request what was measured and how. A change that is not faster is not kept for being clever,
   synthetic worst cases are no argument, and nothing is tuned to a test stream's quirks.

## Style

- C++23, no compiler extensions, no exceptions or RTTI on the hot path. The warnings in
  [cmake/ProjectSettings.cmake](cmake/ProjectSettings.cmake) are errors.
- [.clang-format](.clang-format) describes the layout, with lines up to 100 columns. Format only
  the lines you changed, with clang-format 19: `git clang-format-19` (in the development image)
  before committing. Do not reformat code you did not touch.
- Comments say why, not what. A comment states its reason itself rather than pointing elsewhere
  for it.
- Every source file starts with its SPDX line, `SPDX-License-Identifier: Apache-2.0`, within its
  first three lines (as a comment in C++, shell, Python, CMake, TOML, YAML and CSS);
  `tools/check_tree.py` checks it.

## Commits and pull requests

One change a commit, with a message that says what changed and why. A commit that adds behaviour
carries its tests and its mutants. Keep a pull request to one subject.

## Licence and sign-off

The project is licensed under the [Apache License 2.0](LICENSE), and every contribution is
accepted under the same licence (section 5 of the licence): by submitting it, you agree that it
is licensed so.

Sign off each commit (`git commit -s`), which adds a `Signed-off-by:` line with your name and
e-mail address. It certifies the [Developer Certificate of Origin](https://developercertificate.org/):
that you wrote the change or otherwise have the right to submit it under the project's licence.
