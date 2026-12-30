---
name: Bug report
about: Something does not work as it should
labels: bug
---

<!--
Security issues do not go here. A vulnerability is reported privately, as SECURITY.md says:
a public issue tells everyone before there is a fix.
-->

## Version

<!-- The commit (`git rev-parse HEAD`) or the release, and `oeme-node --version`. -->

## Environment

<!-- OS and kernel, compiler and CMake preset if you built it, or the container image's tag. -->

## Configuration

<!--
The node's TOML file, or `oeme-config print FILE` (secrets are printed "hidden"), and the
role: primary, standby, replica or witness. For the core embedded in your own program, the
configuration structs you pass.
-->

## How to reproduce

<!--
The smallest input that shows it: a command stream, a test case, or a journal run folder
(`journal.dir/run-<epoch>`, snapshots included) that replays to the fault
(`oeme-journal replay --config NODE_TOML RUN_FOLDER`). Say how to run it. Attach files rather
than pasting long ones.
-->

## Expected

<!-- What should have happened. -->

## Actual

<!-- What happened instead: result codes, events, log lines, a crash's backtrace. -->
