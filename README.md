# OEME

OEME (Open Exchange Matching Engine) is an exchange core in C++23: an in-memory, deterministic
engine that matches orders, checks risk before a trade and settles it after, journals and
snapshots its state, and replicates it to a standby. It runs on its own as `oeme-node`, a server
with order entry, a market-data feed, an admin socket and metrics, or embedded as a CMake
package.

**Status.** Under active development. It is not yet in production use anywhere, there are no
releases yet, and the wire protocols, file formats and configuration may still change without
notice.

## What is in it

- **Matching.** One order book per symbol, `OrderBookLean`: a FIFO queue of 64-byte order
  records per price level, a price ladder and a bucketed id index, its records and levels reused
  from free lists rather than allocated per order. Order types GTC, IOC and FOK (IOC and FOK also
  against a total-amount cap), market within a price band, stop-limit and stop-market, icebergs,
  auctions, self-trade prevention. A second, deliberately simple book, `OrderBookNaive`, is the
  oracle: a randomised test drives both with the same command stream and requires them to agree
  on every result, every event and the state they end in.
- **Risk and settlement.** Pre-trade checks and post-trade settlement for fully funded spot pairs
  and for futures with margin, positions, mark prices, liquidation, deleveraging and funding.
  Fees and maker rebates. The command fuzzer checks after every command that money moved only
  where the command may move it; tests and benchmark scenarios check that every currency's total
  holds.
- **The pipeline.** Commands go through a pre-allocated ring buffer, with a thread per stage:
  grouping, the journal when it is on, risk (sharded by account), matching (sharded by symbol),
  results. The same handlers also run single-threaded (`ExchangeCore`), and the two are required
  to agree.
- **Persistence.** An LZ4-compressed journal of every command and periodic snapshots; a restarted
  node recovers from them. Journals can be archived, and decoded, searched and replayed with
  `oeme-journal`.
- **Replication.** A primary streams its journal to a standby, which can take over; a witness
  holds the lease that decides which of the two is primary, so that a partition does not leave
  two. Optional asynchronous replicas. The link runs over TCP, or over DPDK when built with
  `OEME_DPDK=ON`.
- **The node.** `oeme-node` runs one role (primary, standby, asynchronous replica or witness)
  from a TOML file: the gateway (binary order entry over TCP, per-session keys and rate limits),
  the feed (market data), an admin Unix socket for operators, and metrics in the Prometheus text
  format.
- **Tools.** `oeme-config` checks and prints configurations and talks to a node's admin socket,
  `oeme-client` talks to a gateway, `oeme-journal` reads journals; the benchmark harness
  `oeme_bench`, the load generator `oeme-load` and the failover driver `oeme_failover` live in
  [bench/](bench/).

## How it differs

The pipeline is built from known designs: a pre-allocated ring buffer with a thread per stage
(the LMAX Disruptor), one thread per shard taking commands strictly in order, and checks before
matching with settlement after it (the stage layout of exchange-core). What OEME adds:

- **Risk answers ahead of settlement.** A command's pre-trade check does not wait for the trades
  before it to settle. A refusal it would give is decided again once they have, so every answer
  is the one strict order gives (`pipeline.risk_ahead`, on by default).
- **Correctness checked, not assumed.** The pipelined and the single-threaded core must agree,
  and so must the fast book and its oracle. The command fuzzer checks the money after every
  command. A probe compares a standby's state hash with the primary's at a mark in the stream.
  Every decoder and both books are fuzzed, and the whole suite runs under AddressSanitizer with
  UndefinedBehaviorSanitizer and under ThreadSanitizer.
- **A node, not only an engine.** Order entry with per-session keys and rate limits, a
  market-data feed, an admin socket and metrics come with it, and so do replication to a standby
  that takes over, a witness whose lease keeps a partition from making two primaries,
  asynchronous replicas and a replication link over DPDK.
- **Futures beside spot.** Margin, positions, mark prices, liquidation, deleveraging and funding
  run in the same core as fully funded spot pairs.
- **Latency as a checked target.** [bench/scripts/perf-check.sh](bench/scripts/perf-check.sh)
  fails a build whose in-process core misses p99 2 µs or p99.9 5 µs at a million commands a
  second, and calls a slowdown a regression only beyond the spread of two builds of one code.

## Layout

| Path | What is in it |
|---|---|
| [src/core/](src/core/) | The engine: thirteen modules (model, book, risk, matching, pipeline, persistence, replication ...), one static library each; a module sees only the modules it depends on. [src/core/README.md](src/core/README.md) maps them. |
| [src/app/](src/app/) | The node: `oeme-node`, roles, the witness, the admin socket, the futures desk, host checks |
| [src/gateway/](src/gateway/) | Order entry sessions and the market-data feed |
| [src/wire/](src/wire/) | The binary formats of order entry, the feed and the admin socket |
| [src/client/](src/client/) | A client library for the gateway, and `oeme-client` |
| [src/config/](src/config/) | The table of settings, the TOML reader, `oeme-config` |
| [src/journal/](src/journal/) | `oeme-journal`, which reads and checks journals |
| [src/dpdk/](src/dpdk/) | The replication link over DPDK (`OEME_DPDK=ON`) |
| [test/](test/) | GoogleTest suites, a folder per module, and a few Python end-to-end tests |
| [fuzz/](fuzz/) | Fuzz targets for every decoder and the books; libFuzzer with clang, otherwise run by ctest |
| [bench/](bench/) | The benchmark harness, its scenarios and the scripts that run them on two hosts |
| [deploy/](deploy/) | Running a node: [configuration](deploy/config/README.md) and examples, the [container image and systemd unit](deploy/node/README.md), Prometheus and Grafana, journald |
| [tools/](tools/) | Tree checks, fuzzing campaigns, coverage, a mutation-testing runner, release packaging, the scenario console |
| [docker/](docker/) | The development image |
| [cmake/](cmake/) | Warnings, sanitizers, hardening, LTO and PGO options, dependencies, install rules |

## Building

It is built and tested on Linux, x86-64.

### With Docker

The development image holds the whole toolchain. Docker is the only thing to install; the image
builds itself the first time `./dev.sh` needs it.

```sh
./dev.sh cmake --preset gcc-debug
./dev.sh cmake --build --preset gcc-debug
./dev.sh ctest --preset gcc-debug
```

`./dev.sh shell` opens a shell in the container (the repository is mounted at `/work`), and
`./dev.sh <command>` runs one command there. It works from a Linux shell and from Git Bash on
Windows.

Both steps need network access. Building the image downloads Debian packages (from
snapshot.debian.org, pinned to one day) and the DPDK release tarball. The first configure clones
LZ4 v1.10.0, toml++ v3.4.0 and, for the tests, GoogleTest v1.18.0 from GitHub, each pinned by
commit in [cmake/Dependencies.cmake](cmake/Dependencies.cmake) and
[test/CMakeLists.txt](test/CMakeLists.txt), into `build/_deps-shared`, which every configuration
then shares.

### Without Docker

You need GCC 14 (`gcc-14`, `g++-14`) and, for the clang presets, Clang 19 (`clang-19`,
`clang++-19`; the sanitizer presets also need its runtime libraries), CMake 3.28 or newer,
Ninja, git, and network access for the first configure as above. Python 3 is optional: without
it the few Python tests are left out. ccache is optional too: set
`OEME_COMPILER_LAUNCHER=ccache` before configuring to use it (the development image does).

```sh
cmake --preset gcc-debug
cmake --build --preset gcc-debug
ctest --preset gcc-debug
```

### Presets

[CMakePresets.json](CMakePresets.json) has a configure, build and test preset for each
configuration, each building in `build/<preset>`:

| Preset | |
|---|---|
| `gcc-debug` | GCC 14, Debug |
| `gcc-release` | GCC 14, Release with LTO and hardening |
| `clang-debug` | Clang 19, Debug |
| `clang-release` | Clang 19, Release with LTO and hardening |
| `clang-asan` | Clang 19, Debug, AddressSanitizer and UndefinedBehaviorSanitizer |
| `clang-tsan` | Clang 19, Debug, ThreadSanitizer |

`./dev.sh ./ci.sh` runs all of them, the tree checks (`tools/check_tree.py`), the scenario
console's tests, the checks of the Prometheus rules and dashboard, a check of the installed
package and clang-tidy; `--only <step>` runs one step.
The release build of the node as it is meant to be deployed (g++ with a profile taken from a
benchmark run) is `bench/scripts/pgo.sh`.

### Tests

There are about 2,500 test cases, more once the parameterised ones are expanded. Each carries
its module's folder as a CTest label:

```sh
ctest --preset gcc-debug -L book      # the order books' tests only
ctest --preset gcc-debug -LE slow     # without the eight slowest test programs
```

Tests labelled `timing` assert on wall-clock time and run one at a time.

### Using the core as a library

```sh
cmake --install build/gcc-release --prefix <dir>
```

installs the core as a CMake package: `find_package(oeme)` and link `oeme::core`.
[test/consumer/](test/consumer/) is a minimal project that does so.

## Running a node

A node reads one TOML file that names its role and whatever differs from the defaults.
[deploy/config/examples/](deploy/config/examples/) has a primary, its standby, their witness
and reference data (accounts and symbols); [deploy/config/README.md](deploy/config/README.md)
explains them and `oeme-config`. Every setting, with its default, range and environment
variable, is listed in [deploy/config/settings.md](deploy/config/settings.md).

```sh
oeme-node primary.toml --check    # every error in the file, or "ok"
oeme-node primary.toml            # run; SIGTERM stops it, SIGUSR1 promotes a standby
```

[deploy/node/](deploy/node/README.md) builds the container image and has the systemd unit;
[deploy/observability/](deploy/observability/README.md) has Prometheus rules and a Grafana
dashboard for the node's metrics. Before exposing a node to a network, read
[SECURITY.md](SECURITY.md): none of its ports is encrypted, the metrics have no authentication,
and replication and the witness want the cluster's key and a private link.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a
vulnerability as [SECURITY.md](SECURITY.md) says, not in a public issue.

## Acknowledgements

The design of the processing pipeline was inspired by
[exchange-core](https://github.com/exchange-core/exchange-core) and the
[LMAX Disruptor](https://lmax-exchange.github.io/disruptor/).

## Licence

Apache License 2.0: see [LICENSE](LICENSE) and [NOTICE](NOTICE). The binaries include LZ4
(BSD-2-Clause) and toml++ (MIT), and a build with `OEME_DPDK=ON` also DPDK (BSD-3-Clause); their
licences are in [THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES).
