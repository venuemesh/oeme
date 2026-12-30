# Changelog

All notable changes to this project are recorded in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-30

The first public release.

### Added

- **OEME**: the Open Exchange Matching Engine. The namespace `oeme::`, the headers
  `oeme/...`, the CMake package `oeme`, and the binaries `oeme-node`, `oeme-journal`,
  `oeme-client`, `oeme-config` and `oeme-load`.
- **The matching core**: an in-memory, deterministic state machine that keeps order books and
  accounts. Two order books with one interface: a naive one kept as the oracle, and the lean one
  the engine runs, checked against each other on randomised command streams. Order types GTC,
  IOC and FOK (IOC and FOK also against a total-amount cap), market within a price band,
  stop-limit and stop-market, icebergs, post-only, expiry by time, self-trade prevention; place,
  cancel, move, reduce, increase and replace; mass cancels by account, by symbol and by user;
  symbol status, volatility halts and an uncross.
- **Risk**: pre-trade risk control and post-trade settlement in spot and margin modes, account
  classes and their rules, user suspension, balance adjustments and a withdrawal hold, settle and
  cancel cycle.
- **The pipeline**: a pre-allocated ring buffer with a thread per stage, risk sharded by user and
  matching by symbol, symbols movable between matching shards while running, and report queries
  answered by every shard and merged. A single-threaded core runs the same handlers, as the
  oracle for the pipelined one. Order records, price levels and events come from pools rather
  than being allocated per command.
- **The journal and snapshots**: an LZ4-compressed journal and snapshots that a restarted node
  recovers from, in any shard layout (a snapshot is read back only by a core of the layout that
  wrote it); archiving and restore scripts; `oeme-journal`, which dumps a journal, filtered, and
  replays it to any point.
- **Formats and protocols at version 1**: the journal, the snapshots, order entry, the feed and
  the replication link. Each later release is to read what the one before it wrote; a client or a
  peer of a version not served is refused at its first message.
- **Replication with a witness**: a primary streams its journal to a standby over TCP; a witness
  holds the primary's lease, and grants the next epoch to the standby only once that lease has
  run out, so that two primaries are never both obeyed. Optional cluster key: peers prove it with
  HMAC-SHA256, and every replication message can carry a MAC. An optional replication link over
  DPDK (`OEME_DPDK=ON`).
- **The gateway and the feed**: order entry over TCP with session keys proved by a
  challenge-response login, roles that limit a session, per-address connection limits and the
  PROXY protocol v2 behind a TLS terminator; a market data feed for subscribers; `oeme-client`
  and a client library to trade and watch a book.
- **Futures**: mark prices, margin scans and liquidations, deleveraging, funding and final
  settlement, driven by a futures desk in the node.
- **The node**: `oeme-node` runs a primary, a standby, an asynchronous replica or a witness from
  one TOML file;
  `oeme-config` checks and prints a configuration and makes session keys; an administration
  socket; metrics, a liveness endpoint and a lifecycle log.
- **Deployment**: a systemd unit, a container image (`deploy/node/Dockerfile`) with its
  healthcheck, example configurations, a Prometheus, Alertmanager and Grafana stack, and journald
  forwarding settings.
- **Tooling**: the core installs as a CMake package (`find_package(oeme)`); fuzz targets for
  every decoder and the command contract; a benchmark and load generator; a release script whose
  archives are byte-for-byte the same for the same build, with an SBOM and checksums, signed when
  given a key. Third-party licences are in
  THIRD-PARTY-NOTICES, shipped with the binaries and in the image.
