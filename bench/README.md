# bench

The benchmarks and the scripts that build and run them on the bench hosts. A host is prepared
for latency measurements by `scripts/host-check.sh`, which says what is missing and sets up what
can be changed after boot; two runs are compared against their spread by `scripts/compare.py`.

## Programs

| File | Builds | What it is |
|---|---|---|
| `main.cpp`, `options.cpp`, `scenario.cpp`, `tape.cpp` and their headers, `workload.hpp`, `report.hpp`, `counters.hpp` | `oeme_bench` | The core under a generated stream: throughput, latency, the venue profile, scenarios |
| `failover.cpp` | `oeme_failover` | The failover test bed: primary, standby, witness, gateway and verifier in one binary |
| `load_main.cpp`, `load.cpp`, `load.hpp` | `oeme-load` | Load through a node's gateway: `prepare` writes a node's configuration, reference data and sessions for a scenario, `run` sends the scenario's stream to that node's gateway |

## Settings

A run of `oeme_bench` is a node's configuration -- the sections of
[deploy/config/settings.md](../deploy/config/settings.md) -- and the benchmark's own settings,
[settings.md](settings.md): `[scenario]`, `[run]`, `[workload]`, `[tape]`, `[standby]`, `[link]`,
`[report]`.
Both come from a scenario file and the command line, the command line applying over the file in
its order:

    oeme_bench --scenario venue.toml --matching 8 --set workload.skew=1.0

Each flag names a setting: `--matching 4` is `--set pipeline.matching_shards=4`, `--wait block` is
`--set pipeline.wait_strategy=BLOCKING`, `--journal-dir D` sets `journal.dir` and
`journal.enabled`. A profile (`--profile W5`) sets its knobs under everything given. No setting
comes from the environment; the environment gives only `OEME_PERF_CTL` (a FIFO to which the run
writes `enable` and `disable` around what it measures, for `perf --control`), and `GLIBC_TUNABLES`
is reported.
`--print-config` prints the effective settings as a scenario file of the same run, and runs
nothing; `--settings-table` prints the benchmark's table, which `settings.md` is and a test holds
it to. The node's rules between settings (those `oeme-config check` applies) hold wherever the
run builds the pipeline itself: not for `run.matching_only` or `run.layer`, which build none and
give each thread a CPU of `--pin`, nor for a run that follows a primary as its standby.

## Scenarios

A scenario is a file of settings with two more kinds of table, both documented in
[settings.md](settings.md):

- `[[timeline]]`: steps of a long run (`run.duration`), each at its time from the start of the
  schedule -- a snapshot, a symbol halted and resumed, moved to another shard, its orders or an
  account's cancelled, a mark price, a new rate, a burst, a comparison with the standby, a check
  of the balances;
- `[[criteria]]`: what the run must show -- a measure at least or at most a value. A measure is one
  of the named ones (throughput, latency percentiles, lag, memory growth, pauses, failures) or an
  answer count, `answers.COMMAND.RESULT`.

`--report FILE` writes the JSON report: the scenario, the build, the host, the effective
configuration and its fingerprint, every measure, every run, the timeline's steps as they went,
and each criterion's verdict. A long run also writes a JSON line a minute beside it
(`FILE.minutes.jsonl` for `FILE.json`), flushed as it goes, so that a run that dies leaves what it
measured. A run whose criteria fail exits with 3.

`scripts/compare.py` reads two reports of a scenario, or several a side, and says which measures
moved outside the spread and which way.

## Scripts

| Script | What it does |
|---|---|
| `scripts/pgo.sh` | The release build of `oeme_bench`, from a profile of the venue: the build a release uses, and the one to measure both sides of an A/B with |
| `scripts/perf-check.sh` | A regression verdict of one build against another, run on a bench host |
| `scripts/perf-ci.sh` | The same check end to end from the development machine: builds a commit and the working tree, runs `perf-check.sh` on a host |
| `scripts/host-check.sh` | Whether a Linux host is set up to measure latency; sets up what can be changed after boot |
| `scripts/compare.py` | What moved between two scenario reports, against the spread |
| `scripts/flamegraph.py` | A flame graph from `perf script`, with nothing to install |
| `scripts/failover-chaos.sh` | `kill -9` of the primary under load on the two hosts, the standby promoted by hand |
| `scripts/failover-witness.sh` | Failover decided by a witness, and the network partitions |
| `scripts/d-day.sh` | An hour and a half through the gateway on the two hosts: the standby killed, the primary restarted with its standby running, a failover with the old primary rejoining over the link |
| `scripts/failover-short.sh` | A few minutes on the two hosts, folders on tmpfs: a switchover and back, a restart, a standby seeded over the link, a failover and a rejoin; `MEASURE=1` gives the answers' latency under `ACK=RECEIVED` or `WRITTEN` |
| `scripts/recovery-time.sh` | On one host, folders on tmpfs: the node's start-to-serving time against 1-8 M commands of journal, and a line extrapolating a day |
| `scripts/snapshot-pause.sh` | On one host, about five minutes: the pause a running primary's answers see at a snapshot, at D-day's rate and state, against a run without snapshots |
| `scripts/dpdk-port.sh` | Moves a NIC port to `vfio-pci` for DPDK, or gives it back to the kernel driver |
| `scripts/e2e.sh` | A node on one host and `oeme-load` on the other over the direct link, for a given time |
| `scripts/soak.sh`, `scripts/oeme-soak@.service` | A long run under systemd on a bench host: installs the unit, starts, reports and stops a named run |
| `scripts/node-soak.sh` | The node through the gateway for hours on the two hosts, its folders on tmpfs, each process's memory and descriptors sampled |
| `scripts/soak-check.py` | Judges a node soak's samples: memory and descriptors flat after the warm-up, retention and snapshot age bounded |

## Results

A run's raw output goes to `results/<date>-<host>-<series>/`, which git ignores:
it stays on the machine that ran it, and raw results are not part of the repository.
