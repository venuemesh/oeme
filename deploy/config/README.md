# A node's configuration

[oeme-node.toml](oeme-node.toml) is every setting a node reads, at its default, each with its
description, class and range above it. It is
what `oeme-config print` writes, and a test holds it to that; after a change to the table of
settings, regenerate it and [settings.md](settings.md), the same settings as a table:

    ./dev.sh build/gcc-debug/src/config/oeme-config print > deploy/config/oeme-node.toml
    ./dev.sh build/gcc-debug/src/config/oeme-config table > deploy/config/settings.md

A node's own file names only what differs from the defaults. To check one:

    oeme-config check node.toml     # every error with its line, or the fingerprint
    oeme-config print node.toml     # the effective configuration

Over the file, each setting's environment variable applies, `OEME_<SECTION>_<KEY>`, and over
both, `--set section.key=value` on the command line. Such a value is text, read by the setting's
kind: `true`, `4`, `0x5EED`, `BUSY_SPIN`, a CPU list `8-15,7`. An error names the variable or the
`--set` that gave it:

    OEME_PIPELINE_MATCHING_SHARDS=4 oeme-config print node.toml --set cpu.stages=8-15,7

Classes: `restart` is read at start; `state` changes answers, so a primary and its standby must
agree on it, and it is in the fingerprint (`oeme_config_fingerprint_info`); `live` changes no
answer.

## oeme-node

`oeme-node FILE` runs one node in the role its `[node]` section names:

    oeme-node primary.toml                 # run; SIGTERM stops it, SIGUSR1 promotes a standby
    oeme-node primary.toml --check         # every error, or WARN lines and "ok"
    oeme-node primary.toml --host-check    # the host: CPUs, clock, disk, limits, free ports
    oeme-node primary.toml --print-config  # the effective configuration
    oeme-node primary.toml --state-hash    # a stopped node's folder: role, epoch, state hash

`--state-hash` recovers what the folder holds as a start would, without starting: a primary and its
standby, both stopped, say the same hash. Run it on a stopped node only.

[examples/](examples/) has a primary, its standby and their witness, and reference data:

| File | What |
|---|---|
| [primary.toml](examples/primary.toml) | journals into `journal.dir/run-<epoch>`, replicates, holds its role by the witness's lease |
| [standby.toml](examples/standby.toml) | follows the primary (`standby.of` may list several of its addresses); promoted, it is the primary of the next epoch |
| [witness.toml](examples/witness.toml) | the third vote, on a third machine |
| [reference.toml](examples/reference.toml) | symbols, account classes, accounts and deposits, applied when a primary begins a run |
| [production/](examples/production/README.md) | the same line for real money, with a sessions file: `node.profile = "production"`, archive, keys, adjust limit, operators, bands, ticks, order entry and the feed |

The four above are for a first run: `--check` passes the primary and the standby with `WARN` lines,
the settings the production profile would refuse, and the primary's reference data
warns of its symbols without `band_bps`. Replication listens on 9500 in every example, since a
node exporter keeps 9100.

A **primary** begins from the newest whole snapshot of its run and the journal after it. With none,
it begins the run: an empty core's snapshot 0, then the reference data as sequenced commands, which
its standby receives like any other. If the reference data is refused, the run is set aside
(`run-<epoch>.refused-<time>`) and the next start begins it again. It snapshots every
`snapshot.interval_s` and keeps the newest `snapshot.keep`, with the journal after the oldest of
them. On SIGTERM it answers what it took, snapshots, and stops. A snapshot taken under other rules
(another fingerprint) is refused.

A **standby** keeps its copy of the primary's run under the same folder name, with snapshots of its
own. Promoted -- by the witness, or by SIGUSR1 once its operator knows the primary is gone -- it tells
the old primary of the new epoch if it can reach it, begins `run-<epoch+1>` from what it holds, and
writes `journal.dir/node.state`: the next start of the same configuration is the primary of that
epoch. A replicated primary that starts again waits for its standby, takes what the standby holds
past its own disk, and both begin the next run from that state; a standby with
nothing is seeded over the link from the primary's newest snapshot. `oeme-config admin
SOCKET switchover` hands the role to the standby, and the old primary follows `standby.of`.

What a node does is a line of JSON each on stderr, the main ones `profile_warning`, `starting`, `run_begun`,
`recovered`, `reference_applied`, `serving`, `snapshot`, `snapshot_dropped`, `standby_connected`,
`standby_lost`, `answering_alone`, `standby_whole`, `primary_connected`, `primary_lost`,
`waiting_for_standby`, `standby_met`, `fetched`, `restarting_alone`, `next_run`, `seeding`,
`seeded`, `switching_over`, `handed_over`, `rejoining`, `granted`, `promoted`, `fenced`, `halted`,
`failed`, `stopping`, `stopped`, `cannot_start`, `exited`. Exit codes: 0 stopped, 1 could not start, 2 halted (fenced by a newer epoch, or a standby
that cannot go on), 3 failed while serving (a restart recovers). The image and the systemd unit are
in [../node](../node/README.md).

## Reference data

[reference.md](reference.md) is every key of the four tables, generated:

    ./dev.sh build/gcc-debug/src/config/oeme-config reference > deploy/config/reference.md
    oeme-config check-reference reference.toml   # every error with its line, or "ok"
