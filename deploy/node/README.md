# Running a node

`oeme-node` packaged two ways: a container image and a systemd unit. Either runs one
node in the role its file names. The files and their settings are in [../config](../config/README.md),
with an example for each role.

## The image

[Dockerfile](Dockerfile) builds `oeme-node` and `oeme-config` as a release is built:
g++ and a profile of the venue, taken in the build by `bench/scripts/pgo.sh`. The build runs from the
repository's root:

    docker build -f deploy/node/Dockerfile -t oeme-node .
    docker build -f deploy/node/Dockerfile --build-arg PGO=0 -t oeme-node .   # no profile, quicker

Two trainings differ ~1% in speed. To build the same code again, keep the profile of a build and
give it back as `PGO_PROFILE`, a folder in the build context outside `build/` (which is not sent).
The build id still differs from the trained build's: the profile's path is in the debug information.

    docker build -f deploy/node/Dockerfile --target build -t oeme-node-build .
    docker create --name pgo oeme-node-build && docker cp pgo:/src/build/pgo/gcda pgo-profile \
        && docker rm pgo
    docker build -f deploy/node/Dockerfile --build-arg PGO_PROFILE=pgo-profile -t oeme-node .

The image holds the two binaries, `deploy/config` under `/usr/local/share/oeme/config`, and
`archive-copy.sh`, `restore.sh` and `healthcheck.sh` under `/usr/local/share/oeme/scripts`, where
`cmake --install` puts them and `journal.archive_command` in the examples names the first. It runs
as the user `oeme`, reads `/etc/oeme/node.toml` and writes to `/var/lib/oeme`. Mount both,
and the archive's folder when the file archives to one:

    docker run -d --name oeme --network host --cpuset-cpus 2-11 \
        -v /etc/oeme:/etc/oeme:ro -v /var/lib/oeme:/var/lib/oeme \
        -v /srv/oeme-archive:/srv/oeme-archive \
        oeme-node
    docker exec oeme oeme-node /etc/oeme/node.toml --check
    docker kill -s USR1 oeme         # promote a standby
    docker stop -t 120 oeme          # answer what was taken, snapshot, stop

- **The host network.** Replication and the witness are latency paths; a bridge adds a hop to each.
- **The CPUs.** The node pins its threads to the cores its `cpu.*` settings name. `--cpuset-cpus`
  must include them, and nothing else should run there.
- **The stop.** `docker stop` waits 10 s by default; a snapshot of a large book needs more.
- **The folder.** `/var/lib/oeme` must belong to the image's `oeme` user (`docker run --rm
  oeme-node id` gives its uid).
- **The symbols.** The binaries are stripped; their debug information is the `symbols` stage. Export
  it with the release and check that a core dump of this build can be read with it:

      docker build -f deploy/node/Dockerfile --target symbols -o symbols .
      docker create --name binaries oeme-node && docker cp binaries:/usr/local/bin/. bin \
          && docker rm binaries
      ./dev.sh deploy/node/check-debug-symbols.sh --symbols symbols bin

  On a host with Docker and no gdb, `deploy/node/check-debug-symbols.sh --symbols symbols --no-core
  oeme-node` reads the image itself and makes every check but the core's.

  The check (`check-debug-symbols.sh`) finds each binary's debug link and its `.debug` file, compares
  their build-ids and the link's CRC, and has gdb stop at `main`, write a core, and resolve `main` to
  its source line from that core. The development container has gdb and the image's Debian; give
  `--no-core` where gdb is missing. The unit sets `LimitCORE=infinity`; systemd-coredump keeps the
  cores (`coredumpctl list oeme-node`, `coredumpctl debug`).

## The systemd unit

[oeme-node.service](oeme-node.service) runs `/usr/local/bin/oeme-node
/etc/oeme/node.toml` as the user `oeme`, in `/var/lib/oeme`. `cmake --install` puts the
binaries in `bin` and the unit and the configuration in `share/oeme`:

    sudo useradd --system --user-group --home-dir /var/lib/oeme --shell /usr/sbin/nologin oeme
    sudo cp /usr/local/share/oeme/systemd/oeme-node.service /etc/systemd/system/
    sudo cp /usr/local/share/oeme/config/examples/primary.toml /etc/oeme/node.toml
    sudo systemctl enable --now oeme-node

For real money start from `config/examples/production` instead (its README), whose files run under
`node.profile = "production"`.

The unit checks the file before every start (`--check`): an error, or under the production profile
a setting unsafe with real money, keeps the node down; without the profile those are `WARN` lines
in the journal. Then it checks the host (`--host-check`, run with `-+`: a FAIL is logged and does
not stop the start, and it runs outside the sandbox so that it can read the clock): the CPUs, the
clock, the journal's disk, the limits, and each port the node binds now or once promoted, which
another program must not hold. Promote a standby with
`systemctl kill --kill-whom=main -s SIGUSR1 oeme-node`: the bare form signals every process of
the unit, an archive command's copy among them. A restarted primary that waits for its standby, or
a standby being seeded, may take longer than `TimeoutStartSec`; the node extends the start timeout
while it waits (`EXTEND_TIMEOUT_USEC`), and `systemctl status` names the wait.

How a stop and a restart work:

| Exit | Meaning | The unit |
|---|---|---|
| 0 | stopped on SIGTERM: everything taken was answered and a snapshot taken | stays down |
| 1 | could not start: its files, a snapshot under other rules, refused reference data | stays down |
| 2 | halted: fenced by a newer epoch, or a standby that cannot go on | stays down |
| 3 | a stage failed while serving | restarted; the restart recovers |
| signal | a crash | restarted; the restart recovers |

A replicated primary that restarts waits for its standby (`replication.restart_wait_s`): whichever
of the two holds more brings the other up to it, and both begin the next run, whose commands are
numbered from 0 again. A standby that holds nothing is seeded from the primary's newest snapshot.

Two sections are the host's to fill in:
- **CPU.** `CPUAffinity` is the node's cores, the ones its `cpu.*` settings pin to. Keep other work
  off them with `host-check.sh` (`bench/scripts`) and the kernel's `isolcpus`.
- **Memory.** `MemoryMax` is what the node is measured to hold plus room. The ring, the books and a
  standby's queue (`standby.queue_mb`) are taken at start. Swap is off for the node.

The lifecycle log is in the journal: `journalctl -u oeme-node -o cat`, one JSON line an event.
It is also the audit log of the admin socket (`admin` lines, with the operator): forward it off the
host and seal it, as [../journald](../journald/README.md) says.
