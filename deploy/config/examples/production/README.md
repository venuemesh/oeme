# Production examples

A primary, its standby and their witness configured for real money, with reference data and a
sessions file. Each runs under `node.profile = "production"`: the node refuses to start on a
setting that is valid but unsafe, and `oeme-node FILE --check` lists every such finding with
the other errors. These files pass every rule; the examples one folder up are
for a first run and only warn.

| File | Installed as | What |
|---|---|---|
| [primary.toml](primary.toml) | `/etc/oeme/node.toml` on host 1 | journals and archives, replicates under the cluster's key, holds its role by the witness, serves order entry, the feed and named operators |
| [standby.toml](standby.toml) | `/etc/oeme/node.toml` on host 2 | the same, as a standby: promoted, it binds what the primary binds |
| [witness.toml](witness.toml) | `/etc/oeme/node.toml` on host 3 | the third vote; journals nothing |
| [reference.toml](reference.toml) | `/etc/oeme/reference.toml` on hosts 1 and 2 | symbols with price bands, volatility halts and notional limits, account classes, accounts |
| [sessions](sessions) | `/etc/oeme/sessions` on hosts 1 and 2, mode 0600 | the members' sessions: account, key hash, rate, role |

## What the profile asks, and where these files give it

| Rule | Here |
|---|---|
| the journal is archived | `journal.archive_command` runs the installed `archive-copy.sh` into a folder per node, `/srv/oeme-archive/node-N` |
| a replication or witness address off loopback has the cluster's key | `replication.key_file` on all three |
| an adjust-balance is bounded | `admin.adjust_limit` |
| each admin request is a named person's | `admin.operators` and `admin.socket_group` |
| every trading symbol has a price band | `band_bps` on each symbol |
| a volatility halt has ticks to end its auction | `halt_bps` with `node.tick_ms = 100` |
| no futures setting that does nothing | marks from the books and no funding interval (funding needs an index feeder: `mark_source = "ADMIN"` with the admin socket on) |

The examples one folder up fail the first, third, fourth and fifth rules: their journals are
deleted unarchived, an adjustment has no bound, the admin socket names nobody, and their symbols
have no price band.

## Installing

On each host, as root, with the node's user made as deploy/node/README.md says:

    install -d -m 0750 -o oeme -g oeme /etc/oeme
    install -m 0600 -o oeme -g oeme primary.toml /etc/oeme/node.toml   # standby.toml, witness.toml
    install -m 0600 -o oeme -g oeme reference.toml sessions /etc/oeme/

- **The cluster's key**, one file copied to the three hosts, mode 0600, owned by `oeme`:

      head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > cluster.key && echo >> cluster.key

- **The archive.** Mount it at `/srv/oeme-archive` (NFS, a second disk) on hosts 1 and 2, make
  `node-1` and `node-2` in it owned by `oeme`, and let the unit write there:
  `ReadWritePaths=/srv/oeme-archive` in a drop-in (`systemctl edit oeme-node`). Each node
  copies its own closed files; a restore (`restore.sh`, whose header gives the steps) takes the
  folder of the node that held the newest run. The image has the scripts at the same path as
  `cmake --install`.
- **The operators.** `admin.operators` names the file that maps each operator's user id on the host
  to the operator; `admin.socket_group` is the group whose members may connect to
  `journal.dir/admin.sock`. Make a user for each person and put them in the group: an admin request
  is then the person whose uid opened the connection, and that operator is written into the
  journal with every command it causes. The node must be in the group too, or it does not start:
  `SupplementaryGroups=oeme-ops` in a drop-in (`systemctl edit oeme-node`). The group must
  be able to search `journal.dir` and the folders above it: `/var/lib/oeme`, the unit's
  `StateDirectory`, is mode 0711, so others may pass through to the socket but list nothing (a
  folder an older unit made 0750 needs `chmod 0711 /var/lib/oeme` once). The operators file is
  owned by root, mode 0644.
- **The sessions.** Replace the placeholder hashes: `oeme-config new-session` prints a key to
  give the member and its hash for the file. The same file on both nodes.
- **The addresses.** `192.0.2.x` is the private link between the three hosts, `198.51.100.x` the
  members' side (or a TLS terminator's, with `gateway.proxy_protocol`). Use your own.

Then check each file and the host it runs on, before the first start:

    oeme-node /etc/oeme/node.toml --check        # "ok", or every error
    oeme-node /etc/oeme/node.toml --host-check   # with the node stopped: CPUs, clock, disk, ports

## Ports

| Port | Setting | Bound by |
|---|---|---|
| 9000 | `gateway.port` | the primary; a standby once promoted |
| 9200 | `feed.port` | the primary; a standby once promoted |
| 9300 | `witness.port` | the witness |
| 9400 | `metrics.port` (9401 on the witness) | every node, from its start |
| 9500 | `replication.port` | the primary; a standby once promoted |

A node exporter keeps its own 9100. `--host-check` fails on any of these ports that another program
holds: on a standby that is a promotion that would fail when it is needed.

## The audit log

The lifecycle log, which holds every admin request with its operator, goes to journald. Send it
off the host and seal it there: deploy/journald.
