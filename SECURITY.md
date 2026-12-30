# Security

## Supported versions

The latest release and the main branch are supported: a fix lands on the main branch and in the
next release. Older releases are not supported.

## Reporting

Report a vulnerability privately, and not in a public issue or pull request:

- through the repository host's private vulnerability reporting, where the host offers it;
- otherwise, or if that fails, by email to the maintainer at igor.soldatov@gmail.com.

Say what input reaches what code, and what follows: a crash, a hang, state that no longer agrees
with itself, or money that appears or disappears. Name the commit or release, and the
configuration. A reproducer -- a command stream, a snapshot or journal file, a fuzzer input, a
packet capture -- is the most useful thing to send.

## What happens next

- An acknowledgement within 7 days of the report.
- An assessment within 30 days: whether it is a vulnerability under the scope below, how severe,
  and what the fix will be.
- Coordinated disclosure: the report is made public, with credit to the reporter unless they ask
  otherwise, once a fix is released, or 90 days after the report if there is none by then. The
  date can be moved by agreement with the reporter.

## The network a node expects

A node listens on up to five TCP ports and one Unix socket. None of them is encrypted.

| Port | Settings | Default address | Who connects | Authentication |
|---|---|---|---|---|
| Order entry | `gateway.address`, `gateway.port` | `0.0.0.0` | clients | a session key, proved over the connection's challenge; the key is not sent, and the node keeps only its hash |
| Market data | `feed.address`, `feed.port` | `0.0.0.0` | anyone | none; read only |
| Replication | `replication.address`, `replication.port` | `127.0.0.1` | the standby | with `replication.key_file`, a challenge each way under the cluster's key, and a MAC on every message; none without |
| Asynchronous replicas | `replication.address`, `replication.async_port` | `127.0.0.1` | the replicas | as replication |
| Witness | `witness.listen_address`, `witness.port` | `127.0.0.1` | the primary and the standby | with `replication.key_file`, a fresh MAC on every question and answer; none without |
| Metrics | `metrics.address`, `metrics.port` | `127.0.0.1` | a scraper | none |
| Administration | `journal.dir/admin.sock` | -- | the operator | the socket's mode, 0600, or 0660 for the members of `admin.socket_group`; with `admin.operators`, only the users it lists |

**Order entry and market data** are made to face clients that are not trusted. A connection that
has not logged in, or has not subscribed, is closed after a deadline; each address may hold only a
few of them; a client that does not read is dropped once its send buffer fills. A login proves the
session key with an HMAC over a nonce the gateway draws for that connection, so a login seen on
the wire cannot be replayed and the key never crosses it. The sessions file holds each key's
SHA-256, not the key: the file alone does not log anyone in. A session may
have two keys while one replaces the other, and a role that limits it to cancels or to queries.
Every login, refused login, logout and disconnect is a line of the node's lifecycle log, with the
session, the client's address and the reason. Orders, fills and balances still travel
in the clear: a gateway or a feed reached over a network you do not control belongs behind TLS
termination or a VPN. Behind a terminator, `gateway.proxy_protocol` and `feed.proxy_protocol` take
each client's address from the terminator's PROXY protocol v2 header for the per-address limits;
the node believes that header, so with them on the ports must be reachable from the terminator
only: a client that reaches them directly can claim any address.

**Replication and the witness** without a key trust whoever reaches them: a peer on the replication
port that knows the cluster's configuration can pose as the standby or fence the primary; one on
the witness port can hold back a failover or allow two primaries. With `replication.key_file` (a
file of mode 0600 holding the cluster's key, the same on the primary, the standby and the witness)
every peer proves the key with HMAC-SHA256 before it is heard: the standby and the primary each
other at the greeting, a fence only once proved, and every question to the witness and its answer,
none of them twice. With `replication.frame_mac` (on by default with a key) every replication
message carries a MAC as well, so that one who can write into the link cannot forge, replay or
reorder what passes. The traffic is not encrypted: whoever can read the link reads the orders.
The asynchronous replicas' port takes the same greeting under the same key. All of them still
bind to loopback unless told otherwise; give them a private link or a firewall that admits only
the cluster's own hosts, and a key wherever that link is not a cable of their own.

**Metrics** trust whoever reaches them; they show positions and volumes, and bind to loopback
unless told otherwise.

## What is in scope

**The core's input contract:** for any value of every field of a command that is not a pointer,
the core answers with a result code and stays consistent; it never has undefined behaviour. A
command that breaks this is a vulnerability whoever is allowed to send it. `fuzz/command_fuzz.cpp`
checks the contract.

**Files the core reads back:** a snapshot, a journal, or a replication frame that is damaged or
crafted must be refused, not half read. `fuzz/snapshot_read_fuzz.cpp`,
`fuzz/journal_read_fuzz.cpp` and `fuzz/replication_decode_fuzz.cpp` check these.

**Order entry and market data**, against a client that has not logged in or a subscriber: memory or
time out of proportion to what it sends, a way past the session key or its proof, a message of one
session reaching another, or a client that stops the node serving others.

**The cluster's key**, where `replication.key_file` is set: a peer without the key that is heard
on the replication or witness port -- taken on as the standby, followed as the primary, fencing the
primary, or granted or refused a lease for another -- or a message forged, replayed or reordered
into a proved link while `replication.frame_mac` is on.

**Cost a client controls:** input that makes the core slow out of proportion to its size, such as
order ids chosen to collide in an index. A core given no `MatchingEngineConfig::order_id_hash_key`
draws a secret one at start; one given a key must keep it secret.

## What is not

- Anything reachable through the replication, asynchronous-replica or witness ports of a line
  without a key, through the metrics port, or through the administrative socket: these are the
  operator's, on a network the operator controls. What a peer that holds the cluster's key may do.
- Reading the replication link: its frames are in the clear, with a key or without.
- What a logged-in session may do within its account's limits and its role: its rate, its orders
  and its positions are the exchange's business rules, not a security boundary. A session that
  sends what its role does not allow and is obeyed is in scope.
- Someone who holds both the sessions file and a login seen in the clear (behind the TLS
  terminator): the two together give the key.
- The benchmark, the test harness and the scripts under `bench/` and `tools/` are tools, not a
  product.
- Transport security: the node speaks plain TCP.
