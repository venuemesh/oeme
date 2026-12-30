| Setting | Class | Default | Takes | Environment | Description |
|---|---|---|---|---|---|
| `core.risk_processing` | state | `true` | true or false | `OEME_CORE_RISK_PROCESSING` | Whether orders are checked against balances and positions; off accepts everything, for benchmarks and analytics only. |
| `core.margin_trading` | state | `false` | true or false | `OEME_CORE_MARGIN_TRADING` | Whether futures symbols are accepted and traded on margin. |
| `core.self_trade_prevention` | state | `"OFF"` | one of OFF, CANCEL_RESTING, CANCEL_INCOMING, CANCEL_BOTH | `OEME_CORE_SELF_TRADE_PREVENTION` | The venue's self-trade prevention, for an order that asks for none of its own. |
| `core.size_increase` | state | `"LOSE_PRIORITY"` | one of LOSE_PRIORITY, REJECT | `OEME_CORE_SIZE_INCREASE` | What a move that increases an order's size does: loses its time priority, or is refused. |
| `core.l2_every_command` | state | `false` | true or false | `OEME_CORE_L2_EVERY_COMMAND` | Whether every command publishes its book's L2 snapshot, rather than every l2_refresh_ms. |
| `core.l2_depth` | state | `32` | 1 to 10000 levels | `OEME_CORE_L2_DEPTH` | The levels a side of an L2 snapshot has; every ring slot reserves a snapshot, 1 GiB at most in all. |
| `core.event_pool_capacity` | restart | `1024` | 1 to 16777216 events | `OEME_CORE_EVENT_POOL_CAPACITY` | Events each shard's pool holds before it grows; with the ring's half beside them, 2^24 at most. |
| `core.order_id_hash_key` | restart | `"0x0"` | a 64-bit unsigned number, as a string | `OEME_CORE_ORDER_ID_HASH_KEY` | The key of the books' order-id hashes, as a string; "0" has each router draw one. |
| `pipeline.ring_size` | restart | `0` | 0 to 67108864 slots, 0 or a power of two | `OEME_PIPELINE_RING_SIZE` | Slots in the ring; 0 is the core's choice, 16384, or 65536 with the journal. |
| `pipeline.wait_strategy` | restart | `"BLOCKING"` | one of BUSY_SPIN, YIELDING, BLOCKING, SECOND_STEP_NO_WAIT | `OEME_PIPELINE_WAIT_STRATEGY` | How a stage waits for work. |
| `pipeline.matching_shards` | restart | `1` | 1 to 128 shards, a power of two | `OEME_PIPELINE_MATCHING_SHARDS` | Matching shards, a symbol in each one of them. |
| `pipeline.risk_shards` | restart | `1` | 1 to 64 shards, a power of two | `OEME_PIPELINE_RISK_SHARDS` | Risk shards, a user in each one of them. |
| `pipeline.group_limit` | restart | `0` | 0 to 16777216 commands | `OEME_PIPELINE_GROUP_LIMIT` | Commands in a group at most; 0 is the core's choice, 4096 or a quarter of the ring. |
| `pipeline.group_idle_ns` | restart | `10000` | 0 to 1000000000 ns | `OEME_PIPELINE_GROUP_IDLE_NS` | A group ends once the grouping stage has been this long without a command. |
| `pipeline.l2_refresh_ms` | restart | `10` | 0 to 60000 ms | `OEME_PIPELINE_L2_REFRESH_MS` | How often the grouping stage asks for the books' L2 snapshots. |
| `pipeline.risk_ahead` | restart | `true` | true or false | `OEME_PIPELINE_RISK_AHEAD` | Whether R1 answers orders ahead of R2's settlement. |
| `journal.enabled` | restart | `false` | true or false | `OEME_JOURNAL_ENABLED` | Whether commands are journaled, and answered only once durable. |
| `journal.dir` | restart | `""` | a string | `OEME_JOURNAL_DIR` | Where the journal and the snapshots go; empty, nowhere. |
| `journal.group_commit` | restart | `true` | true or false | `OEME_JOURNAL_GROUP_COMMIT` | Whether a thread of its own writes and syncs a group of blocks at a time. |
| `journal.compressors` | restart | `3` | 0 to 64 threads | `OEME_JOURNAL_COMPRESSORS` | Threads that compress the journal's blocks, with group commit. |
| `journal.linger_us` | restart | `50` | 0 to 1000000 us | `OEME_JOURNAL_LINGER_US` | How long a block may wait for others to share its frame. |
| `replication.enabled` | restart | `false` | true or false | `OEME_REPLICATION_ENABLED` | Whether the journal's frames go to a standby, and answers wait for it. |
| `replication.address` | restart | `"127.0.0.1"` | a string | `OEME_REPLICATION_ADDRESS` | The IPv4 address the standby connects to; without replication.key_file it trusts whoever reaches it. |
| `replication.port` | restart | `0` | 0 to 65535 | `OEME_REPLICATION_PORT` | The port the standby connects to. |
| `replication.on_loss` | restart | `"DEGRADE"` | one of WAIT, DEGRADE | `OEME_REPLICATION_ON_LOSS` | With the standby away: wait for it, or go on with the local disk. |
| `replication.loss_timeout_ms` | restart | `1000` | 1 to 3600000 ms | `OEME_REPLICATION_LOSS_TIMEOUT_MS` | How long the standby may be away before on_loss applies; under WAIT, also how long a stopping primary waits for its next acknowledgement. |
| `replication.retained_bytes` | restart | `268435456` | 1048576 to 1099511627776 bytes | `OEME_REPLICATION_RETAINED_BYTES` | What is kept of what the standby has not acknowledged; full, the pipeline waits. |
| `metrics.address` | restart | `"127.0.0.1"` | a string | `OEME_METRICS_ADDRESS` | The IPv4 address the metrics are served on; open to whoever reaches it. |
| `metrics.port` | restart | `0` | 0 to 65535 | `OEME_METRICS_PORT` | The port the metrics are served on; 0, none. |
| `metrics.stage_busy` | restart | `false` | true or false | `OEME_METRICS_STAGE_BUSY` | Whether every stage times its work. |
| `metrics.latency_sample_shift` | restart | `6` | -1 to 62 | `OEME_METRICS_LATENCY_SAMPLE_SHIFT` | One command in 2^S has its time in the core recorded; -1, none. |
| `metrics.jitter` | restart | `false` | true or false | `OEME_METRICS_JITTER` | A jitter thread that measures the host's pauses; it spins on its CPU, cpu.jitter, which should be a housekeeping one whose sibling runs no stage. |
| `metrics.jitter_threshold_ns` | restart | `10000` | 100 to 1000000000 ns | `OEME_METRICS_JITTER_THRESHOLD_NS` | The shortest gap the jitter thread counts as a pause. |
| `metrics.jitter_interval_ms` | restart | `10000` | 100 to 3600000 ms | `OEME_METRICS_JITTER_INTERVAL_MS` | The interval whose longest gap the jitter thread reports. |
| `cpu.stages` | restart | `[]` | a list of CPUs, 0 to 4095 | `OEME_CPU_STAGES` | A CPU for each stage thread, in the order the core makes them: grouping, journal, the risk shards, the matching shards, results; empty, none. |
| `cpu.flush` | restart | `-1` | -1 to 4095 | `OEME_CPU_FLUSH` | The journal flusher's CPU; -1, the scheduler's choice. |
| `cpu.sync` | restart | `-1` | -1 to 4095 | `OEME_CPU_SYNC` | The journal sync thread's CPU; -1, the scheduler's choice. |
| `cpu.compress` | restart | `[]` | a list of CPUs, 0 to 4095 | `OEME_CPU_COMPRESS` | The compressors' CPUs, one each; empty, none. |
| `cpu.replica` | restart | `-1` | -1 to 4095 | `OEME_CPU_REPLICA` | The replicator's CPU; -1, the scheduler's choice. |
| `cpu.jitter` | restart | `-1` | -1 to 4095 | `OEME_CPU_JITTER` | The jitter thread's CPU; -1, the scheduler's choice. |
| `journal.partition_mb` | restart | `256` | 0 to 1000000 MB | `OEME_JOURNAL_PARTITION_MB` | The size a journal partition grows to before the next; 0, the store's own (4,000 MB). A recovery holds about 1.5 times it. |
| `journal.archive_command` | restart | `""` | a string | `OEME_JOURNAL_ARCHIVE_COMMAND` | Copies a closed journal partition or snapshot part out: %p its path, %f its path under journal.dir; a file is deleted only after it exits 0. Empty, nothing is archived. |
| `journal.archive_poll_ms` | live | `1000` | 10 to 3600000 ms | `OEME_JOURNAL_ARCHIVE_POLL_MS` | How often closed files are looked for to archive. |
| `replication.key_file` | restart | `""` | a string | `OEME_REPLICATION_KEY_FILE` | The cluster's key, the same file on both nodes and the witness: 32 bytes or more as hex, mode 0600. Empty, peers prove nothing and anyone who reaches a port is believed. |
| `replication.cluster` | restart | `"oeme"` | a string | `OEME_REPLICATION_CLUSTER` | The cluster's name, proved with the key, so that one key does not join two clusters. |
| `replication.frame_mac` | restart | `true` | true or false | `OEME_REPLICATION_FRAME_MAC` | With a key, whether every replication message carries a MAC; off, only the greeting is proved, for a cross-connect nobody else can reach. Both nodes alike. |
| `node.role` | restart | `"PRIMARY"` | one of PRIMARY, STANDBY, REPLICA, WITNESS | `OEME_NODE_ROLE` | What the node is: a primary, a standby of one, an asynchronous replica of one on another site, or a witness. |
| `node.profile` | restart | `""` | a string | `OEME_NODE_PROFILE` | "production" refuses to start on what is unsafe with real money: the journal unarchived, a non-loopback replication or witness address without a key, no adjust limit or operators with admin on, a trading symbol without band_bps, halt_bps without node.tick_ms, futures settings that do nothing. Empty, those are warned of (--check). |
| `node.name` | restart | `"oeme"` | a string | `OEME_NODE_NAME` | The prefix of the node's files, and its name in the lifecycle log. |
| `node.id` | restart | `1` | 1 to 1000000 | `OEME_NODE_ID` | The node's number at the witness; a primary and its standby differ. |
| `node.epoch` | restart | `1` | 1 to 1099511627776 | `OEME_NODE_EPOCH` | The epoch the node starts in; a promotion since, written in journal.dir, wins. |
| `node.balance_report_s` | live | `60` | 0 to 86400 s | `OEME_NODE_BALANCE_REPORT_S` | How often a primary sums every currency into the metrics, whose sum is 0; 0, never. |
| `node.stall_s` | live | `20` | 1 to 3600 s | `OEME_NODE_STALL_S` | A stage holding work unmoved, or a role's loop not run, this long fails /livez and the systemd watchdog. |
| `node.stop_drain_s` | restart | `30` | 1 to 3600 s | `OEME_NODE_STOP_DRAIN_S` | The longest a stop waits for what was taken to be answered; past it, no stop snapshot, and the stage that held it is logged. Also the longest a report (the balance report, admin balance, the futures desk's scan) waits. |
| `node.accept_rules` | restart | `""` | a string | `OEME_NODE_ACCEPT_RULES` | The fingerprint a stop snapshot's rules had, as cannot_start logs it, for a primary to start from it under this file's; only with no journal after it. Empty, none. |
| `node.reference` | restart | `""` | a string | `OEME_NODE_REFERENCE` | The reference data file, applied when a primary begins with nothing; empty, none. |
| `snapshot.interval_s` | live | `300` | 0 to 604800 s | `OEME_SNAPSHOT_INTERVAL_S` | A snapshot every this many seconds, a primary's and a standby's, with the journal; 0, none. |
| `snapshot.keep` | live | `2` | 0 to 1000 snapshots | `OEME_SNAPSHOT_KEEP` | The newest snapshots kept, with the journal after the oldest of them; 0, all. |
| `replication.probe_s` | restart | `300` | 0 to 86400 s | `OEME_REPLICATION_PROBE_S` | A primary compares its state hash with its standby's every this many seconds, while orders flow; 0, never. |
| `replication.restart_wait_s` | restart | `30` | 0 to 86400 s | `OEME_REPLICATION_RESTART_WAIT_S` | A replicated primary that starts again waits this long for its standby, to catch up from it. |
| `replication.restart_alone` | restart | `false` | true or false | `OEME_REPLICATION_RESTART_ALONE` | Whether a primary that starts again serves without its standby once the wait is over, though nothing says its disk holds everything answered. |
| `replication.async_port` | restart | `0` | 0 to 65535 | `OEME_REPLICATION_ASYNC_PORT` | The port a primary's asynchronous replicas follow its journal on, sent only what is answered; 0, none. |
| `standby.of` | restart | `""` | a string | `OEME_STANDBY_OF` | The other node: a standby's primary, and whom a primary follows after a switchover or a rejoin; every address of its replication port, host:port, comma-separated. A replica's: every primary's replication.async_port. |
| `standby.ack` | restart | `"WRITTEN"` | one of RECEIVED, WRITTEN, DURABLE | `OEME_STANDBY_ACK` | When a standby acknowledges a frame: received, written, or synced too. |
| `standby.queue_mb` | restart | `1024` | 1 to 1000000 MB | `OEME_STANDBY_QUEUE_MB` | The most a standby's queues hold; full, it stops reading the link. |
| `standby.silence_ms` | restart | `0` | 0 to 3600000 ms | `OEME_STANDBY_SILENCE_MS` | A primary silent this long is taken for gone; 0, never. Needed with a witness. |
| `witness.address` | restart | `""` | a string | `OEME_WITNESS_ADDRESS` | The witnesses a primary and a standby ask, host:port each, comma-separated: one, or an odd number of which a majority decides; empty, none. |
| `witness.listen_address` | restart | `"127.0.0.1"` | a string | `OEME_WITNESS_LISTEN_ADDRESS` | The IPv4 address a witness listens on; without replication.key_file it trusts whoever reaches it. |
| `witness.port` | restart | `0` | 0 to 65535 | `OEME_WITNESS_PORT` | The port a witness listens on. |
| `witness.lease_ms` | restart | `300` | 10 to 60000 ms | `OEME_WITNESS_LEASE_MS` | The lease a witness grants; a primary holds it for three quarters of it. |
| `witness.idle_timeout_ms` | restart | `60000` | 0 to 3600000 ms | `OEME_WITNESS_IDLE_TIMEOUT_MS` | A witness closes a connection that has sent nothing this long; its client connects again for its next question. More than witness.lease_ms, since a primary renews every fifth of it; 0, never. |
| `witness.connections_per_address` | restart | `16` | 1 to 65535 connections | `OEME_WITNESS_CONNECTIONS_PER_ADDRESS` | The most connections a witness holds at once from one address; one more is closed as it is taken. A primary, a standby and an operator's tool need one each. |
| `witness.progress_ms` | restart | `5000` | 0 to 3600000 ms | `OEME_WITNESS_PROGRESS_MS` | A primary that holds work and does not move it this long renews no lease and goes quiet to its standby, which then claims the role; idle, it progresses. More than replication.loss_timeout_ms; 0, liveness alone. |
| `node.tick_ms` | restart | `0` | 0 to 3600000 ms | `OEME_NODE_TICK_MS` | A time tick for every symbol each this many ms, so that orders expire; 0, none. |
| `gateway.address` | restart | `"0.0.0.0"` | a string | `OEME_GATEWAY_ADDRESS` | The IPv4 address order entry listens on. |
| `gateway.port` | restart | `0` | 0 to 65535 | `OEME_GATEWAY_PORT` | The port order entry listens on; 0, none. |
| `gateway.sessions` | restart | `""` | a string | `OEME_GATEWAY_SESSIONS` | The sessions file: each session's account, key, rate, cancel on disconnect and kind; mode 0600. |
| `gateway.resend_messages` | restart | `16384` | 1 to 16777216 messages | `OEME_GATEWAY_RESEND_MESSAGES` | The messages a session keeps for a resend or a login. |
| `gateway.history_messages` | restart | `4096` | 0 to 16777216 messages | `OEME_GATEWAY_HISTORY_MESSAGES` | The core's messages a session's history keeps, alike on a standby, for a history request; 0, none. |
| `gateway.drop_copy_history` | restart | `65536` | 0 to 268435456 messages | `OEME_GATEWAY_DROP_COPY_HISTORY` | The messages a drop-copy session's history keeps; 0, none. |
| `gateway.heartbeat_ms` | live | `1000` | 0 to 600000 ms | `OEME_GATEWAY_HEARTBEAT_MS` | A heartbeat to a session sent nothing for this long; 0, none. |
| `gateway.idle_timeout_ms` | live | `10000` | 0 to 3600000 ms | `OEME_GATEWAY_IDLE_TIMEOUT_MS` | A connection silent this long is closed; 0, never. |
| `gateway.login_timeout_ms` | restart | `5000` | 100 to 600000 ms | `OEME_GATEWAY_LOGIN_TIMEOUT_MS` | A connection not logged in this long after it was made is closed, whatever it sent. |
| `gateway.first_bytes_ms` | restart | `1000` | 0 to 600000 ms | `OEME_GATEWAY_FIRST_BYTES_MS` | A connection that has sent no byte this long after it was made is closed, so that idle connections hold no login slot for long; below gateway.login_timeout_ms. 0, only that timeout. |
| `gateway.reconnect_grace_ms` | restart | `10000` | 0 to 3600000 ms | `OEME_GATEWAY_RECONNECT_GRACE_MS` | After a restart or a failover, a session with cancel_on_disconnect not logged in by then has its account's orders cancelled; 0, never. |
| `gateway.waiting_per_address` | restart | `16` | 1 to 65536 connections | `OEME_GATEWAY_WAITING_PER_ADDRESS` | Connections not yet logged in that one address may hold; more are closed at once. |
| `gateway.send_buffer_kb` | restart | `4096` | 4 to 1048576 KB | `OEME_GATEWAY_SEND_BUFFER_KB` | A connection's unsent bytes; past it, the client is dropped. |
| `gateway.cpu` | restart | `-1` | -1 to 4095 | `OEME_GATEWAY_CPU` | The gateway thread's CPU; -1, any. |
| `gateway.spin` | restart | `false` | true or false | `OEME_GATEWAY_SPIN` | Whether the gateway polls without sleeping: the lowest latency, a CPU's whole time. |
| `gateway.proxy_protocol` | restart | `false` | true or false | `OEME_GATEWAY_PROXY_PROTOCOL` | Whether each connection begins with a PROXY protocol v2 header from a TLS terminator, whose client address the limits count; reachable by the terminator only. |
| `gateway.busy_percent` | live | `0` | 0 to 100 percent | `OEME_GATEWAY_BUSY_PERCENT` | New orders, moves, replaces and increases are refused GATEWAY_OVERLOADED while the core's ring holds this share of its slots unanswered; cancels still go. 0, never. |
| `gateway.answer_spill_limit` | restart | `262144` | 1024 to 67108864 answers | `OEME_GATEWAY_ANSWER_SPILL_LIMIT` | Answers waiting behind the gateway's full answer ring, all sessions together, past which new orders, moves, replaces, increases and requests are refused GATEWAY_OVERLOADED until half are taken; cancels still go, and no answer is dropped. |
| `gateway.account_order_rate` | restart | `0` | 0 to 4294967296 orders/s | `OEME_GATEWAY_ACCOUNT_ORDER_RATE` | Orders and requests a second of every session of an account together, beside each session's own rate; 0, no limit. |
| `gateway.account_order_burst` | restart | `0` | 0 to 4294967296 orders | `OEME_GATEWAY_ACCOUNT_ORDER_BURST` | The orders an account's bucket holds; 0, its rate. |
| `gateway.account_cancel_rate` | restart | `0` | 0 to 4294967296 cancels/s | `OEME_GATEWAY_ACCOUNT_CANCEL_RATE` | Cancels, cancel-alls and reductions a second of every session of an account together, a bucket apart from orders'; 0, no limit. |
| `gateway.account_cancel_burst` | restart | `0` | 0 to 4294967296 cancels | `OEME_GATEWAY_ACCOUNT_CANCEL_BURST` | The cancels an account's bucket holds; 0, its rate. |
| `admin.adjust_limit` | live | `0` | 0 to 4611686018427387904 | `OEME_ADMIN_ADJUST_LIMIT` | The largest absolute amount one adjust-balance may move; above it the request is refused and logged. 0, no limit. |
| `feed.address` | restart | `"0.0.0.0"` | a string | `OEME_FEED_ADDRESS` | The IPv4 address the feed listens on. |
| `feed.port` | restart | `0` | 0 to 65535 | `OEME_FEED_PORT` | The port the feed listens on; 0, no feed. |
| `feed.queue_mb` | restart | `64` | 1 to 65536 MB, a power of two | `OEME_FEED_QUEUE_MB` | The queue from the results stage to the feed, a command 152 bytes and 64 an event; full, the results stage waits. |
| `feed.send_buffer_kb` | restart | `16384` | 64 to 1048576 KB | `OEME_FEED_SEND_BUFFER_KB` | A subscriber's unsent bytes; past it, it is dropped. |
| `feed.max_depth` | restart | `50` | 1 to 1000 levels | `OEME_FEED_MAX_DEPTH` | The deepest book a subscription may ask for, levels a side. |
| `feed.connections_per_address` | restart | `64` | 1 to 65536 connections | `OEME_FEED_CONNECTIONS_PER_ADDRESS` | Connections one address may hold; more are closed at once. |
| `feed.subscribe_timeout_ms` | restart | `5000` | 100 to 600000 ms | `OEME_FEED_SUBSCRIBE_TIMEOUT_MS` | A connection that follows no symbol this long is closed. |
| `feed.cpu` | restart | `-1` | -1 to 4095 | `OEME_FEED_CPU` | The feed thread's CPU; -1, any. |
| `feed.proxy_protocol` | restart | `false` | true or false | `OEME_FEED_PROXY_PROTOCOL` | Whether each connection begins with a PROXY protocol v2 header from a TLS terminator, whose client address the limit counts; reachable by the terminator only. |
| `feed.trade_history` | restart | `10000` | 0 to 10000000 trades | `OEME_FEED_TRADE_HISTORY` | Trades kept a symbol for a subscriber's REPLAY_TRADES, by a standby too, so that it answers for them once promoted; 0, none. |
| `feed.max_subscribers` | restart | `10000` | 0 to 1000000 connections | `OEME_FEED_MAX_SUBSCRIBERS` | Connections the feed holds, all addresses together; more are told FEED_FULL and closed. 0, no limit. |
| `feed.buffer_budget_mb` | restart | `4096` | 0 to 1048576 MB | `OEME_FEED_BUFFER_BUDGET_MB` | The unsent bytes of all subscribers together; at it, new connections and new subscriptions are refused with FEED_BUFFER_BUDGET. 0, no limit. |
| `feed.retransmit_batches` | restart | `0` | 0 to 1000000 batches | `OEME_FEED_RETRANSMIT_BATCHES` | Batches kept a symbol for RETRANSMIT, levels to feed.max_depth; kept, the feed follows every symbol's levels to that depth on each command. 0, none. |
| `feed.stats_ms` | restart | `1000` | 0 to 3600000 ms | `OEME_FEED_STATS_MS` | How often a symbol's changed STATISTICS go to the subscriptions that ask; 0, only after the snapshot. |
| `feed.conflate_kb` | restart | `1024` | 1 to 1048576 KB | `OEME_FEED_CONFLATE_KB` | Above these unsent bytes a conflating subscription's book updates are held and sent summed up once it is below; its trades are held, never dropped. |
| `admin.enabled` | restart | `true` | true or false | `OEME_ADMIN_ENABLED` | Whether a primary takes operator requests on journal.dir/admin.sock. |
| `admin.socket_group` | restart | `""` | a string | `OEME_ADMIN_SOCKET_GROUP` | The admin socket's group, whose members may connect too: mode 0660, given to the group before it listens; the node must be a member. Empty, 0600: the node's own user alone. |
| `admin.operators` | restart | `""` | a string | `OEME_ADMIN_OPERATORS` | The operators file, a line `uid operator_id [name]` each: a connection from a uid not listed is refused, and each command journals the uid's operator. Empty, anyone who reaches the socket, named by its request. |
| `admin.client_timeout_ms` | live | `10000` | 100 to 3600000 ms | `OEME_ADMIN_CLIENT_TIMEOUT_MS` | How long an admin connection may take to send its next whole request, from its connect or its last answer, and an answer may wait for the client to read it; past either, the connection is closed and logged. |
| `futures.mark_ms` | restart | `1000` | 0 to 3600000 ms | `OEME_FUTURES_MARK_MS` | How often the futures desk marks, scans for liquidation and deleveraging, funds and expires; 0, no desk. |
| `futures.mark_source` | restart | `"BOOK"` | one of BOOK, ADMIN | `OEME_FUTURES_MARK_SOURCE` | Where marks come from: the books, or an index feeder through the admin socket. |
| `futures.liquidation_band_bps` | live | `500` | 0 to 10000 bps | `OEME_FUTURES_LIQUIDATION_BAND_BPS` | How far from the mark a liquidation may trade; 0, any price. |
| `futures.funding_interval_s` | restart | `0` | 0 to 2592000 s | `OEME_FUTURES_FUNDING_INTERVAL_S` | Funding at each multiple of this in wall time, from the premium over an index feeder's marks; 0, only the admin action funds. |
| `futures.funding_cap_bps` | live | `75` | 0 to 10000 bps | `OEME_FUTURES_FUNDING_CAP_BPS` | The largest funding rate the desk sends. |
