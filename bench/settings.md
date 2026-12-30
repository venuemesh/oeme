| Setting | Class | Default | Takes | Description |
|---|---|---|---|---|
| `scenario.name` | restart | `""` | a string | What the scenario is called, as its reports name it. |
| `scenario.about` | restart | `""` | a string | What it shows. |
| `scenario.runner` | restart | `"oeme_bench"` | one of oeme_bench, oeme_failover, oeme_load | The program that runs it: this benchmark, the failover bed (oeme_failover gateway and verify --scenario), or oeme-load (prepare, then run --scenario). |
| `run.messages` | restart | `1000000` | 1 to 10000000000 messages | Messages in each measured run. |
| `run.warmup` | restart | `4` | 0 to 1000 cycles | Warm-up cycles before measuring. |
| `run.repeats` | restart | `5` | 1 to 1000 runs | How many times to measure; the median and the range are reported. |
| `run.rate` | restart | `1000000` | 0 to 1000000000 messages a second | The paced runs' rate; 0 skips them and measures throughput alone. |
| `run.duration` | restart | `0` | 0 to 2592000 s | One paced run of this long at the rate, reported a minute at a time; 0, none. |
| `run.burst` | restart | `1` | 1 to 1000000 messages | Paced runs send this many messages at once, every so many intervals (W9). |
| `run.producers` | restart | `1` | 1 to 64 threads | Threads that submit at once, the stream split by user (throughput only). |
| `run.batch` | restart | `1` | 1 to 65536 commands | Commands each producer submits at a time. |
| `run.layer` | restart | `"NONE"` | one of NONE, BOOK, ALL | One layer of the core on one thread instead of the pipeline: the book, or every layer in turn. |
| `run.matching_only` | restart | `false` | true or false | The matching shards alone, each on a thread: no risk and no grouping. |
| `run.ramp` | restart | `false` | true or false | Walk the rate ramp instead of measuring at one rate. |
| `run.scale` | restart | `false` | true or false | Walk the shard shapes. |
| `run.market_data` | restart | `false` | true or false | The market data engine on the results stage. |
| `run.recovery` | restart | `false` | true or false | With a journal folder: a snapshot after the warm-up, timed, and a recovery from it after the measured runs. |
| `run.reference` | restart | `false` | true or false | The book layer on the naive book, the reference implementation. |
| `run.probe_minutes` | restart | `0` | 0 to 1440 min | With a duration and replication, compare the states every so many minutes; 0, at the end. |
| `run.balances_every_s` | restart | `0` | 0 to 86400 s | With a duration, check every currency's total every so many seconds; 0, never. |
| `run.snapshot_every_s` | restart | `0` | 0 to 86400 s | With a duration and journal.dir, a snapshot every so many seconds, and the older ones dropped with their journals; 0, none. |
| `run.snapshot_keep` | restart | `2` | 1 to 1000 snapshots | The newest snapshots kept, with the journal from the oldest of them on. |
| `workload.profile` | restart | `"NONE"` | one of NONE, W1, W2, W3, W4, W5, W6, W7, W8, W9, W10 | A workload profile, the venue with some knobs set; a knob given as well wins. W1 new only, W2 cancel heavy, W3 the venue, W4 matching heavy, W5 sweeps, W6 hot instrument, W7 many instruments, W8 large book, W9 burst, W10 an hour. |
| `workload.venue` | restart | `false` | true or false | A venue's shape: many symbols of falling activity, market makers, orders near the best price. |
| `workload.margin` | restart | `false` | true or false | A futures symbol through the margin risk path. |
| `workload.nop` | restart | `false` | true or false | NOP commands only: what handing a slot through the pipeline costs. |
| `workload.symbols` | restart | `1` | 1 to 1000000 symbols | Symbols; a venue takes 1000 unless given. |
| `workload.users` | restart | `1000` | 1 to 1000000000 accounts | Accounts; a venue takes 100000 unless given. |
| `workload.resting` | restart | `1000` | 1 to 1000000000 orders | Resting orders each book is held at, outside a venue. |
| `workload.balance` | restart | `true` | true or false | A venue's symbols moved between shards to even out their load. |
| `workload.place_share` | restart | `0.38` | 0.0 to 1.0 | Of the messages that do not take: the share that place. |
| `workload.cancel_share` | restart | `0.31` | 0.0 to 1.0 | ... and the share that cancel; the rest move. |
| `workload.aggressive` | restart | `0.04` | 0.0 to 1.0 | The share of the busiest symbol's messages that take. |
| `workload.trade_decay` | restart | `0.3` | 0.0 to 10.0 | How that share falls with a symbol's rank. |
| `workload.skew` | restart | `0.8` | 0.0 to 10.0 | Zipf exponent of messages by symbol rank; 0, uniform. |
| `workload.at_best` | restart | `0.35` | 0.0 to 1.0 | The share of passive orders at the best price. |
| `workload.hot_share` | restart | `0.0` | 0.0 to 1.0 | The share of all messages to the busiest symbol; 0, Zipf's. |
| `workload.depth_scale` | restart | `1.0` | 0.0 to 1000.0 | Every book's depth times this. |
| `workload.own_stp` | restart | `0.0` | 0.0 to 1.0 | The share of placements with a self-trade prevention of their own. |
| `workload.size_max` | restart | `4` | 1 to 1000000000 lots | An order is 1 to this many lots. |
| `workload.sweep` | restart | `0` | 0 to 1000 levels | An order that takes sweeps this many levels. |
| `workload.hold_depth` | restart | `true` | true or false | Books are held at their depth; off, they grow (W1). |
| `workload.funding` | restart | `0` | 0 to 1000000 times | Every account's deposits times this; 0, the profile's (a thousand for W1 and W8, else one). |
| `tape.enabled` | restart | `false` | true or false | The long run's stream from a circular tape generated before it, kept in tape.dir under a name its settings decide; with run.rate 0, unpaced. |
| `tape.dir` | restart | `"bench-tapes"` | a string | Where tapes are kept. |
| `tape.commands` | restart | `0` | 0 to 1000000000000 commands | The lap; 0, five minutes at run.rate. |
| `tape.standing` | restart | `0.5` | 0.0 to 1.0 | The share of each book's depth its standing book holds, one order a level. |
| `tape.seed` | restart | `31390` | 0 to 9223372036854775807 | The tape's seed. |
| `tape.generators` | restart | `0` | 0 to 1024 threads | Threads that generate a tape not yet made; 0, every CPU. |
| `tape.decoders` | restart | `3` | 1 to 64 threads | Threads that decode the tape as it plays. |
| `tape.cpus` | restart | `[]` | a list of CPUs, 0 to 4095 | The decoders' CPUs, in turn; empty, the scheduler's choice. |
| `tape.memory` | restart | `false` | true or false | Read the whole tape into memory rather than map it from its file. |
| `standby.of` | restart | `""` | a string | Be the standby of the primary at this host:port; empty, be the primary. |
| `standby.ack` | restart | `"RECEIVED"` | one of RECEIVED, WRITTEN, DURABLE | When the standby acknowledges a frame: received, written, or synced. |
| `standby.journal` | restart | `""` | a string | The standby's journal to files in this folder; empty, none. |
| `standby.queue_mb` | restart | `-1` | -1 to 1000000 MB | The bound on each of the standby's queues; -1, its default. |
| `standby.snapshot_s` | restart | `-1` | -1 to 86400 s | Seconds between the standby's snapshots; -1, its default; 0, none. |
| `standby.partition_mb` | restart | `0` | 0 to 1000000 MB | The standby's journal rolls to a new file every so many MB; 0, the store's. |
| `link.busy_poll_us` | restart | `0` | 0 to 1000000 us | The replication link's sockets busy-poll this long (SO_BUSY_POLL); 0, the system's. |
| `link.dpdk` | restart | `""` | a string | The replication link over DPDK: the EAL's arguments; empty, TCP. |
| `link.dpdk_port` | restart | `0` | 0 to 65535 | The DPDK port. |
| `link.dpdk_peer` | restart | `""` | a string | The other host's port's MAC. |
| `report.out` | restart | `""` | a string | The result in full to this file: description, every run, every histogram. |
| `report.json` | restart | `""` | a string | The JSON report to this file: the scenario, the build, the host, the configuration, every measure and each criterion's verdict; a long run's minutes beside it, a JSON line each. |
| `report.positions` | restart | `false` | true or false | Sample each stage's position during the throughput runs and report its lag. |
| `report.stages` | restart | `false` | true or false | With a rate: the first run's latency split stage by stage. |
| `report.core_latency` | restart | `false` | true or false | With matching only: each command's time in the core. |

## The timeline: `[[timeline]]`

Steps of a long run (`run.duration`), each at its time from the start of the schedule.

| Key | Takes | Description |
|---|---|---|
| `at_s` | 0.0 to 1e+07 s | When, from the start of the long run's schedule. |
| `action` | one of snapshot, halt, resume, move_symbol, cancel_account, cancel_symbol, set_mark_price, rate, burst, probe, check_balances | What happens then (the actions' table). |
| `symbol` | -1 to 10000000 | The workload's symbol by its place, from 0. |
| `user` | -1 to 1000000000 | The workload's account by its place, from 0. |
| `shard` | -1 to 1023 | move_symbol: the matching shard. |
| `price` | 0 to 9223372036854775807 | set_mark_price: the price. |
| `rate` | 0 to 1000000000 | rate: commands a second from here on. |
| `count` | 0 to 100000000 | burst: how many commands at once. |

| Action | Wants |
|---|---|
| `snapshot` | journal.dir, where it is written; its pause is `snapshot_pause_ms` |
| `halt`, `resume` | `symbol` |
| `move_symbol` | `symbol`, `shard` |
| `cancel_account` | `user` |
| `cancel_symbol` | `symbol` |
| `set_mark_price` | `symbol`, `price`; workload.margin |
| `rate` | `rate` |
| `burst` | `count` |
| `probe` | replication.enabled; the schedule waits for it |
| `check_balances` | nothing; the schedule waits for it |

## The criteria: `[[criteria]]`

| Key | Description |
|---|---|
| `measure` | A measure (the measures' table), or answers.COMMAND.RESULT. |
| `at_least` | The least the measure may be. |
| `at_most` | The most the measure may be. |

## The measures

A criterion names one of these, or `answers.COMMAND.RESULT`: how many commands of a type got a result (`answers.SET_SYMBOL_STATUS.SUCCESS`), from the core's counts.

| Measure | Unit | What |
|---|---|---|
| `throughput_mps` | M/s | Unpaced runs: the median of the measured runs, in millions of commands a second. |
| `throughput_low_mps` | M/s | Unpaced runs: the slowest. |
| `throughput_high_mps` | M/s | Unpaced runs: the fastest. |
| `achieved_per_s` | 1/s | A paced run: the commands sent over the time the sending took, less the timeline's pauses; below the rate when the producer cannot keep it. |
| `latency_p50_us` | us | A paced run: the time from a command's planned send to its answer, the median. Of the first rate, or of a long run's whole. |
| `latency_p99_us` | us | ... the 99th percentile. |
| `latency_p999_us` | us | ... the 99.9th percentile. |
| `latency_p9999_us` | us | ... the 99.99th percentile. |
| `latency_worst_us` | us | ... the longest. |
| `behind_worst_us` | us | A long run: how far the producer fell behind its schedule, at worst. |
| `resident_growth_mib` | MiB | A long run: the resident set at the end less at the end of the first minute. |
| `peak_memory_mib` | MiB | The process's peak resident set. |
| `pauses` |  | The host's pauses, with a jitter thread (metrics.jitter). |
| `longest_gap_us` | us | The longest of them. |
| `snapshot_pause_ms` | ms | The timeline's longest snapshot, from asking to done; or run.recovery's snapshot under load. |
| `recovery_s` | s | run.recovery: the time to recover from the snapshot and the journal after it. |
| `recovered_differs` |  | run.recovery: 1 if the recovered core's state hash is not the primary's. |
| `timeline_failed` |  | Timeline steps that failed: a snapshot refused, a probe that disagreed or got no answer, balances changed. |
| `balances_changed` |  | check_balances steps that found a currency's total changed. |
| `probes_disagreed` |  | Comparisons with the standby that disagreed or got no answer. |
| `commands` |  | A long run: the commands sent on the schedule. |
| `throughput_drift_pct` | % | A run from the tape: how far a minute's throughput strayed from the median of the first hour's minutes (of every minute, in a run of an hour or less), at most. |
| `p999_drift_pct` | % | ... a paced run from the tape: the minute's p99.9, likewise. |
| `resident_growth_pct` | % | A run from the tape: the resident set at the end against the end of the first hour (of the first minute, in a run of an hour or less). |
| `laps` |  | A run from the tape: the laps whose answers were compared. |
| `laps_differed` |  | ... the laps whose answers were not the first lap's. |
| `first_lap_differed` |  | ... the first of them; 0 if none. |
| `laps_funded` |  | A run from the tape: the laps the poorest accounts' funds last, at a lap's drain. |
| `balance_checks` |  | A run from the tape: the checks of every currency's total made. |
| `tape_waits` |  | A run from the tape: the times the core waited for a decoded frame. |
| `tape_broken` |  | 1 if a frame of the tape failed to decode or to check. |
| `snapshots` |  | A run from the tape with run.snapshot_every_s: the snapshots taken. |
| `snapshot_failed` |  | ... the snapshots that failed. |
| `stage_failed` |  | 1 if a stage of the core failed during the run. |
| `invalid` |  | 1 if the core's own check of its state failed after the run. |
| `lost` |  | The failover bed: commands answered that the surviving line's journals do not hold. |
| `ran_twice` |  | The failover bed: commands the journals hold under two sequences. |
| `never_answered` |  | The failover bed: commands journaled that the gateway got no answer for. |
| `unanswered` |  | The failover bed and oeme-load: commands sent with no answer at the run's end. |
| `gateway_refused` |  | oeme-load: commands the gateway refused itself (GATEWAY_*). |
| `disconnects` |  | oeme-load: sessions the gateway closed during the run. |
| `reconnects` |  | oeme-load: sessions taken back by a gateway after a drop. |
| `sent_again` |  | oeme-load: commands sent again after a reconnect. |
| `answered_twice` |  | oeme-load: answers to commands already answered, counted once (sent again). |
| `stray_answers` |  | oeme-load: answers to no command the run sent. |
| `not_serving` |  | oeme-load: answers of a gateway that serves no more; the command went elsewhere. |
| `skipped` |  | oeme-load: commands passed over by a later one's answer, never answered. |
| `sessions_given_up` |  | oeme-load: sessions no gateway took back within --reconnect-s. |
| `outage_ms` | ms | The failover bed: the gateway's longest time without an answer, from its link lost to the first answer after it reconnected: the promotion as a client sees it. |
