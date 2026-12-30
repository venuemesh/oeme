// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/settings.hpp"

#include "oeme/config/profile.hpp"
#include "oeme/config/row_builders.hpp"

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <map>
#include <set>

namespace oeme::config {

namespace {

using core::CoreWaitStrategy;
using core::L2Level;
using core::MatcherEventPool;
using core::PipelinedExchangeCore;
using core::Replicator;
using core::SelfTradePrevention;
using core::SizeIncreasePolicy;

template <auto... Ms>
constexpr Setting boolean(std::string_view path, SettingClass klass, std::string_view description) {
    return rows::boolean<NodeConfig, Ms...>(path, klass, description);
}
template <auto... Ms>
constexpr Setting integer(std::string_view path,
                          SettingClass klass,
                          std::string_view unit,
                          std::int64_t min,
                          std::int64_t max,
                          Constraint constraint,
                          std::string_view description) {
    return rows::integer<NodeConfig, Ms...>(path, klass, unit, min, max, constraint, description);
}
template <typename Unit, auto... Ms>
constexpr Setting duration(std::string_view path,
                           SettingClass klass,
                           std::string_view unit,
                           std::int64_t min,
                           std::int64_t max,
                           std::string_view description) {
    return rows::duration<NodeConfig, Unit, Ms...>(path, klass, unit, min, max, description);
}
template <auto... Ms>
constexpr Setting text(std::string_view path, SettingClass klass, std::string_view description) {
    return rows::text<NodeConfig, Ms...>(path, klass, description);
}
template <auto... Ms>
constexpr Setting cpus(std::string_view path, std::string_view description) {
    return rows::cpus<NodeConfig, Ms...>(path, description);
}
template <auto... Ms>
constexpr Setting cpu(std::string_view path, std::string_view description) {
    return rows::cpu<NodeConfig, Ms...>(path, description);
}
template <typename E, const auto& Names, auto... Ms>
constexpr Setting choice(std::string_view path, SettingClass klass, std::string_view description) {
    return rows::choice<NodeConfig, E, Names, Ms...>(path, klass, description);
}

constexpr std::array<std::string_view, 4> kWaitStrategies{"BUSY_SPIN", "YIELDING", "BLOCKING",
                                                          "SECOND_STEP_NO_WAIT"};
// No VENUE: that is how an order defers to the venue's mode, so the venue cannot take it.
constexpr std::array<std::string_view, 4> kVenueStp{"OFF", "CANCEL_RESTING", "CANCEL_INCOMING",
                                                    "CANCEL_BOTH"};
constexpr std::array<std::string_view, 2> kSizeIncrease{"LOSE_PRIORITY", "REJECT"};
constexpr std::array<std::string_view, 2> kOnLoss{"WAIT", "DEGRADE"};
constexpr std::array<std::string_view, 4> kRoles{"PRIMARY", "STANDBY", "REPLICA", "WITNESS"};
constexpr std::array<std::string_view, 3> kAcks{"RECEIVED", "WRITTEN", "DURABLE"};
constexpr std::array<std::string_view, 2> kMarkSources{"BOOK", "ADMIN"};

template <const auto& Names, auto... Ms>
constexpr Setting word(std::string_view path, SettingClass klass, std::string_view description) {
    return rows::word<NodeConfig, Names, Ms...>(path, klass, description);
}

using P = core::PipelineConfig;
using N = NodeConfig;
using M = core::MatchingEngineConfig;
using X = core::ExchangeCoreConfig;

constexpr std::int64_t kMaxPort = 65'535;
// Every shard has an event pool, and there are fewer than kMaxPools in all.
constexpr std::int64_t kMaxPools = core::MatcherEventPool::kMaxPools;

// clang-format off
const std::array kSettings{
    Setting{RowShape{.path = "core.risk_processing",
                     .klass = SettingClass::STATE,
                     .kind = SettingKind::BOOL,
                     .unit = {},
                     .description = "Whether orders are checked against balances and positions; off accepts "
                                    "everything, for benchmarks and analytics only."},
            [](const NodeConfig& c) -> SettingValue { return c.core.risk.risk_processing_enabled; },
            [](NodeConfig& c, const SettingValue& v) {
                // Both engines hold a copy, and the two must agree.
                c.core.risk.risk_processing_enabled = std::get<bool>(v);
                c.core.matching.risk_processing_enabled = std::get<bool>(v);
            }},
    Setting{RowShape{.path = "core.margin_trading",
                     .klass = SettingClass::STATE,
                     .kind = SettingKind::BOOL,
                     .unit = {},
                     .description = "Whether futures symbols are accepted and traded on margin."},
            [](const NodeConfig& c) -> SettingValue { return c.core.risk.margin_trading_enabled; },
            [](NodeConfig& c, const SettingValue& v) {
                c.core.risk.margin_trading_enabled = std::get<bool>(v);
                c.core.matching.margin_trading_enabled = std::get<bool>(v);
            }},
    choice<SelfTradePrevention, kVenueStp, &N::core, &X::matching, &M::self_trade_prevention>(
        "core.self_trade_prevention", SettingClass::STATE,
        "The venue's self-trade prevention, for an order that asks for none of its own."),
    choice<SizeIncreasePolicy, kSizeIncrease, &N::core, &X::matching, &M::size_increase>(
        "core.size_increase", SettingClass::STATE,
        "What a move that increases an order's size does: loses its time priority, or is refused."),
    boolean<&N::core, &X::matching, &M::send_l2_for_every_command>(
        "core.l2_every_command", SettingClass::STATE,
        "Whether every command publishes its book's L2 snapshot, rather than every l2_refresh_ms."),
    integer<&N::core, &X::matching, &M::l2_refresh_depth>(
        "core.l2_depth", SettingClass::STATE, "levels", 1, 10'000, Constraint::NONE,
        "The levels a side of an L2 snapshot has; every ring slot reserves a snapshot, 1 GiB at most in all."),
    integer<&N::core, &X::event_pool_capacity>(
        "core.event_pool_capacity", SettingClass::RESTART, "events", 1, std::int64_t{1} << 24, Constraint::NONE,
        "Events each shard's pool holds before it grows; with the ring's half beside them, 2^24 at most."),
    Setting{RowShape{.path = "core.order_id_hash_key",
                     .klass = SettingClass::RESTART,
                     .kind = SettingKind::UNSIGNED64,
                     .unit = {},
                     .description = "The key of the books' order-id hashes, as a string; \"0\" has each router "
                                    "draw one.",
                     // Whoever knows it can aim orders at one hash bucket.
                     .secret = true},
            [](const NodeConfig& c) -> SettingValue { return c.core.matching.order_id_hash_key; },
            [](NodeConfig& c, const SettingValue& v) { c.core.matching.order_id_hash_key = std::get<std::uint64_t>(v); }},

    integer<&N::pipeline, &P::ring_buffer_size>(
        "pipeline.ring_size", SettingClass::RESTART, "slots", 0, std::int64_t{1} << 26, Constraint::POWER_OF_TWO_OR_ZERO,
        "Slots in the ring; 0 is the core's choice, 16384, or 65536 with the journal."),
    choice<CoreWaitStrategy, kWaitStrategies, &N::pipeline, &P::wait_strategy>(
        "pipeline.wait_strategy", SettingClass::RESTART, "How a stage waits for work."),
    integer<&N::pipeline, &P::matching_shards>("pipeline.matching_shards", SettingClass::RESTART, "shards", 1,
                                               kMaxPools / 2, Constraint::POWER_OF_TWO,
                                               "Matching shards, a symbol in each one of them."),
    integer<&N::pipeline, &P::risk_shards>("pipeline.risk_shards", SettingClass::RESTART, "shards", 1, 64,
                                           Constraint::POWER_OF_TWO, "Risk shards, a user in each one of them."),
    integer<&N::pipeline, &P::msgs_in_group_limit>(
        "pipeline.group_limit", SettingClass::RESTART, "commands", 0, std::int64_t{1} << 24, Constraint::NONE,
        "Commands in a group at most; 0 is the core's choice, 4096 or a quarter of the ring."),
    duration<std::chrono::nanoseconds, &N::pipeline, &P::max_group_duration>(
        "pipeline.group_idle_ns", SettingClass::RESTART, "ns", 0, 1'000'000'000,
        "A group ends once the grouping stage has been this long without a command."),
    duration<std::chrono::milliseconds, &N::pipeline, &P::l2_refresh_interval>(
        "pipeline.l2_refresh_ms", SettingClass::RESTART, "ms", 0, 60'000,
        "How often the grouping stage asks for the books' L2 snapshots."),
    boolean<&N::pipeline, &P::risk_ahead>("pipeline.risk_ahead", SettingClass::RESTART,
                                          "Whether R1 answers orders ahead of R2's settlement."),

    boolean<&N::pipeline, &P::journaling_enabled>(
        "journal.enabled", SettingClass::RESTART,
        "Whether commands are journaled, and answered only once durable."),
    text<&N::journal_dir>("journal.dir", SettingClass::RESTART,
                          "Where the journal and the snapshots go; empty, nowhere."),
    boolean<&N::pipeline, &P::group_commit>("journal.group_commit", SettingClass::RESTART,
                                            "Whether a thread of its own writes and syncs a group of blocks at a "
                                            "time."),
    integer<&N::pipeline, &P::journal_compressors>("journal.compressors", SettingClass::RESTART, "threads", 0, 64,
                                                   Constraint::NONE,
                                                   "Threads that compress the journal's blocks, with group commit."),
    duration<std::chrono::microseconds, &N::pipeline, &P::journal_linger>(
        "journal.linger_us", SettingClass::RESTART, "us", 0, 1'000'000,
        "How long a block may wait for others to share its frame."),

    boolean<&N::pipeline, &P::replication>("replication.enabled", SettingClass::RESTART,
                                           "Whether the journal's frames go to a standby, and answers wait for "
                                           "it."),
    text<&N::replication_address>("replication.address", SettingClass::RESTART,
                                  "The IPv4 address the standby connects to; without replication.key_file it trusts "
                                  "whoever reaches it."),
    integer<&N::replication_port>("replication.port", SettingClass::RESTART, {}, 0, kMaxPort, Constraint::NONE,
                                  "The port the standby connects to."),
    Setting{RowShape{.path = "replication.on_loss",
                     .klass = SettingClass::RESTART,
                     .kind = SettingKind::CHOICE,
                     .unit = {},
                     .choices = kOnLoss,
                     .description = "With the standby away: wait for it, or go on with the local disk."},
            [](const NodeConfig& c) -> SettingValue {
                return std::string{c.pipeline.replica_on_loss == Replicator::Config::OnLoss::WAIT ? "WAIT" : "DEGRADE"};
            },
            [](NodeConfig& c, const SettingValue& v) {
                c.pipeline.replica_on_loss = std::get<std::string>(v) == "WAIT" ? Replicator::Config::OnLoss::WAIT
                                                                                : Replicator::Config::OnLoss::DEGRADE;
            }},
    duration<std::chrono::milliseconds, &N::pipeline, &P::replica_loss_timeout>(
        "replication.loss_timeout_ms", SettingClass::RESTART, "ms", 1, 3'600'000,
        "How long the standby may be away before on_loss applies; under WAIT, also how long a "
        "stopping primary waits for its next acknowledgement."),
    integer<&N::pipeline, &P::replica_retained_bytes>("replication.retained_bytes", SettingClass::RESTART, "bytes",
                                                      std::int64_t{1} << 20, std::int64_t{1} << 40, Constraint::NONE,
                                                      "What is kept of what the standby has not acknowledged; full, "
                                                      "the pipeline waits."),

    text<&N::metrics_address>("metrics.address", SettingClass::RESTART,
                              "The IPv4 address the metrics are served on; open to whoever reaches it."),
    integer<&N::metrics_port>("metrics.port", SettingClass::RESTART, {}, 0, kMaxPort, Constraint::NONE,
                              "The port the metrics are served on; 0, none."),
    boolean<&N::pipeline, &P::measure_stage_busy>("metrics.stage_busy", SettingClass::RESTART,
                                                  "Whether every stage times its work."),
    integer<&N::pipeline, &P::latency_sample_shift>("metrics.latency_sample_shift", SettingClass::RESTART, {}, -1, 62,
                                                    Constraint::NONE,
                                                    "One command in 2^S has its time in the core recorded; -1, none."),
    boolean<&N::jitter>("metrics.jitter", SettingClass::RESTART,
                        "A jitter thread that measures the host's pauses; it spins on its CPU, "
                        "cpu.jitter, which should be a housekeeping one whose sibling runs no stage."),
    integer<&N::jitter_threshold_ns>("metrics.jitter_threshold_ns", SettingClass::RESTART, "ns", 100, 1'000'000'000,
                                     Constraint::NONE, "The shortest gap the jitter thread counts as a pause."),
    integer<&N::jitter_interval_ms>("metrics.jitter_interval_ms", SettingClass::RESTART, "ms", 100, 3'600'000,
                                    Constraint::NONE, "The interval whose longest gap the jitter thread reports."),

    cpus<&N::pipeline, &P::pinned_cpus>("cpu.stages",
                                        "A CPU for each stage thread, in the order the core makes them: grouping, "
                                        "journal, the risk shards, the matching shards, results; empty, none."),
    cpu<&N::pipeline, &P::flush_cpu>("cpu.flush", "The journal flusher's CPU; -1, the scheduler's choice."),
    cpu<&N::pipeline, &P::sync_cpu>("cpu.sync", "The journal sync thread's CPU; -1, the scheduler's choice."),
    cpus<&N::pipeline, &P::compress_cpus>("cpu.compress", "The compressors' CPUs, one each; empty, none."),
    cpu<&N::pipeline, &P::replica_cpu>("cpu.replica", "The replicator's CPU; -1, the scheduler's choice."),
    cpu<&N::jitter_cpu>("cpu.jitter", "The jitter thread's CPU; -1, the scheduler's choice."),

    integer<&N::journal_partition_mb>("journal.partition_mb", SettingClass::RESTART, "MB", 0, 1'000'000,
                                      Constraint::NONE,
                                      "The size a journal partition grows to before the next; 0, the store's own "
                                      "(4,000 MB). A recovery holds about 1.5 times it."),
    text<&N::journal_archive_command>("journal.archive_command", SettingClass::RESTART,
                                      "Copies a closed journal partition or snapshot part out: %p its path, %f "
                                      "its path under journal.dir; a file is deleted only after it exits 0. "
                                      "Empty, nothing is archived."),
    integer<&N::journal_archive_poll_ms>("journal.archive_poll_ms", SettingClass::LIVE, "ms", 10, 3'600'000,
                                         Constraint::NONE, "How often closed files are looked for to archive."),
    text<&N::replication_key_file>("replication.key_file", SettingClass::RESTART,
                                   "The cluster's key, the same file on both nodes and the witness: 32 bytes or more as hex, "
                                   "mode 0600. Empty, peers prove nothing and anyone who reaches a port is believed."),
    text<&N::replication_cluster>("replication.cluster", SettingClass::RESTART,
                                  "The cluster's name, proved with the key, so that one key does not join two clusters."),
    boolean<&N::replication_frame_mac>("replication.frame_mac", SettingClass::RESTART,
                                       "With a key, whether every replication message carries a MAC; off, only the greeting "
                                       "is proved, for a cross-connect nobody else can reach. Both nodes alike."),
    word<kRoles, &N::role>("node.role", SettingClass::RESTART,
                           "What the node is: a primary, a standby of one, an asynchronous replica of one on "
                           "another site, or a witness."),
    text<&N::profile>("node.profile", SettingClass::RESTART,
                      "\"production\" refuses to start on what is unsafe with real money: the journal "
                      "unarchived, a non-loopback replication or witness address without a key, no "
                      "adjust limit or operators with admin on, a trading symbol without band_bps, "
                      "halt_bps without node.tick_ms, futures settings that do nothing. Empty, those "
                      "are warned of (--check)."),
    text<&N::name>("node.name", SettingClass::RESTART,
                   "The prefix of the node's files, and its name in the lifecycle log."),
    integer<&N::node_id>("node.id", SettingClass::RESTART, {}, 1, 1'000'000, Constraint::NONE,
                         "The node's number at the witness; a primary and its standby differ."),
    integer<&N::epoch>("node.epoch", SettingClass::RESTART, {}, 1, std::int64_t{1} << 40, Constraint::NONE,
                       "The epoch the node starts in; a promotion since, written in journal.dir, wins."),
    integer<&N::balance_report_s>("node.balance_report_s", SettingClass::LIVE, "s", 0, 86'400, Constraint::NONE,
                                  "How often a primary sums every currency into the metrics, whose sum is 0; 0, never."),
    integer<&N::stall_s>("node.stall_s", SettingClass::LIVE, "s", 1, 3'600, Constraint::NONE,
                         "A stage holding work unmoved, or a role's loop not run, this long fails /livez and "
                         "the systemd watchdog."),
    integer<&N::stop_drain_s>("node.stop_drain_s", SettingClass::RESTART, "s", 1, 3'600, Constraint::NONE,
                              "The longest a stop waits for what was taken to be answered; past it, no stop "
                              "snapshot, and the stage that held it is logged. Also the longest a report "
                              "(the balance report, admin balance, the futures desk's scan) waits."),
    text<&N::accept_rules>("node.accept_rules", SettingClass::RESTART,
                           "The fingerprint a stop snapshot's rules had, as cannot_start logs it, for a primary to "
                           "start from it under this file's; only with no journal after it. Empty, none."),
    text<&N::reference>("node.reference", SettingClass::RESTART,
                        "The reference data file, applied when a primary begins with nothing; empty, none."),
    integer<&N::snapshot_interval_s>("snapshot.interval_s", SettingClass::LIVE, "s", 0, 7 * 86'400,
                                     Constraint::NONE,
                                     "A snapshot every this many seconds, a primary's and a standby's, with the journal; 0, none."),
    integer<&N::snapshot_keep>("snapshot.keep", SettingClass::LIVE, "snapshots", 0, 1'000, Constraint::NONE,
                               "The newest snapshots kept, with the journal after the oldest of them; 0, all."),
    integer<&N::replication_probe_s>("replication.probe_s", SettingClass::RESTART, "s", 0, 86'400,
                                     Constraint::NONE,
                                     "A primary compares its state hash with its standby's every this many "
                                     "seconds, while orders flow; 0, never."),
    integer<&N::replication_restart_wait_s>("replication.restart_wait_s", SettingClass::RESTART, "s", 0, 86'400,
                                            Constraint::NONE,
                                            "A replicated primary that starts again waits this long for its standby, "
                                            "to catch up from it."),
    boolean<&N::replication_restart_alone>("replication.restart_alone", SettingClass::RESTART,
                                           "Whether a primary that starts again serves without its standby once the "
                                           "wait is over, though nothing says its disk holds everything answered."),
    integer<&N::replication_async_port>("replication.async_port", SettingClass::RESTART, {}, 0, kMaxPort,
                                        Constraint::NONE,
                                        "The port a primary's asynchronous replicas follow its journal on, sent "
                                        "only what is answered; 0, none."),
    text<&N::standby_of>("standby.of", SettingClass::RESTART,
                         "The other node: a standby's primary, and whom a primary follows after a switchover or a "
                         "rejoin; every address of its replication port, host:port, comma-separated. A replica's: "
                         "every primary's replication.async_port."),
    word<kAcks, &N::standby_ack>("standby.ack", SettingClass::RESTART,
                                 "When a standby acknowledges a frame: received, written, or synced too."),
    integer<&N::standby_queue_mb>("standby.queue_mb", SettingClass::RESTART, "MB", 1, 1'000'000, Constraint::NONE,
                                  "The most a standby's queues hold; full, it stops reading the link."),
    integer<&N::standby_silence_ms>("standby.silence_ms", SettingClass::RESTART, "ms", 0, 3'600'000,
                                    Constraint::NONE,
                                    "A primary silent this long is taken for gone; 0, never. Needed with a witness."),
    text<&N::witness_address>("witness.address", SettingClass::RESTART,
                              "The witnesses a primary and a standby ask, host:port each, comma-separated: one, "
                              "or an odd number of which a majority decides; empty, none."),
    text<&N::witness_listen_address>("witness.listen_address", SettingClass::RESTART,
                                     "The IPv4 address a witness listens on; without replication.key_file it trusts "
                                     "whoever reaches it."),
    integer<&N::witness_port>("witness.port", SettingClass::RESTART, {}, 0, kMaxPort, Constraint::NONE,
                              "The port a witness listens on."),
    integer<&N::witness_lease_ms>("witness.lease_ms", SettingClass::RESTART, "ms", 10, 60'000, Constraint::NONE,
                                  "The lease a witness grants; a primary holds it for three quarters of it."),
    integer<&N::witness_idle_timeout_ms>("witness.idle_timeout_ms", SettingClass::RESTART, "ms", 0, 3'600'000,
                                         Constraint::NONE,
                                         "A witness closes a connection that has sent nothing this long; its client "
                                         "connects again for its next question. More than witness.lease_ms, since a "
                                         "primary renews every fifth of it; 0, never."),
    integer<&N::witness_connections_per_address>("witness.connections_per_address", SettingClass::RESTART,
                                                 "connections", 1, 65'535, Constraint::NONE,
                                                 "The most connections a witness holds at once from one address; one "
                                                 "more is closed as it is taken. A primary, a standby and an "
                                                 "operator's tool need one each."),
    integer<&N::witness_progress_ms>("witness.progress_ms", SettingClass::RESTART, "ms", 0, 3'600'000,
                                     Constraint::NONE,
                                     "A primary that holds work and does not move it this long renews no lease and "
                                     "goes quiet to its standby, which then claims the role; idle, it progresses. "
                                     "More than replication.loss_timeout_ms; 0, liveness alone."),
    integer<&N::tick_ms>("node.tick_ms", SettingClass::RESTART, "ms", 0, 3'600'000, Constraint::NONE,
                         "A time tick for every symbol each this many ms, so that orders expire; 0, none."),
    text<&N::gateway_address>("gateway.address", SettingClass::RESTART,
                              "The IPv4 address order entry listens on."),
    integer<&N::gateway_port>("gateway.port", SettingClass::RESTART, {}, 0, kMaxPort, Constraint::NONE,
                              "The port order entry listens on; 0, none."),
    text<&N::gateway_sessions>("gateway.sessions", SettingClass::RESTART,
                               "The sessions file: each session's account, key, rate, cancel on disconnect and kind; mode 0600."),
    integer<&N::gateway_resend_messages>("gateway.resend_messages", SettingClass::RESTART, "messages", 1, 16'777'216,
                                         Constraint::NONE, "The messages a session keeps for a resend or a login."),
    integer<&N::gateway_history_messages>("gateway.history_messages", SettingClass::RESTART, "messages", 0, 16'777'216,
                                          Constraint::NONE, "The core's messages a session's history keeps, alike on a standby, for a history request; 0, none."),
    integer<&N::gateway_drop_copy_history>("gateway.drop_copy_history", SettingClass::RESTART, "messages", 0, 268'435'456,
                                           Constraint::NONE, "The messages a drop-copy session's history keeps; 0, none."),
    integer<&N::gateway_heartbeat_ms>("gateway.heartbeat_ms", SettingClass::LIVE, "ms", 0, 600'000,
                                      Constraint::NONE, "A heartbeat to a session sent nothing for this long; 0, none."),
    integer<&N::gateway_idle_timeout_ms>("gateway.idle_timeout_ms", SettingClass::LIVE, "ms", 0, 3'600'000,
                                         Constraint::NONE, "A connection silent this long is closed; 0, never."),
    integer<&N::gateway_login_timeout_ms>("gateway.login_timeout_ms", SettingClass::RESTART, "ms", 100, 600'000,
                                          Constraint::NONE, "A connection not logged in this long after it was made is closed, whatever it sent."),
    integer<&N::gateway_first_bytes_ms>("gateway.first_bytes_ms", SettingClass::RESTART, "ms", 0, 600'000,
                                        Constraint::NONE,
                                        "A connection that has sent no byte this long after it was made is closed, so "
                                        "that idle connections hold no login slot for long; below "
                                        "gateway.login_timeout_ms. 0, only that timeout."),
    integer<&N::gateway_reconnect_grace_ms>("gateway.reconnect_grace_ms", SettingClass::RESTART, "ms", 0,
                                            3'600'000, Constraint::NONE,
                                            "After a restart or a failover, a session with cancel_on_disconnect "
                                            "not logged in by then has its account's orders cancelled; 0, never."),
    integer<&N::gateway_waiting_per_address>("gateway.waiting_per_address", SettingClass::RESTART, "connections", 1, 65'536,
                                             Constraint::NONE, "Connections not yet logged in that one address may hold; more are closed at once."),
    integer<&N::gateway_send_buffer_kb>("gateway.send_buffer_kb", SettingClass::RESTART, "KB", 4, 1'048'576,
                                        Constraint::NONE, "A connection's unsent bytes; past it, the client is dropped."),
    integer<&N::gateway_cpu>("gateway.cpu", SettingClass::RESTART, {}, -1, 4'095, Constraint::NONE,
                             "The gateway thread's CPU; -1, any."),
    boolean<&N::gateway_spin>("gateway.spin", SettingClass::RESTART,
                              "Whether the gateway polls without sleeping: the lowest latency, a CPU's whole time."),
    boolean<&N::gateway_proxy_protocol>("gateway.proxy_protocol", SettingClass::RESTART,
                                        "Whether each connection begins with a PROXY protocol v2 header from a TLS "
                                        "terminator, whose client address the limits count; reachable by the "
                                        "terminator only."),
    integer<&N::gateway_busy_percent>("gateway.busy_percent", SettingClass::LIVE, "percent", 0, 100, Constraint::NONE,
                                      "New orders, moves, replaces and increases are refused GATEWAY_OVERLOADED while "
                                      "the core's ring holds this share of its slots unanswered; cancels still go. 0, never."),
    integer<&N::gateway_answer_spill_limit>("gateway.answer_spill_limit", SettingClass::RESTART, "answers", 1'024,
                                            67'108'864, Constraint::NONE,
                                            "Answers waiting behind the gateway's full answer ring, all sessions together, "
                                            "past which new orders, moves, replaces, increases and requests are refused "
                                            "GATEWAY_OVERLOADED until half are taken; cancels still go, and no answer is dropped."),
    integer<&N::gateway_account_order_rate>("gateway.account_order_rate", SettingClass::RESTART, "orders/s", 0,
                                            std::int64_t{1} << 32, Constraint::NONE,
                                            "Orders and requests a second of every session of an account together, "
                                            "beside each session's own rate; 0, no limit."),
    integer<&N::gateway_account_order_burst>("gateway.account_order_burst", SettingClass::RESTART, "orders", 0,
                                             std::int64_t{1} << 32, Constraint::NONE,
                                             "The orders an account's bucket holds; 0, its rate."),
    integer<&N::gateway_account_cancel_rate>("gateway.account_cancel_rate", SettingClass::RESTART, "cancels/s", 0,
                                             std::int64_t{1} << 32, Constraint::NONE,
                                             "Cancels, cancel-alls and reductions a second of every session of an "
                                             "account together, a bucket apart from orders'; 0, no limit."),
    integer<&N::gateway_account_cancel_burst>("gateway.account_cancel_burst", SettingClass::RESTART, "cancels", 0,
                                              std::int64_t{1} << 32, Constraint::NONE,
                                              "The cancels an account's bucket holds; 0, its rate."),
    integer<&N::admin_adjust_limit>("admin.adjust_limit", SettingClass::LIVE, {}, 0, std::int64_t{1} << 62,
                                    Constraint::NONE,
                                    "The largest absolute amount one adjust-balance may move; above it the "
                                    "request is refused and logged. 0, no limit."),
    text<&N::feed_address>("feed.address", SettingClass::RESTART, "The IPv4 address the feed listens on."),
    integer<&N::feed_port>("feed.port", SettingClass::RESTART, {}, 0, kMaxPort, Constraint::NONE,
                           "The port the feed listens on; 0, no feed."),
    integer<&N::feed_queue_mb>("feed.queue_mb", SettingClass::RESTART, "MB", 1, 65'536, Constraint::POWER_OF_TWO,
                               "The queue from the results stage to the feed, a command 152 bytes and 64 an event; full, the results stage waits."),
    integer<&N::feed_send_buffer_kb>("feed.send_buffer_kb", SettingClass::RESTART, "KB", 64, 1'048'576,
                                     Constraint::NONE, "A subscriber's unsent bytes; past it, it is dropped."),
    integer<&N::feed_max_depth>("feed.max_depth", SettingClass::RESTART, "levels", 1, 1'000, Constraint::NONE,
                                "The deepest book a subscription may ask for, levels a side."),
    integer<&N::feed_connections_per_address>("feed.connections_per_address", SettingClass::RESTART, "connections", 1, 65'536,
                                              Constraint::NONE, "Connections one address may hold; more are closed at once."),
    integer<&N::feed_subscribe_timeout_ms>("feed.subscribe_timeout_ms", SettingClass::RESTART, "ms", 100, 600'000,
                                           Constraint::NONE, "A connection that follows no symbol this long is closed."),
    integer<&N::feed_cpu>("feed.cpu", SettingClass::RESTART, {}, -1, 4'095, Constraint::NONE,
                          "The feed thread's CPU; -1, any."),
    boolean<&N::feed_proxy_protocol>("feed.proxy_protocol", SettingClass::RESTART,
                                     "Whether each connection begins with a PROXY protocol v2 header from a TLS "
                                     "terminator, whose client address the limit counts; reachable by the "
                                     "terminator only."),
    integer<&N::feed_trade_history>("feed.trade_history", SettingClass::RESTART, "trades", 0, 10'000'000,
                                    Constraint::NONE,
                                    "Trades kept a symbol for a subscriber's REPLAY_TRADES, by a standby too, so "
                                    "that it answers for them once promoted; 0, none."),
    integer<&N::feed_max_subscribers>("feed.max_subscribers", SettingClass::RESTART, "connections", 0, 1'000'000,
                                      Constraint::NONE,
                                      "Connections the feed holds, all addresses together; more are told FEED_FULL and "
                                      "closed. 0, no limit."),
    integer<&N::feed_buffer_budget_mb>("feed.buffer_budget_mb", SettingClass::RESTART, "MB", 0, 1'048'576,
                                       Constraint::NONE,
                                       "The unsent bytes of all subscribers together; at it, new connections and new "
                                       "subscriptions are refused with FEED_BUFFER_BUDGET. 0, no limit."),
    integer<&N::feed_retransmit_batches>("feed.retransmit_batches", SettingClass::RESTART, "batches", 0, 1'000'000,
                                         Constraint::NONE,
                                         "Batches kept a symbol for RETRANSMIT, levels to feed.max_depth; kept, the "
                                         "feed follows every symbol's levels to that depth on each command. 0, none."),
    integer<&N::feed_stats_ms>("feed.stats_ms", SettingClass::RESTART, "ms", 0, 3'600'000, Constraint::NONE,
                               "How often a symbol's changed STATISTICS go to the subscriptions that ask; 0, only "
                               "after the snapshot."),
    integer<&N::feed_conflate_kb>("feed.conflate_kb", SettingClass::RESTART, "KB", 1, 1'048'576, Constraint::NONE,
                                  "Above these unsent bytes a conflating subscription's book updates are held and "
                                  "sent summed up once it is below; its trades are held, never dropped."),
    boolean<&N::admin>("admin.enabled", SettingClass::RESTART,
                       "Whether a primary takes operator requests on journal.dir/admin.sock."),
    text<&N::admin_socket_group>("admin.socket_group", SettingClass::RESTART,
                                 "The admin socket's group, whose members may connect too: mode 0660, given to "
                                 "the group before it listens; the node must be a member. Empty, 0600: the "
                                 "node's own user alone."),
    text<&N::admin_operators>("admin.operators", SettingClass::RESTART,
                              "The operators file, a line `uid operator_id [name]` each: a connection from a "
                              "uid not listed is refused, and each command journals the uid's operator. "
                              "Empty, anyone who reaches the socket, named by its request."),
    integer<&N::admin_client_timeout_ms>("admin.client_timeout_ms", SettingClass::LIVE, "ms", 100, 3'600'000,
                                         Constraint::NONE,
                                         "How long an admin connection may take to send its next whole request, from "
                                         "its connect or its last answer, and an answer may wait for the client to "
                                         "read it; past either, the connection is closed and logged."),
    integer<&N::futures_mark_ms>("futures.mark_ms", SettingClass::RESTART, "ms", 0, 3'600'000, Constraint::NONE,
                                 "How often the futures desk marks, scans for liquidation and deleveraging, funds "
                                 "and expires; 0, no desk."),
    word<kMarkSources, &N::futures_mark_source>("futures.mark_source", SettingClass::RESTART,
                                                "Where marks come from: the books, or an index feeder through "
                                                "the admin socket."),
    integer<&N::futures_liquidation_band_bps>("futures.liquidation_band_bps", SettingClass::LIVE, "bps", 0,
                                              10'000, Constraint::NONE,
                                              "How far from the mark a liquidation may trade; 0, any price."),
    integer<&N::futures_funding_interval_s>("futures.funding_interval_s", SettingClass::RESTART, "s", 0, 2'592'000,
                                            Constraint::NONE,
                                            "Funding at each multiple of this in wall time, from the premium over an "
                                            "index feeder's marks; 0, only the admin action funds."),
    integer<&N::futures_funding_cap_bps>("futures.funding_cap_bps", SettingClass::LIVE, "bps", 0, 10'000,
                                         Constraint::NONE, "The largest funding rate the desk sends."),
};
// clang-format on

// The rows of a core and what runs around it come first; oeme-node's after.
constexpr std::size_t kCoreRows = 40;

constexpr std::array<std::string_view, 14> kSections{
    "core",     "pipeline", "journal", "replication", "metrics", "cpu",   "node",
    "snapshot", "standby",  "witness", "gateway",     "feed",    "admin", "futures"};
constexpr std::size_t kCoreSections = 6;

} // namespace

std::vector<std::pair<std::int64_t, std::string_view>> pinned_cpus(const NodeConfig& config) {
    std::vector<std::pair<std::int64_t, std::string_view>> all;
    const std::size_t stages = std::min(config.pipeline.pinned_cpus.size(),
                                        PipelinedExchangeCore::stage_thread_count(config.pipeline));
    for (std::size_t i = 0; i < stages; ++i) {
        all.emplace_back(config.pipeline.pinned_cpus[i], "cpu.stages");
    }
    for (const int c : config.pipeline.compress_cpus) {
        all.emplace_back(c, "cpu.compress");
    }
    for (const auto& [c, name] :
         {std::pair{config.pipeline.flush_cpu, "cpu.flush"},
          std::pair{config.pipeline.sync_cpu, "cpu.sync"},
          std::pair{config.pipeline.replica_cpu, "cpu.replica"},
          std::pair{config.jitter ? config.jitter_cpu : -1, "cpu.jitter"},
          std::pair{config.gateway_port != 0 ? static_cast<int>(config.gateway_cpu) : -1,
                    "gateway.cpu"},
          std::pair{config.feed_port != 0 ? static_cast<int>(config.feed_cpu) : -1, "feed.cpu"}}) {
        if (c >= 0) {
            all.emplace_back(c, name);
        }
    }
    return all;
}

std::span<const Setting> settings() noexcept {
    return kSettings;
}

std::span<const std::string_view> sections() noexcept {
    return kSections;
}

std::span<const Setting> core_settings() noexcept {
    return std::span<const Setting>{kSettings}.first(kCoreRows);
}

std::span<const std::string_view> core_sections() noexcept {
    return std::span<const std::string_view>{kSections}.first(kCoreSections);
}

const Setting* find_setting(std::string_view path) noexcept {
    for (const Setting& setting : kSettings) {
        if (setting.path == path) {
            return &setting;
        }
    }
    return nullptr;
}

constexpr std::uint64_t kMostL2Bytes = std::uint64_t{1} << 30;

std::vector<std::string> validate(const NodeConfig& config) {
    std::vector<std::string> errors;
    for (const Setting& setting : kSettings) {
        if (std::string why = check_value(setting, setting.get(config)); !why.empty()) {
            errors.push_back(std::string{setting.path} + ": " + why);
        }
    }

    const P& p = config.pipeline;
    if (p.replication && !p.journaling_enabled) {
        errors.emplace_back("replication.enabled: needs journal.enabled");
    }
    if (p.replication && !p.group_commit) {
        errors.emplace_back("replication.enabled: needs journal.group_commit");
    }
    if (p.replication && config.replication_port == 0) {
        errors.emplace_back("replication.enabled: needs replication.port");
    }
    // The rows' own bounds keep all shards together under kMaxPools.
    static_assert(kMaxPools / 2 + 64 < kMaxPools);
    const std::size_t ring =
        p.ring_buffer_size != 0 ? p.ring_buffer_size : P::default_ring_size(p.journaling_enabled);
    if (p.msgs_in_group_limit > static_cast<std::int64_t>(ring / 4)) {
        errors.push_back("pipeline.group_limit: " + std::to_string(p.msgs_in_group_limit)
                         + " is more than a quarter of the ring, " + std::to_string(ring / 4));
    }
    // A shard's pool holds its first events plus half a ring's worth, under one index.
    if (const std::size_t events =
            MatcherEventPool::events_with_region(config.core.event_pool_capacity, ring / 2);
        events > MatcherEventPool::kMostEvents) {
        errors.push_back("core.event_pool_capacity: "
                         + std::to_string(config.core.event_pool_capacity)
                         + " events and half the ring's " + std::to_string(ring) + " slots make "
                         + std::to_string(events) + ", more than a pool's "
                         + std::to_string(MatcherEventPool::kMostEvents));
    }
    // Every ring slot holds an L2 snapshot of the depth, both sides, reserved at the start.
    const auto depth = static_cast<std::uint64_t>(
        std::max<std::int32_t>(config.core.matching.l2_refresh_depth, 0));
    if (const std::uint64_t bytes = std::uint64_t{ring} * depth * 2 * sizeof(L2Level);
        bytes > kMostL2Bytes) {
        errors.push_back("core.l2_depth: " + std::to_string(depth)
                         + " levels in each of the ring's " + std::to_string(ring) + " slots make "
                         + std::to_string(bytes) + " bytes, more than "
                         + std::to_string(kMostL2Bytes));
    }
    const std::size_t threads = PipelinedExchangeCore::stage_thread_count(p);
    if (!p.pinned_cpus.empty() && p.pinned_cpus.size() < threads) {
        errors.push_back("cpu.stages: " + std::to_string(p.pinned_cpus.size()) + " CPUs for "
                         + std::to_string(threads) + " stage threads");
    }
    if (p.compress_cpus.size() > p.journal_compressors) {
        errors.push_back("cpu.compress: " + std::to_string(p.compress_cpus.size()) + " CPUs for "
                         + std::to_string(p.journal_compressors) + " compressors");
    }
    std::set<std::int64_t> taken;
    for (const auto& [c, name] : pinned_cpus(config)) {
        if (!taken.insert(c).second) {
            errors.push_back(std::string{name} + ": CPU " + std::to_string(c) + " is pinned twice");
        }
    }
    return errors;
}

std::vector<std::string> validate_node(const NodeConfig& config) {
    std::vector<std::string> errors = validate(config);
    const P& p = config.pipeline;
    const bool witness = config.role == "WITNESS";
    const bool standby = config.role == "STANDBY";
    const bool replica = config.role == "REPLICA";
    if (!config.replication_key_file.empty() && config.replication_cluster.empty()) {
        errors.emplace_back("replication.cluster: needs a name, with replication.key_file");
    }
    if (!config.profile.empty() && !profile::production(config)) {
        errors.push_back("node.profile: \"" + config.profile + "\" is not \"\" or \""
                         + std::string{profile::kProduction} + "\"");
    }
    if (profile::production(config)) {
        for (std::string& found : profile::findings(config)) {
            errors.push_back(std::move(found));
        }
    }
    if (witness) {
        // A witness runs no core: its state is one file in journal.dir.
        if (config.witness_port == 0) {
            errors.emplace_back("node.role: WITNESS needs witness.port");
        }
        if (config.journal_dir.empty()) {
            errors.emplace_back("node.role: WITNESS needs journal.dir, where its state is kept");
        }
        // A bound under the lease would close the holder's link between its renewals.
        if (config.witness_idle_timeout_ms != 0
            && config.witness_idle_timeout_ms <= config.witness_lease_ms) {
            errors.emplace_back("witness.idle_timeout_ms: more than witness.lease_ms, or 0");
        }
        return errors;
    }
    if (p.journaling_enabled && config.journal_dir.empty()) {
        errors.emplace_back("journal.enabled: needs journal.dir");
    }
    if (standby) {
        // Once promoted it is a primary of the same configuration, so it must replicate.
        if (config.standby_of.empty()) {
            errors.emplace_back("node.role: STANDBY needs standby.of");
        }
        if (!p.replication) {
            errors.emplace_back(
                "node.role: STANDBY needs replication.enabled, for when it is promoted");
        }
    }
    if (replica) {
        // It follows whichever primary serves, and is promoted only by its operator.
        if (config.standby_of.empty()) {
            errors.emplace_back("node.role: REPLICA needs standby.of, the primaries' async ports");
        }
        if (!config.witness_address.empty()) {
            errors.emplace_back("witness.address: a REPLICA claims nothing from a witness");
        }
    }
    if (config.gateway_port != 0 && config.gateway_sessions.empty()) {
        errors.emplace_back("gateway.port: needs gateway.sessions, the sessions it serves");
    }
    {
        std::map<std::int64_t, std::string_view> ports;
        for (const auto& [port, name] :
             {std::pair{std::int64_t{config.replication_port}, "replication.port"},
              std::pair{std::int64_t{config.replication_async_port}, "replication.async_port"},
              std::pair{std::int64_t{config.metrics_port}, "metrics.port"},
              std::pair{config.gateway_port, "gateway.port"},
              std::pair{config.feed_port, "feed.port"}}) {
            if (port == 0) {
                continue;
            }
            if (const auto [at, fresh] = ports.emplace(port, name); !fresh) {
                errors.push_back(std::string{name} + ": port " + std::to_string(port) + " is "
                                 + std::string{at->second} + "'s too");
            }
        }
    }
    if (!config.witness_address.empty()) {
        if (standby && config.standby_silence_ms == 0) {
            errors.emplace_back(
                "witness.address: a standby needs standby.silence_ms to know its primary gone");
        }
        if (!standby && !p.replication) {
            errors.emplace_back("witness.address: a primary needs replication.enabled");
        }
        // A slow standby holds the replicator's loop up to the loss timeout: no shorter bound.
        if (config.witness_progress_ms != 0
            && config.witness_progress_ms <= p.replica_loss_timeout.count()) {
            errors.emplace_back("witness.progress_ms: more than replication.loss_timeout_ms, or 0");
        }
        std::size_t witnesses = 0;
        bool malformed = false;
        for (std::size_t at = 0; at <= config.witness_address.size();) {
            const std::size_t comma =
                std::min(config.witness_address.find(',', at), config.witness_address.size());
            const std::string one = config.witness_address.substr(at, comma - at);
            const std::size_t colon = one.rfind(':');
            malformed =
                malformed || colon == std::string::npos || colon == 0 || colon + 1 == one.size();
            ++witnesses;
            at = comma + 1;
        }
        if (malformed) {
            errors.emplace_back("witness.address: each witness is host:port");
        } else if (witnesses % 2 == 0) {
            // An even number tolerates no more losses than one fewer, and two halves can each
            // think the other gone.
            errors.emplace_back("witness.address: an odd number of witnesses, so that a majority "
                                "decides");
        }
    }
    return errors;
}

} // namespace oeme::config
