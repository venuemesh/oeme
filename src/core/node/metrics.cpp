// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/metrics.hpp"

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replicator.hpp"
#include "oeme/core/node/jitter_monitor.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/common/release.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cmath>
#include <cstdint>
#include <charconv>
#include <string>
#include <string_view>

#include <unistd.h>

namespace oeme::core {

namespace {

constexpr double kNanosPerSecond = 1e9;

double seconds(std::uint64_t nanos) {
    return static_cast<double>(nanos) / kNanosPerSecond;
}

template <typename T>
void put(std::string& text, T value) {
    std::array<char, 32> digits{};
    const std::to_chars_result done =
        std::to_chars(digits.data(), digits.data() + digits.size(), value);
    text.append(digits.data(), done.ptr);
}

class Exposition {
public:
    template <typename T>
    void gauge(std::string_view name, std::string_view help, T value) {
        one(name, help, "gauge", value);
    }
    template <typename T>
    void counter(std::string_view name, std::string_view help, T value) {
        one(name, help, "counter", value);
    }

    void labelled(std::string_view name,
                  std::string_view help,
                  std::string_view label,
                  std::initializer_list<std::pair<std::string_view, std::int64_t>> values) {
        head(name, help, "gauge");
        for (const auto& [which, value] : values) {
            text_.append(name).append("{").append(label).append("=\"").append(which).append("\"} ");
            put(text_, value);
            text_ += '\n';
        }
    }

    void family(std::string_view name, std::string_view help, std::string_view type) {
        head(name, help, type);
    }
    template <typename T>
    void sample(std::string_view name, std::string_view labels, T value) {
        text_.append(name).append(labels).append(" ");
        put(text_, value);
        text_ += '\n';
    }

    void histogram(std::string_view name,
                   std::string_view help,
                   const LiveHistogram& from,
                   double seconds_per_unit) {
        static constexpr std::array<double, 24> kBounds{
            250e-9, 500e-9, 1e-6,   2.5e-6, 5e-6,   10e-6, 25e-6, 50e-6,
            100e-6, 250e-6, 500e-6, 1e-3,   2.5e-3, 5e-3,  10e-3, 25e-3,
            50e-3,  100e-3, 250e-3, 500e-3, 1.0,    2.5,   5.0,   10.0};
        // Spelled as Prometheus's own clients spell them, so equal bounds give equal labels.
        static constexpr std::array<std::string_view, kBounds.size()> kLabels{
            "2.5e-07", "5e-07",   "1e-06",  "2.5e-06", "5e-06",  "1e-05", "2.5e-05", "5e-05",
            "0.0001",  "0.00025", "0.0005", "0.001",   "0.0025", "0.005", "0.01",    "0.025",
            "0.05",    "0.1",     "0.25",   "0.5",     "1",      "2.5",   "5",       "10"};
        std::array<std::int64_t, kBounds.size()> units{};
        for (std::size_t i = 0; i < kBounds.size(); ++i) {
            units[i] = static_cast<std::int64_t>(std::floor(kBounds[i] / seconds_per_unit));
        }
        std::array<std::uint64_t, kBounds.size()> counts{};
        const std::uint64_t total = from.cumulative(units, counts);
        head(name, help, "histogram");
        for (std::size_t i = 0; i < kBounds.size(); ++i) {
            text_.append(name).append("_bucket{le=\"").append(kLabels[i]).append("\"} ");
            put(text_, counts[i]);
            text_ += '\n';
        }
        text_.append(name).append("_bucket{le=\"+Inf\"} ");
        put(text_, total);
        text_.append("\n").append(name).append("_sum ");
        put(text_, static_cast<double>(from.sum()) * seconds_per_unit);
        text_.append("\n").append(name).append("_count ");
        put(text_, total);
        text_ += '\n';
    }

    void summary(std::string_view name,
                 std::string_view help,
                 std::uint64_t nanos,
                 std::uint64_t count) {
        head(name, help, "summary");
        text_.append(name).append("_sum ");
        put(text_, seconds(nanos));
        text_.append("\n").append(name).append("_count ");
        put(text_, count);
        text_ += '\n';
    }

    [[nodiscard]] std::string take() { return std::move(text_); }

private:
    void head(std::string_view name, std::string_view help, std::string_view type) {
        text_.append("# HELP ").append(name).append(" ").append(help).append("\n");
        text_.append("# TYPE ").append(name).append(" ").append(type).append("\n");
    }
    template <typename T>
    void one(std::string_view name, std::string_view help, std::string_view type, T value) {
        head(name, help, type);
        text_.append(name).append(" ");
        put(text_, value);
        text_ += '\n';
    }

    std::string text_;
};

std::string label(std::string_view key, std::string_view value) {
    std::string out{"{"};
    out.append(key).append("=\"").append(value).append("\"}");
    return out;
}

std::string labels(std::string_view key1,
                   std::string_view value1,
                   std::string_view key2,
                   std::string_view value2) {
    std::string out{"{"};
    out.append(key1).append("=\"").append(value1).append("\",");
    out.append(key2).append("=\"").append(value2).append("\"}");
    return out;
}

std::string escaped(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (const char c : value) {
        if (c == '\\' || c == '"') {
            out += '\\';
            out += c;
        } else if (c == '\n') {
            out += "\\n";
        } else {
            out += c;
        }
    }
    return out;
}

std::string label_set(std::initializer_list<std::pair<std::string_view, std::string>> pairs) {
    std::string out{"{"};
    bool first = true;
    for (const auto& [key, value] : pairs) {
        if (!first) {
            out += ',';
        }
        first = false;
        out.append(key).append("=\"").append(escaped(value)).append("\"");
    }
    out += '}';
    return out;
}

template <typename E>
std::string name_of(E value) {
    for (const auto& entry : EnumTraits<E>::entries) {
        if (entry.value == value) {
            return std::string{entry.name};
        }
    }
    return std::to_string(static_cast<int>(value));
}

std::string yes_no(bool value) {
    return value ? "true" : "false";
}

void identity(Exposition& out, const PipelinedExchangeCore& core) {
    const ReleaseIdentity release = release_identity();
    out.family("oeme_build_info",
               "The build: version, commit, compiler, build type and PGO mode; always 1.", "gauge");
    out.sample("oeme_build_info",
               label_set({{"version", std::string{release.version}},
                          {"commit", std::string{release.commit}},
                          {"compiler", std::string{release.compiler}},
                          {"build_type", std::string{release.build_type}},
                          {"pgo", std::string{release.pgo}}}),
               1);

    const PipelineConfig& pipeline = core.pipeline_config();
    const ExchangeCoreConfig& rules = core.core_config();
    out.family("oeme_config_info",
               "The configuration the core was built with, as labels; always 1.", "gauge");
    out.sample(
        "oeme_config_info",
        label_set(
            {{"risk_shards", std::to_string(pipeline.risk_shards)},
             {"matching_shards", std::to_string(pipeline.matching_shards)},
             {"ring_size", std::to_string(pipeline.ring_buffer_size)},
             {"wait_strategy", name_of(pipeline.wait_strategy)},
             {"journaling", yes_no(pipeline.journaling_enabled)},
             {"group_commit", yes_no(pipeline.group_commit)},
             {"journal_compressors", std::to_string(pipeline.journal_compressors)},
             {"replication", yes_no(pipeline.replication)},
             {"replica_on_loss",
              pipeline.replica_on_loss == Replicator::Config::OnLoss::WAIT ? "WAIT" : "DEGRADE"},
             {"group_limit", std::to_string(pipeline.msgs_in_group_limit)},
             {"risk_ahead", yes_no(pipeline.risk_ahead)},
             {"stage_busy", yes_no(pipeline.measure_stage_busy)},
             {"latency_sample_shift", std::to_string(pipeline.latency_sample_shift)},
             {"event_pool_capacity", std::to_string(rules.event_pool_capacity)},
             {"risk_processing", yes_no(rules.risk.risk_processing_enabled)},
             {"margin_trading", yes_no(rules.risk.margin_trading_enabled)},
             {"matching_risk_processing", yes_no(rules.matching.risk_processing_enabled)},
             {"matching_margin_trading", yes_no(rules.matching.margin_trading_enabled)},
             {"self_trade_prevention", name_of(rules.matching.self_trade_prevention)},
             {"size_increase", name_of(rules.matching.size_increase)},
             {"l2_every_command", yes_no(rules.matching.send_l2_for_every_command)},
             {"l2_depth", std::to_string(rules.matching.l2_refresh_depth)}}),
        1);

    std::array<char, 17> hex{};
    std::to_chars_result done =
        std::to_chars(hex.data(), hex.data() + 16, config_fingerprint(rules), 16);
    std::string fingerprint(static_cast<std::size_t>(16 - (done.ptr - hex.data())), '0');
    fingerprint.append(hex.data(), done.ptr);
    out.family("oeme_config_fingerprint_info",
               "A hash of the settings that change answers, in hexadecimal; always 1.", "gauge");
    out.sample("oeme_config_fingerprint_info", label_set({{"fingerprint", fingerprint}}), 1);
}

void liveness(Exposition& out,
              const PipelinedExchangeCore& core,
              const PipelinedExchangeCore::StagePositions& at) {
    out.gauge("oeme_core_running", "Whether the core's stages are running.",
              core.running() ? 1 : 0);
    out.gauge("oeme_core_failed", "Whether a stage has failed; the core then answers nothing more.",
              core.failed() ? 1 : 0);
    out.family("oeme_shard_sequence", "The last command each shard of a stage has passed.",
               "gauge");
    for (std::size_t i = 0; i < at.risk.size(); ++i) {
        out.sample("oeme_shard_sequence", labels("stage", "risk", "shard", std::to_string(i)),
                   at.risk[i]);
        out.sample("oeme_shard_sequence", labels("stage", "settle", "shard", std::to_string(i)),
                   at.settle[i]);
    }
    for (std::size_t i = 0; i < at.matching.size(); ++i) {
        out.sample("oeme_shard_sequence", labels("stage", "matching", "shard", std::to_string(i)),
                   at.matching[i]);
    }
    out.family("oeme_backlog_commands",
               "Commands claimed and not yet past the stage: one that grows while the stage's "
               "sequence stands "
               "still is a stage that stopped.",
               "gauge");
    const auto backlog = [&](std::string_view stage, std::int64_t sequence) {
        if (sequence >= -1) {
            out.sample("oeme_backlog_commands", label("stage", stage),
                       std::max<std::int64_t>(at.claimed - sequence, 0));
        }
    };
    backlog("grouping", at.grouping);
    backlog("journal", at.journal);
    backlog("durable", at.durable);
    backlog("replicated", at.replicated);
    backlog("results", at.results);
    out.counter("oeme_groups_total", "Groups the grouping stage has formed.", core.groups_formed());
}

std::uint64_t resident_bytes() {
    std::FILE* statm = std::fopen("/proc/self/statm", "r");
    if (statm == nullptr) {
        return 0;
    }
    unsigned long long pages = 0;
    unsigned long long resident = 0;
    const int read = std::fscanf(statm, "%llu %llu", &pages, &resident);
    static_cast<void>(std::fclose(statm));
    const long page = ::sysconf(_SC_PAGESIZE);
    return read == 2 && page > 0 ? resident * static_cast<std::uint64_t>(page) : 0;
}

void resident(Exposition& out) {
    out.gauge("process_resident_memory_bytes", "Resident memory size in bytes.", resident_bytes());
}

void capacity(Exposition& out, const PipelinedExchangeCore& core) {
    resident(out);
    const PipelinedExchangeCore::Capacity held = core.capacity();
    const auto per_shard = [&](std::string_view name, std::string_view help,
                               const std::vector<PipelinedExchangeCore::ShardCapacity>& shards,
                               std::int64_t PipelinedExchangeCore::ShardCapacity::* field) {
        out.family(name, help, "gauge");
        for (std::size_t i = 0; i < shards.size(); ++i) {
            out.sample(name, label("shard", std::to_string(i)), shards[i].*field);
        }
    };
    using C = PipelinedExchangeCore::ShardCapacity;
    per_shard("oeme_books", "Order books each matching shard holds.", held.matching, &C::books);
    per_shard("oeme_resting_orders", "Orders resting in each matching shard's books.",
              held.matching, &C::resting_orders);
    per_shard("oeme_event_nodes_in_use",
              "Event nodes each matching shard's pool holds outside its ring.", held.matching,
              &C::events_in_use);
    per_shard("oeme_event_nodes_allocated",
              "Event nodes each matching shard's pool has allocated; a rise is a pool that "
              "overflowed and grew.",
              held.matching, &C::events_allocated);
    per_shard("oeme_profiles", "User profiles each risk shard holds.", held.risk, &C::profiles);
    out.family("oeme_shard_read_fresh",
               "Whether each shard read the counts above at this scrape; 0 is an idle shard, its "
               "last counts shown.",
               "gauge");
    for (std::size_t i = 0; i < held.matching.size(); ++i) {
        out.sample("oeme_shard_read_fresh", labels("stage", "matching", "shard", std::to_string(i)),
                   held.matching[i].fresh ? 1 : 0);
    }
    for (std::size_t i = 0; i < held.risk.size(); ++i) {
        out.sample("oeme_shard_read_fresh", labels("stage", "risk", "shard", std::to_string(i)),
                   held.risk[i].fresh ? 1 : 0);
    }
    out.family(
        "oeme_symbol_commands_per_second",
        "Commands a second to each matching shard's busiest symbols since the previous scrape.",
        "gauge");
    for (std::size_t i = 0; i < held.matching.size(); ++i) {
        for (const PipelinedExchangeCore::SymbolLoad& load : held.matching[i].busiest) {
            out.sample("oeme_symbol_commands_per_second",
                       labels("shard", std::to_string(i), "symbol", std::to_string(load.symbol)),
                       load.per_second);
        }
    }
}

void snapshots(Exposition& out, const PipelinedExchangeCore& core) {
    const PipelinedExchangeCore::SnapshotStats s = core.snapshot_stats();
    out.counter("oeme_snapshots_total", "Snapshots taken whole.", s.taken);
    out.counter("oeme_snapshot_failures_total", "Snapshots that failed.", s.failed);
    if (!s.last_end.has_value()) {
        return;
    }
    out.gauge("oeme_snapshot_last_sequence", "The command the last whole snapshot holds.",
              s.last_sequence);
    out.gauge("oeme_snapshot_last_duration_seconds", "How long the last whole snapshot took.",
              seconds(s.last_nanos));
    out.gauge("oeme_snapshot_last_pause_seconds",
              "How long the answers waited for the last whole snapshot: its capture at its "
              "sequence and the journal's move to its base.",
              seconds(s.last_pause_nanos));
    out.gauge("oeme_snapshot_last_capture_seconds",
              "The longest a stage took to serialise its part of the last whole snapshot.",
              seconds(s.last_capture_nanos));
    out.gauge("oeme_snapshot_last_write_seconds",
              "How long the last whole snapshot's parts took to store, beside the pipeline.",
              seconds(s.last_write_nanos));
    out.gauge(
        "oeme_snapshot_age_seconds", "Since the last whole snapshot ended.",
        std::chrono::duration<double>(std::chrono::steady_clock::now() - *s.last_end).count());
    if (s.last_bytes.has_value()) {
        out.gauge("oeme_snapshot_last_bytes",
                  "The bytes the last whole snapshot takes in the store.", *s.last_bytes);
    }
}

void activity(Exposition& out, const PipelinedExchangeCore& core) {
    const std::vector<PipelinedExchangeCore::StageActivity> stages = core.stage_activity();
    out.family("oeme_stage_batches_total", "Batches each stage has taken.", "counter");
    for (const auto& stage : stages) {
        out.sample("oeme_stage_batches_total",
                   labels("stage", stage.stage, "shard", std::to_string(stage.shard)),
                   stage.batches);
    }
    out.family("oeme_stage_commands_total",
               "Commands each stage has taken; over its batches, the mean batch, near one when the "
               "stage waits for work.",
               "counter");
    for (const auto& stage : stages) {
        out.sample("oeme_stage_commands_total",
                   labels("stage", stage.stage, "shard", std::to_string(stage.shard)),
                   stage.commands);
    }
    if (core.measures_stage_busy()) {
        const double per_tick = 1.0 / core.ticks_per_second();
        out.family("oeme_stage_busy_seconds_total",
                   "Time each stage has spent from its pickups to its releases: its rate is the "
                   "stage's load.",
                   "counter");
        for (const auto& stage : stages) {
            out.sample("oeme_stage_busy_seconds_total",
                       labels("stage", stage.stage, "shard", std::to_string(stage.shard)),
                       static_cast<double>(stage.busy_ticks) * per_tick);
        }
    }
}

void business(Exposition& out, const PipelinedExchangeCore& core) {
    const AnswerCounts& answers = core.answer_counts();
    out.family("oeme_answers_total", "Answers by command type and result code.", "counter");
    for (std::size_t c = 0; c < AnswerCounts::kCommands; ++c) {
        for (std::size_t r = 0; r < AnswerCounts::kResults; ++r) {
            if (const std::uint64_t n = answers.at(c, r); n != 0) {
                out.sample("oeme_answers_total",
                           labels("command", AnswerCounts::command_name(c), "result",
                                  AnswerCounts::result_name(r)),
                           n);
            }
        }
    }
    out.family("oeme_trades_total", "Trades each matching shard has made.", "counter");
    for (std::size_t i = 0; i < static_cast<std::size_t>(core.matching_shard_count()); ++i) {
        out.sample("oeme_trades_total", label("shard", std::to_string(i)),
                   core.trade_counts(i).trades.load(std::memory_order_relaxed));
    }
    out.family("oeme_traded_size_total", "Lots those trades traded.", "counter");
    for (std::size_t i = 0; i < static_cast<std::size_t>(core.matching_shard_count()); ++i) {
        out.sample("oeme_traded_size_total", label("shard", std::to_string(i)),
                   core.trade_counts(i).size.load(std::memory_order_relaxed));
    }
}

} // namespace

std::string primary_metrics(const PipelinedExchangeCore& core) {
    Exposition out;
    const PipelinedExchangeCore::StagePositions at = core.stage_positions();
    out.labelled("oeme_sequence", "The last command each stage has passed.", "stage",
                 {{"claimed", at.claimed},
                  {"grouping", at.grouping},
                  {"journal", at.journal},
                  {"durable", at.durable},
                  {"replicated", at.replicated},
                  {"results", at.results}});
    identity(out, core);
    liveness(out, core, at);
    activity(out, core);
    business(out, core);
    capacity(out, core);
    snapshots(out, core);
    if (core.answer_latency().on()) {
        out.histogram("oeme_answer_latency_seconds",
                      "From a command's claim to its answer in the core, one command in "
                      "2^latency_sample_shift.",
                      core.answer_latency().histogram(), 1.0 / core.ticks_per_second());
    }
    if (const LiveHistogram* syncs = core.journal_sync_histogram(); syncs != nullptr) {
        out.histogram("oeme_journal_sync_duration_seconds", "Each sync of the journal.", *syncs,
                      1e-9);
    }
    out.summary("oeme_journal_sync_seconds", "The journal's syncs: their time and their number.",
                core.journal_sync_nanos(), core.journal_syncs());
    out.counter("oeme_journal_bytes_total", "Bytes written to the journal.", core.journal_bytes());

    const Replicator* replicator = core.replicator();
    if (replicator == nullptr) {
        return out.take();
    }
    const Replicator::Counters c = replicator->counters();
    out.gauge("oeme_epoch", "The epoch this primary holds; a change is a failover.", c.epoch);
    out.gauge("oeme_replication_connected", "Whether a standby is connected and following.",
              replicator->connected() ? 1 : 0);
    out.gauge("oeme_replication_degraded", "Whether the primary answers without its standby.",
              replicator->degraded() ? 1 : 0);
    out.gauge("oeme_replication_quiet",
              "Whether the replication port is quiet: the primary did not prove progress.",
              replicator->quiet() ? 1 : 0);
    out.gauge("oeme_replication_acked", "The last command the standby acknowledged.", c.acked);
    out.gauge("oeme_replication_lag_commands",
              "Commands journaled on the primary and not acknowledged by the standby.",
              std::max<std::int64_t>(at.durable - c.acked, 0));
    out.summary("oeme_replication_ack_seconds",
                "From a frame's send to its acknowledgement, sampled one frame at a time.",
                c.ack_nanos, c.ack_samples);
    out.gauge("oeme_replication_ack_max_seconds",
              "The longest acknowledgement sampled since start.", seconds(c.ack_max_nanos));
    out.histogram("oeme_replication_ack_duration_seconds",
                  "From a frame's send to its acknowledgement, sampled one frame at a time.",
                  replicator->ack_histogram(), 1e-9);
    out.counter("oeme_replication_frames_total", "Frames sent the first time.", c.messages);
    out.counter("oeme_replication_bytes_total", "Their bytes, headers included.", c.bytes);
    out.counter("oeme_replication_acks_total", "Acknowledgements that moved.", c.acks);
    out.counter("oeme_replication_connections_total", "Standbys taken on.", c.connections);
    out.counter("oeme_replication_refused_total", "Standbys refused at their greeting.", c.refused);
    out.counter("oeme_replication_broken_total",
                "Links dropped because the standby broke the protocol.", c.broken);
    out.counter(
        "oeme_replication_auth_failures_total",
        "Standbys that did not prove the cluster's key, and messages whose MAC did not hold.",
        c.auth_failures);
    out.counter("oeme_replication_degradations_total", "Times the standby was let go.",
                c.degradations);
    out.counter("oeme_replication_quiets_total",
                "Times the replication port went quiet: the primary did not prove progress.",
                c.quiets);
    out.counter("oeme_replication_evicted_total", "Retained frames let go unacknowledged.",
                c.evicted);
    out.counter("oeme_replication_stalls_total",
                "Times the retained copy was full and the pipeline waited.", c.stalls);
    out.counter("oeme_replication_resent_total",
                "Frames sent again from memory to a standby catching up.", c.resent);
    out.counter("oeme_replication_from_journal_total",
                "Frames sent again from the journal to a standby catching up.", c.from_journal);
    out.counter("oeme_replication_next_runs_total",
                "Standbys of the run before told to begin this one from their own state.",
                c.next_runs);
    out.counter("oeme_replication_seeds_needed_total",
                "Standbys told to ask for a seed: behind the journal, or of another run.",
                c.seeds_needed);
    out.counter("oeme_replication_seeds_total", "Standbys sent a whole snapshot.", c.seeds);
    return out.take();
}

std::string standby_metrics(const StandbyReplica& standby) {
    Exposition out;
    identity(out, standby.core());
    // Not the books' capacity: the applier mutates them on another thread.
    resident(out);
    const StandbyReplica::Counters c = standby.counters();
    out.gauge("oeme_standby_epoch", "The epoch of the primary it follows.", standby.epoch());
    out.labelled("oeme_standby_sequence", "The last command received, written and applied.",
                 "stage",
                 {{"received", standby.received()},
                  {"written", standby.written()},
                  {"applied", standby.applied()}});
    out.gauge("oeme_standby_replay_lag_commands", "Commands received and not yet applied.",
              std::max<std::int64_t>(standby.received() - standby.applied(), 0));
    out.gauge("oeme_standby_disconnected", "Whether its link to the primary went.",
              standby.disconnected() ? 1 : 0);
    out.gauge("oeme_standby_queued_bytes", "Frames' bytes waiting to be applied.", c.queued_bytes);
    out.gauge("oeme_standby_unwritten_bytes", "Frames' bytes waiting to be written.",
              c.unwritten_bytes);
    out.counter("oeme_standby_frames_total", "Frames received.", c.frames);
    out.counter("oeme_standby_bytes_total", "Their bytes.", c.bytes);
    out.counter("oeme_standby_acks_total", "Acknowledgements sent.", c.acks);
    out.counter("oeme_standby_syncs_total", "Journal syncs.", c.syncs);
    out.counter("oeme_standby_held_back_total",
                "Times the receiver stopped reading for want of room.", c.held_back);
    out.summary("oeme_standby_snapshot_seconds", "Snapshots taken: their time and their number.",
                c.snapshot_nanos, c.snapshots);
    out.gauge("oeme_standby_last_snapshot", "The command the last snapshot holds.",
              c.last_snapshot);
    out.counter("oeme_standby_probes_mismatched_total",
                "State hashes that did not agree with the primary's.", c.probes_mismatched);
    out.counter("oeme_standby_probes_matched_total", "State hashes that agreed with the primary's.",
                c.probes_matched);
    out.counter("oeme_standby_probes_skipped_total",
                "Probes with no state taken at their mark, not compared.", c.probes_skipped);
    out.counter(
        "oeme_standby_auth_failures_total",
        "Primaries that did not prove the cluster's key, and messages whose MAC did not hold.",
        c.auth_failures);
    return out.take();
}

std::string jitter_metrics(const JitterMonitor& jitter) {
    Exposition out;
    out.gauge("oeme_pause_threshold_seconds",
              "The shortest gap the jitter thread counts as a pause.",
              static_cast<double>(jitter.config().threshold.count()) / kNanosPerSecond);
    out.histogram(
        "oeme_pause_duration_seconds",
        "Gaps the jitter thread did not run for, at least the threshold: the host's pauses.",
        jitter.pauses(), 1e-9);
    out.gauge("oeme_pause_interval_max_seconds",
              "The longest gap of the jitter thread's last whole interval.",
              static_cast<double>(jitter.interval_max_ns()) / kNanosPerSecond);
    out.gauge("oeme_pause_max_seconds", "The longest gap since the jitter thread started.",
              static_cast<double>(jitter.max_ns()) / kNanosPerSecond);
    return out.take();
}

} // namespace oeme::core
