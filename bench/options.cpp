// SPDX-License-Identifier: Apache-2.0
#include "options.hpp"

#include "oeme/config/config_file.hpp"
#include "oeme/config/document.hpp"
#include "oeme/config/row_builders.hpp"
#include "oeme/config/settings.hpp"

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <utility>

namespace oeme::bench {

namespace rows = config::rows;
using config::Constraint;
using config::Entry;
using config::Row;
using config::RowShape;
using config::SettingClass;
using config::SettingKind;
using config::SettingValue;

config::NodeConfig Options::bench_node_defaults() {
    config::NodeConfig node;
    node.pipeline.wait_strategy = core::CoreWaitStrategy::BUSY_SPIN;
    node.core.matching.order_id_hash_key = kBenchIdHashKey;
    return node;
}

namespace {

using O = Options;
constexpr auto R = SettingClass::RESTART;
constexpr auto N = Constraint::NONE;

constexpr std::array<std::string_view, 3> kLayers{"NONE", "BOOK", "ALL"};
constexpr std::array<std::string_view, 3> kRunners{"oeme_bench", "oeme_failover", "oeme_load"};
constexpr std::array<std::string_view, 11> kProfiles{"NONE", "W1", "W2", "W3", "W4", "W5",
                                                     "W6",   "W7", "W8", "W9", "W10"};
constexpr std::array<std::string_view, 3> kAcks{"RECEIVED", "WRITTEN", "DURABLE"};

template <auto Member>
constexpr Row<O> integer(std::string_view path,
                         std::string_view unit,
                         std::int64_t min,
                         std::int64_t max,
                         std::string_view description) {
    return rows::integer<O, Member>(path, R, unit, min, max, N, description);
}
template <auto Member>
constexpr Row<O> boolean(std::string_view path, std::string_view description) {
    return rows::boolean<O, Member>(path, R, description);
}
template <auto Member>
constexpr Row<O> share(std::string_view path, double max, std::string_view description) {
    return rows::real<O, Member>(path, R, {}, 0.0, max, description);
}
template <auto Member>
constexpr Row<O> text(std::string_view path, std::string_view description) {
    return rows::text<O, Member>(path, R, description);
}

// `Names` holds the enumeration's names in its order, for an enumeration with no code table.
template <typename E, const auto& Names, E O::* Member>
constexpr Row<O> ordinal(std::string_view path, std::string_view description) {
    return {RowShape{.path = path,
                     .klass = R,
                     .kind = SettingKind::CHOICE,
                     .unit = {},
                     .choices = Names,
                     .description = description},
            [](const O& o) -> SettingValue {
                return std::string{Names[static_cast<std::size_t>(o.*Member)]};
            },
            [](O& o, const SettingValue& v) {
                const auto at = std::ranges::find(Names, std::get<std::string>(v));
                o.*Member = static_cast<E>(at - Names.begin());
            }};
}

// clang-format off
const std::array kRows{
    text<&O::scenario_name>("scenario.name", "What the scenario is called, as its reports name it."),
    text<&O::scenario_about>("scenario.about", "What it shows."),
    rows::word<O, kRunners, &O::scenario_runner>("scenario.runner", R,
                                                 "The program that runs it: this benchmark, the failover bed "
                                                 "(oeme_failover gateway and verify --scenario), or "
                                                 "oeme-load (prepare, then run --scenario)."),
    integer<&O::messages>("run.messages", "messages", 1, 10'000'000'000, "Messages in each measured run."),
    integer<&O::warmup_cycles>("run.warmup", "cycles", 0, 1'000, "Warm-up cycles before measuring."),
    integer<&O::repeats>("run.repeats", "runs", 1, 1'000,
                         "How many times to measure; the median and the range are reported."),
    integer<&O::rate>("run.rate", "messages a second", 0, 1'000'000'000,
                      "The paced runs' rate; 0 skips them and measures throughput alone."),
    integer<&O::duration>("run.duration", "s", 0, 30 * 86'400,
                          "One paced run of this long at the rate, reported a minute at a time; 0, none."),
    integer<&O::burst>("run.burst", "messages", 1, 1'000'000,
                       "Paced runs send this many messages at once, every so many intervals (W9)."),
    integer<&O::producers>("run.producers", "threads", 1, 64,
                           "Threads that submit at once, the stream split by user (throughput only)."),
    integer<&O::batch>("run.batch", "commands", 1, 65'536, "Commands each producer submits at a time."),
    ordinal<Layer, kLayers, &O::layer>("run.layer",
                                       "One layer of the core on one thread instead of the pipeline: the book, "
                                       "or every layer in turn."),
    boolean<&O::matching_only>("run.matching_only",
                               "The matching shards alone, each on a thread: no risk and no grouping."),
    boolean<&O::ramp>("run.ramp", "Walk the rate ramp instead of measuring at one rate."),
    boolean<&O::scale>("run.scale", "Walk the shard shapes."),
    boolean<&O::market_data>("run.market_data", "The market data engine on the results stage."),
    boolean<&O::recovery>("run.recovery",
                          "With a journal folder: a snapshot after the warm-up, timed, and a recovery from it "
                          "after the measured runs."),
    boolean<&O::reference>("run.reference", "The book layer on the naive book, the reference implementation."),
    integer<&O::probe_minutes>("run.probe_minutes", "min", 0, 1'440,
                               "With a duration and replication, compare the states every so many minutes; "
                               "0, at the end."),
    integer<&O::balances_every_s>("run.balances_every_s", "s", 0, 86'400,
                                  "With a duration, check every currency's total every so many seconds; 0, never."),
    integer<&O::snapshot_every_s>("run.snapshot_every_s", "s", 0, 86'400,
                                  "With a duration and journal.dir, a snapshot every so many seconds, and the older "
                                  "ones dropped with their journals; 0, none."),
    integer<&O::snapshot_keep>("run.snapshot_keep", "snapshots", 1, 1'000,
                               "The newest snapshots kept, with the journal from the oldest of them on."),
    rows::word<O, kProfiles, &O::profile>("workload.profile", R,
                                          "A workload profile, the venue with some knobs set; a "
                                          "knob given as well wins. W1 new only, W2 cancel heavy, W3 the "
                                          "venue, W4 matching heavy, W5 sweeps, W6 hot instrument, W7 many "
                                          "instruments, W8 large book, W9 burst, W10 an hour."),
    boolean<&O::venue>("workload.venue",
                       "A venue's shape: many symbols of falling activity, market makers, orders near the "
                       "best price."),
    boolean<&O::margin>("workload.margin", "A futures symbol through the margin risk path."),
    boolean<&O::nop>("workload.nop", "NOP commands only: what handing a slot through the pipeline costs."),
    integer<&O::symbols>("workload.symbols", "symbols", 1, 1'000'000, "Symbols; a venue takes 1000 unless given."),
    integer<&O::users>("workload.users", "accounts", 1, 1'000'000'000,
                       "Accounts; a venue takes 100000 unless given."),
    integer<&O::resting_orders>("workload.resting", "orders", 1, 1'000'000'000,
                                "Resting orders each book is held at, outside a venue."),
    boolean<&O::balance>("workload.balance", "A venue's symbols moved between shards to even out their load."),
    share<&O::place_share>("workload.place_share", 1.0, "Of the messages that do not take: the share that place."),
    share<&O::cancel_share>("workload.cancel_share", 1.0, "... and the share that cancel; the rest move."),
    share<&O::aggressive>("workload.aggressive", 1.0, "The share of the busiest symbol's messages that take."),
    share<&O::trade_decay>("workload.trade_decay", 10.0, "How that share falls with a symbol's rank."),
    share<&O::skew>("workload.skew", 10.0, "Zipf exponent of messages by symbol rank; 0, uniform."),
    share<&O::at_best>("workload.at_best", 1.0, "The share of passive orders at the best price."),
    share<&O::hot_share>("workload.hot_share", 1.0, "The share of all messages to the busiest symbol; 0, Zipf's."),
    share<&O::depth_scale>("workload.depth_scale", 1'000.0, "Every book's depth times this."),
    share<&O::own_stp>("workload.own_stp", 1.0,
                       "The share of placements with a self-trade prevention of their own."),
    integer<&O::size_max>("workload.size_max", "lots", 1, 1'000'000'000, "An order is 1 to this many lots."),
    integer<&O::sweep>("workload.sweep", "levels", 0, 1'000, "An order that takes sweeps this many levels."),
    boolean<&O::hold_depth>("workload.hold_depth", "Books are held at their depth; off, they grow (W1)."),
    integer<&O::funding>("workload.funding", "times", 0, 1'000'000,
                         "Every account's deposits times this; 0, the profile's (a thousand for W1 and W8, else one)."),
    boolean<&O::tape>("tape.enabled",
                      "The long run's stream from a circular tape generated before it, kept in "
                      "tape.dir under a name its settings decide; with run.rate 0, unpaced."),
    text<&O::tape_dir>("tape.dir", "Where tapes are kept."),
    integer<&O::tape_commands>("tape.commands", "commands", 0, 1'000'000'000'000,
                               "The lap; 0, five minutes at run.rate."),
    share<&O::tape_standing>("tape.standing", 1.0,
                             "The share of each book's depth its standing book holds, one order a level."),
    integer<&O::tape_seed>("tape.seed", {}, 0, std::numeric_limits<std::int64_t>::max(), "The tape's seed."),
    integer<&O::tape_generators>("tape.generators", "threads", 0, 1'024,
                                 "Threads that generate a tape not yet made; 0, every CPU."),
    integer<&O::tape_decoders>("tape.decoders", "threads", 1, 64, "Threads that decode the tape as it plays."),
    rows::cpus<O, &O::tape_cpus>("tape.cpus", "The decoders' CPUs, in turn; empty, the scheduler's choice."),
    boolean<&O::tape_memory>("tape.memory", "Read the whole tape into memory rather than map it from its file."),
    text<&O::standby_of>("standby.of", "Be the standby of the primary at this host:port; empty, be the primary."),
    ordinal<core::StandbyReplica::Ack, kAcks, &O::standby_ack>(
        "standby.ack", "When the standby acknowledges a frame: received, written, or synced."),
    text<&O::standby_journal>("standby.journal", "The standby's journal to files in this folder; empty, none."),
    integer<&O::standby_queue_mb>("standby.queue_mb", "MB", -1, 1'000'000,
                                  "The bound on each of the standby's queues; -1, its default."),
    integer<&O::standby_snapshot_s>("standby.snapshot_s", "s", -1, 86'400,
                                    "Seconds between the standby's snapshots; -1, its default; 0, none."),
    integer<&O::standby_partition_mb>("standby.partition_mb", "MB", 0, 1'000'000,
                                      "The standby's journal rolls to a new file every so many MB; 0, the store's."),
    integer<&O::busy_poll_us>("link.busy_poll_us", "us", 0, 1'000'000,
                              "The replication link's sockets busy-poll this long (SO_BUSY_POLL); 0, the system's."),
    text<&O::dpdk_eal>("link.dpdk", "The replication link over DPDK: the EAL's arguments; empty, TCP."),
    integer<&O::dpdk_port>("link.dpdk_port", {}, 0, 65'535, "The DPDK port."),
    text<&O::dpdk_peer>("link.dpdk_peer", "The other host's port's MAC."),
    text<&O::out_path>("report.out", "The result in full to this file: description, every run, every histogram."),
    text<&O::json_path>("report.json",
                        "The JSON report to this file: the scenario, the build, the host, the configuration, every "
                        "measure and each criterion's verdict; a long run's minutes beside it, a JSON line each."),
    boolean<&O::positions>("report.positions",
                           "Sample each stage's position during the throughput runs and report its lag."),
    boolean<&O::stages>("report.stages", "With a rate: the first run's latency split stage by stage."),
    boolean<&O::core_latency>("report.core_latency", "With matching only: each command's time in the core."),
};
// clang-format on

constexpr std::array<std::string_view, 7> kSections{"scenario", "run",  "workload", "tape",
                                                    "standby",  "link", "report"};

struct Word {
    std::string_view given;
    std::string_view setting;
};

constexpr std::array<Word, 3> kWaitWords{
    {{"busy", "BUSY_SPIN"}, {"yield", "YIELDING"}, {"block", "BLOCKING"}}};
constexpr std::array<Word, 2> kLossWords{{{"wait", "WAIT"}, {"degrade", "DEGRADE"}}};
constexpr std::array<Word, 3> kAckWords{
    {{"received", "RECEIVED"}, {"written", "WRITTEN"}, {"durable", "DURABLE"}}};

struct Alias {
    std::string_view flag;
    std::string_view path;
    std::string_view fixed{};
    std::array<std::string_view, 2> also{};
    std::span<const Word> words{};
};

constexpr std::array kAliases{
    Alias{"--ring", "pipeline.ring_size"},
    Alias{"--matching", "pipeline.matching_shards"},
    Alias{"--risk", "pipeline.risk_shards"},
    Alias{"--group", "pipeline.group_limit"},
    Alias{"--group-idle-ns", "pipeline.group_idle_ns"},
    Alias{"--no-risk-ahead", "pipeline.risk_ahead", "false"},
    Alias{"--wait", "pipeline.wait_strategy", {}, {}, kWaitWords},
    Alias{"--journal", "journal.enabled", "true"},
    Alias{"--journal-dir", "journal.dir", {}, {"journal.enabled=true"}},
    Alias{"--group-commit", "journal.group_commit", "true"},
    Alias{"--no-group-commit", "journal.group_commit", "false"},
    Alias{"--linger-us", "journal.linger_us"},
    Alias{"--compressors", "journal.compressors"},
    Alias{"--replicate",
          "replication.port",
          {},
          {"replication.enabled=true", "journal.enabled=true"}},
    Alias{"--standby-loss", "replication.on_loss", {}, {}, kLossWords},
    Alias{"--standby-timeout-ms", "replication.loss_timeout_ms"},
    Alias{"--metrics-port", "metrics.port"},
    Alias{"--stage-busy", "metrics.stage_busy", "true"},
    Alias{"--latency-sample", "metrics.latency_sample_shift"},
    Alias{"--id-hash-key", "core.order_id_hash_key"},
    Alias{"--pin", "cpu.stages"},
    Alias{"--flush-cpu", "cpu.flush"},
    Alias{"--sync-cpu", "cpu.sync"},
    Alias{"--compress-cpus", "cpu.compress"},
    Alias{"--replica-cpu", "cpu.replica"},
    Alias{"--jitter-cpu", "cpu.jitter", {}, {"metrics.jitter=true"}},
    Alias{"--messages", "run.messages"},
    Alias{"--warmup", "run.warmup"},
    Alias{"--repeat", "run.repeats"},
    Alias{"--rate", "run.rate"},
    Alias{"--duration", "run.duration"},
    Alias{"--burst", "run.burst"},
    Alias{"--producers", "run.producers"},
    Alias{"--batch", "run.batch"},
    Alias{"--book", "run.layer", "BOOK"},
    Alias{"--layers", "run.layer", "ALL"},
    Alias{"--matching-only", "run.matching_only", "true"},
    Alias{"--ramp", "run.ramp", "true"},
    Alias{"--scale", "run.scale", "true"},
    Alias{"--market-data", "run.market_data", "true"},
    Alias{"--recovery", "run.recovery", "true"},
    Alias{"--reference", "run.reference", "true"},
    Alias{"--probe-minutes", "run.probe_minutes"},
    Alias{"--profile", "workload.profile"},
    Alias{"--venue", "workload.venue", "true"},
    Alias{"--margin", "workload.margin", "true"},
    Alias{"--nop", "workload.nop", "true"},
    Alias{"--symbols", "workload.symbols"},
    Alias{"--users", "workload.users"},
    Alias{"--resting", "workload.resting"},
    Alias{"--no-balance", "workload.balance", "false"},
    Alias{"--place-share", "workload.place_share"},
    Alias{"--cancel-share", "workload.cancel_share"},
    Alias{"--aggressive", "workload.aggressive"},
    Alias{"--trade-decay", "workload.trade_decay"},
    Alias{"--skew", "workload.skew"},
    Alias{"--at-best", "workload.at_best"},
    Alias{"--hot-share", "workload.hot_share"},
    Alias{"--depth-scale", "workload.depth_scale"},
    Alias{"--own-stp", "workload.own_stp"},
    Alias{"--size-max", "workload.size_max"},
    Alias{"--sweep", "workload.sweep"},
    Alias{"--funding", "workload.funding"},
    Alias{"--tape", "tape.enabled", "true"},
    Alias{"--tape-dir", "tape.dir", {}, {"tape.enabled=true"}},
    Alias{"--tape-commands", "tape.commands", {}, {"tape.enabled=true"}},
    Alias{"--tape-decoders", "tape.decoders"},
    Alias{"--tape-cpus", "tape.cpus"},
    Alias{"--tape-memory", "tape.memory", "true"},
    Alias{"--balances-every-s", "run.balances_every_s"},
    Alias{"--snapshot-every-s", "run.snapshot_every_s"},
    Alias{"--snapshot-keep", "run.snapshot_keep"},
    Alias{"--tape-standing", "tape.standing"},
    Alias{"--tape-seed", "tape.seed"},
    Alias{"--tape-generators", "tape.generators"},
    Alias{"--standby", "standby.of"},
    Alias{"--standby-ack", "standby.ack", {}, {}, kAckWords},
    Alias{"--standby-journal", "standby.journal"},
    Alias{"--standby-queue-mb", "standby.queue_mb"},
    Alias{"--standby-snapshot-s", "standby.snapshot_s"},
    Alias{"--standby-partition-mb", "standby.partition_mb"},
    Alias{"--busy-poll-us", "link.busy_poll_us"},
    Alias{"--dpdk", "link.dpdk"},
    Alias{"--dpdk-port", "link.dpdk_port"},
    Alias{"--dpdk-peer", "link.dpdk_peer"},
    Alias{"--out", "report.out"},
    Alias{"--report", "report.json"},
    Alias{"--positions", "report.positions", "true"},
    Alias{"--stages", "report.stages", "true"},
    Alias{"--core-latency", "report.core_latency", "true"},
};

std::vector<std::string_view> profile_settings(std::string_view profile) {
    std::vector<std::string_view> out{"workload.venue=true"};
    if (profile == "W1") {
        out.insert(out.end(), {"workload.place_share=1.0", "workload.cancel_share=0.0",
                               "workload.aggressive=0.0", "workload.hold_depth=false"});
    } else if (profile == "W2") {
        out.insert(out.end(), {"workload.place_share=0.5", "workload.cancel_share=0.5"});
    } else if (profile == "W4") {
        out.insert(out.end(), {"workload.aggressive=0.5", "workload.trade_decay=0.0"});
    } else if (profile == "W5") {
        out.insert(out.end(),
                   {"workload.aggressive=0.1", "workload.trade_decay=0.0", "workload.sweep=5"});
    } else if (profile == "W6") {
        out.emplace_back("workload.hot_share=0.5");
    } else if (profile == "W8") {
        out.emplace_back("workload.depth_scale=40.0");
    } else if (profile == "W9") {
        out.emplace_back("run.burst=1000");
    } else if (profile == "W10") {
        out.emplace_back("run.duration=3600");
    }
    return out;
}

Entry text_entry(std::string_view where,
                 std::string_view path,
                 std::string_view value,
                 std::uint32_t rank,
                 std::uint32_t order) {
    Entry entry;
    entry.path = std::string{path};
    entry.value.value = std::string{value};
    entry.value.type_name = "text";
    entry.value.textual = true;
    entry.where = std::string{where};
    entry.rank = rank;
    entry.line = order;
    entry.key_line = order;
    return entry;
}

bool apply(Options& options, const Entry& entry, config::ErrorList& errors) {
    return config::apply_entry(config::core_settings(), config::core_sections(), options.node,
                               entry, errors)
           || config::apply_entry(bench_settings(), bench_sections(), options, entry, errors);
}

// Compared bit for bit: a knob left alone is exactly its default.
bool knobs_moved(const Options& o) {
    const Options d;
    const auto moved = [](double a, double b) {
        return std::bit_cast<std::uint64_t>(a) != std::bit_cast<std::uint64_t>(b);
    };
    return moved(o.place_share, d.place_share) || moved(o.cancel_share, d.cancel_share)
           || moved(o.aggressive, d.aggressive) || moved(o.trade_decay, d.trade_decay)
           || moved(o.skew, d.skew) || moved(o.at_best, d.at_best)
           || moved(o.hot_share, d.hot_share) || moved(o.depth_scale, d.depth_scale)
           || moved(o.own_stp, d.own_stp) || o.size_max != d.size_max || o.sweep != d.sweep;
}

std::vector<std::string> check(const Options& o) {
    std::vector<std::string> errors;
    const bool pipeline = o.layer == Layer::None && !o.matching_only;
    if (o.producers > 1 && (o.layer != Layer::None || o.scale || o.ramp || o.rate != 0)) {
        errors.emplace_back(
            "run.producers: above 1 is for throughput: run.rate 0 (--rate 0), and no run.layer, "
            "run.scale or run.ramp");
    }
    if (knobs_moved(o) && !o.venue) {
        errors.emplace_back("workload: the knobs shape the venue stream: give workload.venue "
                            "(--venue) or a profile");
    }
    if (o.market_data && (!pipeline || o.rate != 0)) {
        errors.emplace_back(
            "run.market_data: is for a throughput run of the pipeline: run.rate 0 (--rate 0)");
    }
    if (o.duration > 0 && o.rate == 0 && !o.tape) {
        errors.emplace_back(
            "run.duration: at a rate (run.rate); an unpaced long run plays a tape (tape.enabled)");
    }
    if (o.tape) {
        if (o.duration <= 0) {
            errors.emplace_back("tape.enabled: plays a long run: give run.duration");
        }
        if (!o.venue) {
            errors.emplace_back(
                "tape.enabled: a tape is a venue's stream: give workload.venue or a profile");
        }
        if (!pipeline || o.producers > 1) {
            errors.emplace_back("tape.enabled: is for the pipeline, one producer");
        }
        if (o.tape_commands == 0 && o.rate == 0) {
            errors.emplace_back("tape.commands: an unpaced run (run.rate 0) names its lap");
        }
        if (!o.timeline.empty()) {
            errors.emplace_back(
                "timeline: a tape's run has none: run.balances_every_s and run.snapshot_every_s");
        }
        if (o.node.core.matching.self_trade_prevention != core::SelfTradePrevention::OFF
            || o.node.core.matching.size_increase != core::SizeIncreasePolicy::LOSE_PRIORITY) {
            errors.emplace_back(
                "tape.enabled: a tape is generated against books of the core's defaults: "
                "core.self_trade_prevention OFF, core.size_increase LOSE_PRIORITY");
        }
    }
    if ((o.balances_every_s > 0 || o.snapshot_every_s > 0) && o.duration == 0) {
        errors.emplace_back(
            "run.balances_every_s, run.snapshot_every_s: are for a long run: give run.duration");
    }
    if (o.snapshot_every_s > 0 && o.node.journal_dir.empty()) {
        errors.emplace_back("run.snapshot_every_s: needs journal.dir (--journal-dir)");
    }
    if (o.recovery && o.node.journal_dir.empty()) {
        errors.emplace_back("run.recovery: needs journal.dir (--journal-dir)");
    }
    if (o.reference && o.layer == Layer::None) {
        errors.emplace_back("run.reference: is for run.layer BOOK or ALL (--book, --layers)");
    }
    if (o.core_latency && !o.matching_only) {
        errors.emplace_back("report.core_latency: is for run.matching_only (--matching-only)");
    }
    if (o.stages && (o.rate == 0 || !pipeline)) {
        errors.emplace_back(
            "report.stages: is for a paced run of the pipeline: give run.rate (--rate)");
    }
    if (o.venue && (o.layer == Layer::Book || o.scale)) {
        errors.emplace_back("workload.venue: spans a thousand symbols, so run.layer BOOK and "
                            "run.scale do not apply");
    }
    if (!o.timeline.empty() && !pipeline) {
        errors.emplace_back(
            "timeline: is for a long run of the pipeline: no run.layer or run.matching_only");
    }
    for (std::string& error :
         check_scenario(o.timeline, o.criteria,
                        RunShape{.duration_s = o.duration,
                                 .symbols = o.symbols,
                                 .users = o.users,
                                 .matching_shards = o.node.pipeline.matching_shards,
                                 .margin = o.margin,
                                 .replicating = o.replicating(),
                                 .snapshot_store = !o.node.journal_dir.empty()})) {
        errors.push_back(std::move(error));
    }
    // The node's rules apply only where the run builds the pipeline; a standby builds its own.
    if (pipeline && o.standby_of.empty()) {
        for (std::string& error : config::validate(o.node)) {
            errors.push_back(std::move(error));
        }
    }
    return errors;
}

constexpr std::string_view kHeading =
    "A benchmark run: a node's configuration, then the benchmark's own settings. A "
    "setting left out keeps the benchmark's default; the command line's flags and --set apply over "
    "the file.";

} // namespace

std::span<const Row<Options>> bench_settings() {
    return kRows;
}
std::span<const std::string_view> bench_sections() {
    return kSections;
}

ParsedOptions parse_options(std::span<const std::string_view> args) {
    ParsedOptions parsed;
    config::ErrorList errors;
    std::vector<Entry> line;
    std::string scenario;
    std::uint32_t order = 0;

    for (std::size_t i = 0; i < args.size(); ++i) {
        const std::string_view arg = args[i];
        if (arg == "--help" || arg == "-h") {
            parsed.usage = true;
            continue;
        }
        if (arg == "--print-config") {
            parsed.print = true;
            continue;
        }
        if (arg == "--settings-table") {
            parsed.table = true;
            continue;
        }
        if (arg == "--settings-json") {
            parsed.json = true;
            continue;
        }
        const auto alias = std::ranges::find(kAliases, arg, &Alias::flag);
        const bool takes_value = arg == "--scenario" || arg == "--set"
                                 || (alias != kAliases.end() && alias->fixed.empty());
        if (alias == kAliases.end() && !takes_value) {
            errors.add(2, ++order, 0, std::string{arg} + ": no such option");
            parsed.usage = true;
            continue;
        }
        if (takes_value && i + 1 == args.size()) {
            errors.add(2, ++order, 0, std::string{arg} + ": wants a value");
            continue;
        }
        if (arg == "--scenario") {
            if (!scenario.empty()) {
                errors.add(2, ++order, 0, "--scenario: given twice");
            }
            scenario = args[++i];
            continue;
        }
        if (arg == "--set") {
            Entry entry;
            std::string error;
            if (config::set_entry(args[++i], ++order, entry, error)) {
                line.push_back(std::move(entry));
            } else {
                errors.add(2, order, 0, error);
            }
            continue;
        }
        std::string_view value = alias->fixed;
        if (value.empty()) {
            value = args[++i];
            if (const auto word = std::ranges::find(alias->words, value, &Word::given);
                word != alias->words.end()) {
                value = word->setting;
            }
        }
        line.push_back(text_entry(arg, alias->path, value, 2, ++order));
        for (const std::string_view also : alias->also) {
            if (!also.empty()) {
                const std::size_t equals = also.find('=');
                line.push_back(
                    text_entry(arg, also.substr(0, equals), also.substr(equals + 1), 2, ++order));
            }
        }
    }

    std::vector<Entry> file;
    if (!scenario.empty()) {
        std::string text;
        std::string error;
        if (!config::read_file(scenario, text, error)) {
            errors.move_to(parsed.errors);
            parsed.errors.push_back(error);
            return parsed;
        }
        config::Document document = config::parse_document(text, scenario);
        if (!document.errors.empty()) {
            errors.move_to(parsed.errors);
            parsed.errors.insert(parsed.errors.end(), document.errors.begin(),
                                 document.errors.end());
            return parsed;
        }
        file = std::move(document.entries);
    }

    // The profile is read first, wherever it is given: its settings lie under everything else.
    Options scratch;
    config::ErrorList ignored;
    for (const std::vector<Entry>* entries : {&file, &line}) {
        for (const Entry& entry : *entries) {
            if (entry.path == "workload.profile") {
                static_cast<void>(apply(scratch, entry, ignored));
            }
        }
    }
    std::vector<Entry> preset;
    if (scratch.has_profile()) {
        std::uint32_t at = 0;
        for (const std::string_view setting : profile_settings(scratch.profile)) {
            const std::size_t equals = setting.find('=');
            preset.push_back(text_entry("profile " + scratch.profile, setting.substr(0, equals),
                                        setting.substr(equals + 1), 0, ++at));
        }
    }

    std::vector<const Entry*> rest;
    ScenarioTables tables;
    for (const std::vector<Entry>* entries : {&preset, &file, &line}) {
        for (const Entry& entry : *entries) {
            if (!apply(parsed.options, entry, errors) && !tables.take(entry, errors)) {
                rest.push_back(&entry);
            }
        }
    }
    parsed.options.scenario_file = scenario;
    parsed.options.timeline = tables.timeline();
    parsed.options.criteria = tables.criteria();
    config::unknown_sections(rest, errors);
    errors.move_to(parsed.errors);
    if (!parsed.errors.empty() || parsed.usage) {
        return parsed;
    }

    Options& o = parsed.options;
    if (o.node.pipeline.ring_buffer_size == 0) {
        o.node.pipeline.ring_buffer_size = core::PipelineConfig::default_ring_size(o.journaling());
    }
    // A venue's own defaults, unless the setting is given, even at its general default.
    const auto given = [&](std::string_view path) {
        return std::ranges::any_of(file, [&](const Entry& e) { return e.path == path; })
               || std::ranges::any_of(line, [&](const Entry& e) { return e.path == path; });
    };
    if (o.venue) {
        if (!given("workload.symbols")) {
            o.symbols = 1'000;
        }
        if (!given("workload.users")) {
            o.users = 100'000;
        }
    }
    parsed.errors = check(o);
    return parsed;
}

std::string print_options(const Options& options) {
    return config::print_rows(config::core_settings(), config::core_sections(), options.node,
                              kHeading)
           + "\n"
           + config::print_rows(
               bench_settings(), bench_sections(), options,
               "The benchmark's own settings; its flags name them (bench/README.md).")
           + print_scenario_tables(options.timeline, options.criteria);
}

std::vector<Flag> bench_flags() {
    std::vector<Flag> out;
    for (const Alias& alias : kAliases) {
        out.push_back(Flag{.flag = alias.flag, .path = alias.path, .fixed = alias.fixed});
    }
    return out;
}

std::string bench_settings_markdown() {
    return config::markdown_rows(bench_settings(), Options{}, false) + scenario_markdown();
}

std::string bench_settings_json() {
    const Options defaults;
    std::string out = "{\"settings\": [";
    const char* comma = "\n  ";
    for (const auto& row : config::core_settings()) {
        out += comma + json_row(row, "node", config::written(row, row.get(defaults.node)));
        comma = ",\n  ";
    }
    for (const Row<Options>& row : bench_settings()) {
        out += comma + json_row(row, "bench", config::written(row, row.get(defaults)));
    }
    return out + "\n],\n" + scenario_json() + "}\n";
}

WorkloadConfig workload_of(const Options& options) {
    WorkloadConfig workload;
    workload.margin = options.margin;
    workload.symbol_count = options.symbols;
    workload.users = options.users;
    workload.resting_orders = options.resting_orders;
    workload.venue = options.venue;
    workload.id_hash_key = options.node.core.matching.order_id_hash_key;
    workload.nop = options.nop;
    workload.venue_place_share = options.place_share;
    workload.venue_cancel_share = options.cancel_share;
    workload.venue_aggressive_share = options.aggressive;
    workload.venue_trade_decay = options.trade_decay;
    workload.venue_message_skew = options.skew;
    workload.venue_at_best = options.at_best;
    workload.venue_hot_share = options.hot_share;
    workload.venue_depth_scale = options.depth_scale;
    workload.venue_own_stp_share = options.own_stp;
    workload.venue_size_max = options.size_max;
    workload.venue_sweep_levels = static_cast<std::int32_t>(options.sweep);
    workload.venue_hold_depth = options.hold_depth;
    workload.funding_scale = options.funding > 0                                  ? options.funding
                             : options.profile == "W1" || options.profile == "W8" ? 1'000
                                                                                  : 1;
    return workload;
}

} // namespace oeme::bench
