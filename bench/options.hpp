// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "scenario.hpp"
#include "workload.hpp"

#include "oeme/config/node_config.hpp"
#include "oeme/config/table.hpp"
#include "oeme/core/node/standby.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::bench {

enum class Layer { None, Book, All };

struct Options {
    config::NodeConfig node = bench_node_defaults();

    std::string scenario_name;
    std::string scenario_about;
    std::string scenario_runner = "oeme_bench";
    std::vector<TimelineStep> timeline;
    std::vector<Criterion> criteria;
    std::string scenario_file;

    std::size_t messages = 1'000'000;
    std::size_t warmup_cycles = 4;
    std::size_t repeats = 5;
    std::int64_t rate = 1'000'000;
    std::int64_t duration = 0;
    std::size_t burst = 1;
    std::size_t producers = 1;
    std::size_t batch = 1;
    Layer layer = Layer::None;
    bool matching_only = false;
    bool ramp = false;
    bool scale = false;
    bool market_data = false;
    bool recovery = false;
    bool reference = false;
    std::int64_t probe_minutes = 0;
    std::int64_t balances_every_s = 0;
    std::int64_t snapshot_every_s = 0;
    std::int64_t snapshot_keep = 2;

    bool tape = false;
    std::string tape_dir = "bench-tapes";
    std::int64_t tape_commands = 0;
    double tape_standing = 0.5;
    std::int64_t tape_seed = 0x7A9E;
    std::int64_t tape_generators = 0;
    std::int64_t tape_decoders = 3;
    std::vector<int> tape_cpus;
    bool tape_memory = false;

    std::string profile = "NONE";
    bool venue = false;
    bool margin = false;
    bool nop = false;
    std::int32_t symbols = 1;
    std::int64_t users = 1'000;
    std::size_t resting_orders = 1'000;
    bool balance = true;
    double place_share = WorkloadConfig{}.venue_place_share;
    double cancel_share = WorkloadConfig{}.venue_cancel_share;
    double aggressive = WorkloadConfig{}.venue_aggressive_share;
    double trade_decay = WorkloadConfig{}.venue_trade_decay;
    double skew = WorkloadConfig{}.venue_message_skew;
    double at_best = WorkloadConfig{}.venue_at_best;
    double hot_share = WorkloadConfig{}.venue_hot_share;
    double depth_scale = WorkloadConfig{}.venue_depth_scale;
    double own_stp = WorkloadConfig{}.venue_own_stp_share;
    std::int64_t size_max = WorkloadConfig{}.venue_size_max;
    std::int64_t sweep = WorkloadConfig{}.venue_sweep_levels;
    bool hold_depth = WorkloadConfig{}.venue_hold_depth;
    std::int64_t funding = 0;

    std::string standby_of;
    core::StandbyReplica::Ack standby_ack = core::StandbyReplica::Ack::RECEIVED;
    std::string standby_journal;
    std::int64_t standby_queue_mb = -1;
    std::int64_t standby_snapshot_s = -1;
    std::int64_t standby_partition_mb = 0;

    std::int64_t busy_poll_us = 0;
    std::string dpdk_eal;
    std::uint16_t dpdk_port = 0;
    std::string dpdk_peer;

    std::string out_path;
    std::string json_path;
    bool positions = false;
    bool stages = false;
    bool core_latency = false;

    [[nodiscard]] bool has_profile() const noexcept { return profile != "NONE"; }
    [[nodiscard]] bool journaling() const noexcept { return node.pipeline.journaling_enabled; }
    [[nodiscard]] bool replicating() const noexcept { return node.pipeline.replication; }

    [[nodiscard]] static config::NodeConfig bench_node_defaults();
};

[[nodiscard]] std::span<const config::Row<Options>> bench_settings();
[[nodiscard]] std::span<const std::string_view> bench_sections();

struct ParsedOptions {
    Options options;
    std::vector<std::string> errors;
    bool print = false;
    bool table = false;
    bool json = false;
    bool usage = false;
};

[[nodiscard]] ParsedOptions parse_options(std::span<const std::string_view> args);

struct Flag {
    std::string_view flag;
    std::string_view path;
    std::string_view fixed;
};
[[nodiscard]] std::vector<Flag> bench_flags();

[[nodiscard]] std::string print_options(const Options& options);

[[nodiscard]] std::string bench_settings_markdown();

[[nodiscard]] std::string bench_settings_json();

/// The generator's settings; the benchmark and oeme-load must drive the same stream.
[[nodiscard]] WorkloadConfig workload_of(const Options& options);

} // namespace oeme::bench
