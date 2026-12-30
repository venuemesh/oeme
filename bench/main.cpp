// SPDX-License-Identifier: Apache-2.0

// Paced runs avoid coordinated omission: a message's latency runs from the time it was due to be
// sent, so a stall inflates every message behind it.

#include <malloc.h>
#include <sys/resource.h>

#include "counters.hpp"
#include "report.hpp"
#include "tape.hpp"
#include "options.hpp"
#include "workload.hpp"

#include "oeme/core/api/money_check.hpp"
#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/model/core_command.hpp"
#include "oeme/core/common/latency_histogram.hpp"
#include "oeme/core/marketdata/market_data_engine.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/common/platform.hpp"
#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/node/jitter_monitor.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/node/metrics_server.hpp"
#include "oeme/core/node/standby.hpp"
#if OEME_BENCH_DPDK
#include "oeme/dpdk/dpdk_frame_port.hpp"
#endif

#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <filesystem>
#include <condition_variable>
#include <limits>
#include <deque>
#include <fstream>
#include <mutex>
#include <utility>
#include <iomanip>
#include <iostream>
#include <thread>
#include <string>
#include <string_view>
#include <vector>

#include <pthread.h>
#include <sched.h>

namespace {

using oeme::bench::WorkloadConfig;
using oeme::core::CommandResultCode;
using oeme::core::CoreWaitStrategy;
using oeme::core::ExchangeCoreConfig;
using oeme::core::LatencyHistogram;
using oeme::core::OrderCommand;
using oeme::core::OrderCommandType;
using oeme::core::PipelineConfig;
using oeme::core::PipelinedExchangeCore;

using Clock = std::chrono::steady_clock;

[[nodiscard]] std::int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
        .count();
}

using oeme::bench::Layer;
using oeme::bench::Options;

oeme::bench::Report& report() {
    static oeme::bench::Report one;
    return one;
}

oeme::core::JitterMonitor*& jitter() {
    static oeme::core::JitterMonitor* one = nullptr;
    return one;
}

struct Spread {
    double median = 0.0;
    double low = 0.0;
    double high = 0.0;
};

[[nodiscard]] Spread spread_of(std::vector<double> values) {
    std::ranges::sort(values);
    if (values.empty()) {
        return {};
    }
    return Spread{
        .median = values[values.size() / 2], .low = values.front(), .high = values.back()};
}

void record_latency(const LatencyHistogram& histogram) {
    const auto us = [](std::int64_t nanos) { return static_cast<double>(nanos) / 1'000.0; };
    oeme::bench::Report& r = report();
    r.measure("latency_p50_us", us(histogram.percentile(0.50)));
    r.measure("latency_p99_us", us(histogram.percentile(0.99)));
    r.measure("latency_p999_us", us(histogram.percentile(0.999)));
    r.measure("latency_p9999_us", us(histogram.percentile(0.9999)));
    r.measure("latency_worst_us", us(histogram.max()));
}

void record_throughput(const Spread& rate) {
    report().measure("throughput_mps", rate.median);
    report().measure("throughput_low_mps", rate.low);
    report().measure("throughput_high_mps", rate.high);
}

void usage() {
    std::cout
        << "usage: oeme_bench [--scenario FILE] [options]\n"
        << "  --scenario FILE  a run's settings from a file: the node's sections and the "
           "benchmark's\n"
        << "                   [scenario], [run], [workload], [standby], [link], [report],\n"
        << "                   [[timeline]] and [[criteria]] (bench/settings.md)\n"
        << "  --set S=V        set one setting, e.g. --set pipeline.matching_shards=4; each "
           "option\n"
        << "                   below names one, and they apply over the file in their order\n"
        << "  --print-config   print the effective settings as a scenario file, and run nothing\n"
        << "  --settings-table print the benchmark's own settings as a Markdown table "
           "(bench/settings.md)\n"
        << "  --settings-json  print every setting a scenario may give, and the measures, as JSON\n"
        << "                   (the scenario console, tools/console)\n"
        << "  --symbols N     symbols (default 1; 1000 with --venue)\n"
        << "  --users N        accounts (default 1000; 100000 with --venue)\n"
        << "  --resting N      resting orders each book is held at (default 1000)\n"
        << "  --repeat N       measured runs, the median and range reported (default 5)\n"
        << "  --scale          walk the shard shapes\n"
        << "  --messages N     messages per measured run (default 1000000)\n"
        << "  --warmup N       warm-up cycles before measuring (default 4)\n"
        << "  --ring N         ring buffer size, a power of two (default 16384, 65536 with the "
           "journal)\n"
        << "  --group N        commands per group (default: the core's own, 4096)\n"
        << "  --group-idle-ns N  end a group after N ns without a command (default 10000; 0: on "
           "catching up)\n"
        << "  --no-risk-ahead    settle each group at the next one's start rather than R1 "
           "answering ahead\n"
        << "  --matching N     matching shards (default 1)\n"
        << "  --risk N         risk shards (default 1)\n"
        << "  --rate N         paced rate in messages/second, 0 to skip (default 1000000)\n"
        << "  --journal        run with journaling on\n"
        << "  --journal-dir D  journal to files in D, each block fsync'd (implies --journal)\n"
        << "  --group-commit   a thread of its own writes and syncs the journal, a group of blocks "
           "at a time (default)\n"
        << "  --no-group-commit  the journal stage writes and syncs each batch itself\n"
        << "  --flush-cpu C    pin that thread to CPU C\n"
        << "  --sync-cpu C     pin the thread that syncs what it wrote to CPU C\n"
        << "  --linger-us U    with compressors, a block waits up to U us for others to share its "
           "frame (default 50)\n"
        << "  --positions      sample each stage's position during the throughput runs and report "
           "its lag\n"
        << "  --compressors N  with group commit, N threads compress the journal's blocks (default "
           "3; 0: the stage does)\n"
        << "  --compress-cpus L  their CPUs, one each, e.g. 2-4\n"
        << "  --replicate P    replicate to a standby that connects to port P (implies --journal)\n"
        << "  --replica-cpu C  pin the replicator to CPU C\n"
        << "  --standby-loss wait|degrade  a standby away: the pipeline waits, or answers go on "
           "the local disk (default)\n"
        << "  --standby-timeout-ms T  how long a standby may be away before that (default 1000)\n"
        << "  --probe-minutes M  with --duration and --replicate, compare states every M minutes\n"
        << "  --standby H:P    be the standby of the primary at H:P (the same workload options)\n"
        << "  --standby-ack A  received (default), written or durable\n"
        << "  --standby-journal D  the standby's journal to files in D\n"
        << "  --standby-queue-mb M  the standby holds at most M MB in each queue (default 1024)\n"
        << "  --standby-snapshot-s S  with --standby-journal, a snapshot every S seconds (default "
           "300, 0: none);\n"
        << "                   a standby started over the same folder comes back from it and its "
           "journal\n"
        << "  --standby-partition-mb M  the standby's journal rolls to a new file every M MB\n"
        << "  --busy-poll-us U the replication link's sockets busy-poll U us (SO_BUSY_POLL), "
           "either end\n"
        << "  --dpdk \"ARGS\"    the replication link over DPDK, either end: the EAL's arguments,\n"
        << "                   say \"-l 4 -a 0000:03:00.0 --in-memory --no-telemetry\"; with "
           "--dpdk-peer MAC\n"
        << "                   (the other host's port) and --dpdk-port N (default 0)\n"
        << "  --duration S     one paced run of S seconds at --rate, reported a minute at a time\n"
        << "  --pin <cpus>     pin each stage and the producer, e.g. 4-9 \n"
        << "  --ramp           walk the rate ramp instead of measuring at one rate\n"
        << "  --margin         a futures symbol, through the margin risk path\n"
        << "  --venue          a real venue's shape: 1000 symbols, 100000 accounts\n"
        << "  --no-balance     leave the venue's symbols in the shards their bits name\n"
        << "                   unless given, Zipf activity, market makers, near-best orders\n"
        << "  --id-hash-key K  the key of the books' order-id hashes, default 1; 0 draws one at "
           "each start\n"
        << "  --metrics-port P serve the running core's metrics on P, GET /metrics and /healthz\n"
        << "  --jitter-cpu C   a jitter thread on CPU C counts the host's pauses; -1 any CPU\n"
        << "  --stage-busy     every stage times its work, for oeme_stage_busy_seconds_total\n"
        << "  --latency-sample S  one command in 2^S has its time in the core recorded (default 6; "
           "-1 none)\n"
        << "  --nop            NOP commands only: what handing a slot through the pipeline costs\n"
        << "  --producers N    N threads submit at once, the stream split by user (with --rate 0)\n"
        << "  --batch N        each producer submits N commands at a time (with --rate 0)\n"
        << "  --wait busy|yield|block  how a stage waits; per-stage counters need block\n"
        << "  --layers         measure each layer of the core alone, on one thread\n"
        << "  --matching-only  the matching shards alone, each on a thread, no risk and no\n"
        << "                   grouping (--matching N shards, --pin one CPU each)\n"
        << "  --book           measure only the order book, on one thread\n"
        << "\n  Workloads (each a venue stream; the knobs below override a profile):\n"
        << "  --profile W      W1 new only, W2 cancel heavy, W3 mixed (the venue), W4 matching\n"
        << "                   heavy, W5 sweeps, W6 hot instrument, W7 many instruments,\n"
        << "                   W8 large book (~10M resting), W9 burst, W10 long run (an hour)\n"
        << "  --place-share F  of the messages that do not take: places (default 0.38)\n"
        << "  --cancel-share F ... and cancels (default 0.31); the rest are moves\n"
        << "  --aggressive F   share of the busiest symbol's messages that take (default 0.04)\n"
        << "  --trade-decay F  how that share falls with a symbol's rank (default 0.3)\n"
        << "  --skew F         Zipf exponent of messages by symbol rank, 0 uniform (default 0.8)\n"
        << "  --at-best F      share of passive orders at the best price (default 0.35)\n"
        << "  --hot-share F    share of all messages to the busiest symbol (default: Zipf's)\n"
        << "  --depth-scale F  every book's depth times F (default 1)\n"
        << "  --own-stp F      share of placements with a self-trade prevention of their own "
           "(default 0)\n"
        << "  --size-max N     lots an order is, 1 to N (default 4)\n"
        << "  --sweep N        an order that takes sweeps the first N levels (default 0)\n"
        << "  --burst N        paced runs send N messages at once, every N intervals\n"
        << "\n  Measures:\n"
        << "  --core-latency   with --matching-only: each command's time in the core, by TSC\n"
        << "  --stages         with --rate: the first run's latency split stage by stage, wait and "
           "held\n"
        << "  --reference      with --book or --layers: the naive book, the reference "
           "implementation\n"
        << "  --market-data    run the market data engine on the results stage\n"
        << "  --recovery       with --journal-dir: time a snapshot after the warm-up and a\n"
        << "                   recovery from it and the journal after the measured runs\n"
        << "  --out FILE       the result in full: description, every run, every histogram\n"
        << "  --report FILE    the JSON report: measures, the timeline, the criteria's verdicts; a "
           "long\n"
        << "                   run's minutes beside it, FILE.minutes.jsonl\n";
}

// The producer spins on the clock, so sharing a core with a stage would delay both.
[[nodiscard]] bool pin_this_thread(int cpu) {
    cpu_set_t wanted;
    CPU_ZERO(&wanted);
    CPU_SET(static_cast<std::size_t>(cpu), &wanted);
    return ::pthread_setaffinity_np(::pthread_self(), sizeof(wanted), &wanted) == 0;
}

[[nodiscard]] const std::optional<cpu_set_t>& startup_cpus() {
    static const std::optional<cpu_set_t> cpus = []() -> std::optional<cpu_set_t> {
        cpu_set_t allowed;
        CPU_ZERO(&allowed);
        if (::sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
            return std::nullopt;
        }
        return allowed;
    }();
    return cpus;
}

// The core checks its stages' CPUs against the starting thread's affinity, so a still-pinned
// producer would make the next core refuse every stage.
void release_producer() {
    const std::optional<cpu_set_t>& cpus = startup_cpus();
    if (cpus.has_value()) {
        static_cast<void>(
            ::pthread_setaffinity_np(::pthread_self(), sizeof(cpus.value()), &cpus.value()));
    }
}

// With the ring full, the limiting stage is the one that falls behind the stage before it.
class PositionSampler {
public:
    explicit PositionSampler(const oeme::core::PipelinedExchangeCore& core) : core_{core} {}
    ~PositionSampler() { stop(); }
    PositionSampler(const PositionSampler&) = delete;
    PositionSampler& operator=(const PositionSampler&) = delete;

    void start() {
        stop_.store(false);
        thread_ = std::thread{[this] { run(); }};
    }
    void stop() {
        if (thread_.joinable()) {
            stop_.store(true);
            thread_.join();
        }
    }

    void report(std::ostream& out, std::size_t ring) const {
        if (samples_ == 0) {
            return;
        }
        out << "  positions    mean lag behind the producer's claim, in commands (ring " << ring
            << ", " << samples_ << " samples):\n";
        for (std::size_t i = 0; i < names_.size(); ++i) {
            out << "    " << std::left << std::setw(12) << names_[i] << std::right << std::setw(10)
                << std::fixed << std::setprecision(0) << sums_[i] / static_cast<double>(samples_)
                << "  (" << std::setprecision(1)
                << 100.0 * sums_[i] / static_cast<double>(samples_) / static_cast<double>(ring)
                << "% of the ring)\n";
        }
    }

private:
    void run() {
        static_cast<void>(pin_this_thread(0));
        while (!stop_.load()) {
            const auto p = core_.stage_positions();
            std::vector<std::pair<std::string, std::int64_t>> now;
            now.emplace_back("grouping", p.grouping);
            for (std::size_t i = 0; i < p.risk.size(); ++i) {
                now.emplace_back("risk" + std::to_string(i) + " R1", p.risk[i]);
            }
            if (p.journal != -2) {
                now.emplace_back("journal", p.journal);
                now.emplace_back("durable", p.durable);
            }
            for (std::size_t i = 0; i < p.matching.size(); ++i) {
                now.emplace_back("match" + std::to_string(i), p.matching[i]);
            }
            for (std::size_t i = 0; i < p.settle.size(); ++i) {
                now.emplace_back("risk" + std::to_string(i) + " R2", p.settle[i]);
            }
            now.emplace_back("results", p.results);
            if (names_.empty()) {
                for (const auto& [name, position] : now) {
                    static_cast<void>(position);
                    names_.push_back(name);
                    sums_.push_back(0.0);
                }
            }
            for (std::size_t i = 0; i < now.size() && i < sums_.size(); ++i) {
                sums_[i] += static_cast<double>(p.claimed - now[i].second);
            }
            ++samples_;
            std::this_thread::sleep_for(std::chrono::microseconds{20});
        }
    }

    const oeme::core::PipelinedExchangeCore& core_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
    std::vector<std::string> names_;
    std::vector<double> sums_;
    std::uint64_t samples_ = 0;
};

[[nodiscard]] bool pin_producer(const Options& options) {
    if (options.node.pipeline.pinned_cpus.empty()) {
        return true;
    }
    const PipelineConfig shape{.matching_shards = options.node.pipeline.matching_shards,
                               .risk_shards = options.node.pipeline.risk_shards,
                               .journaling_enabled = options.journaling()};
    const std::size_t stages = PipelinedExchangeCore::stage_thread_count(shape);
    if (options.node.pipeline.pinned_cpus.size() <= stages) {
        return true;
    }
    const int cpu = options.node.pipeline.pinned_cpus[stages];
    if (pin_this_thread(cpu)) {
        return true;
    }
    std::cerr << "could not pin the producer to CPU " << cpu << "\n";
    return false;
}

// The producers take the CPUs after the stages', the first being the main thread's.
[[nodiscard]] std::optional<int> producer_cpu(const Options& options, std::size_t index) {
    if (options.node.pipeline.pinned_cpus.empty()) {
        return std::nullopt;
    }
    const PipelineConfig shape{.matching_shards = options.node.pipeline.matching_shards,
                               .risk_shards = options.node.pipeline.risk_shards,
                               .journaling_enabled = options.journaling()};
    const std::size_t at = PipelinedExchangeCore::stage_thread_count(shape) + index;
    if (at >= options.node.pipeline.pinned_cpus.size()) {
        return std::nullopt;
    }
    return options.node.pipeline.pinned_cpus[at];
}

// The stages take the first CPUs on the list, in the order the core creates its threads.
[[nodiscard]] std::vector<int> stage_cpus(const Options& options) {
    if (options.node.pipeline.pinned_cpus.empty()) {
        return {};
    }
    const PipelineConfig shape{.matching_shards = options.node.pipeline.matching_shards,
                               .risk_shards = options.node.pipeline.risk_shards,
                               .journaling_enabled = options.journaling()};
    const std::size_t stages = PipelinedExchangeCore::stage_thread_count(shape);
    if (options.node.pipeline.pinned_cpus.size() < stages) {
        return options.node.pipeline.pinned_cpus; // too few; the core refuses and says so
    }
    return {options.node.pipeline.pinned_cpus.begin(),
            options.node.pipeline.pinned_cpus.begin() + static_cast<std::ptrdiff_t>(stages)};
}

oeme::core::FrameHub* frame_hub(const Options& options) {
    static std::unique_ptr<oeme::core::FrameHub> hub;
    if (hub != nullptr || options.dpdk_eal.empty()) {
        return hub.get();
    }
#if OEME_BENCH_DPDK
    oeme::dpdk::DpdkPortConfig config;
    std::istringstream words{options.dpdk_eal};
    for (std::string word; words >> word;) {
        config.eal.push_back(word);
    }
    config.port = options.dpdk_port;
    const std::optional<oeme::dpdk::Mac> peer = oeme::dpdk::parse_mac(options.dpdk_peer);
    if (!peer.has_value()) {
        std::cerr << "--dpdk wants --dpdk-peer aa:bb:cc:dd:ee:ff\n";
        std::exit(2);
    }
    config.peer = *peer;
    try {
        hub = std::make_unique<oeme::core::FrameHub>(oeme::dpdk::open_dpdk_port(config));
    } catch (const std::exception& e) {
        std::cerr << e.what() << "\n";
        std::exit(1);
    }
    std::cout << "  replication link: DPDK port " << options.dpdk_port << " to "
              << options.dpdk_peer << ", the frame protocol" << std::endl;
    return hub.get();
#else
    std::cerr << "--dpdk: this oeme_bench was built without DPDK (OEME_DPDK=ON)\n";
    std::exit(2);
#endif
}

// A core is unset under the lock before it is destroyed, and the endpoint renders under the same
// lock, so it never reads a dying core.
struct ServedCore {
    std::mutex mutex;
    PipelinedExchangeCore* core = nullptr;
};

ServedCore& served_core() {
    static ServedCore served;
    return served;
}

struct UnserveAndDelete {
    void operator()(PipelinedExchangeCore* core) const {
        {
            const std::lock_guard lock{served_core().mutex};
            if (served_core().core == core) {
                served_core().core = nullptr;
            }
        }
        delete core;
    }
};

using CoreHandle = std::unique_ptr<PipelinedExchangeCore, UnserveAndDelete>;

// One store for the process, so successive cores append to the same journal rather than collide.
oeme::core::FileSnapshotStorage* bench_storage(const Options& options) {
    static std::unique_ptr<oeme::core::FileSnapshotStorage> storage;
    if (storage == nullptr && !options.node.journal_dir.empty()) {
        storage =
            std::make_unique<oeme::core::FileSnapshotStorage>(options.node.journal_dir, "bench");
    }
    return storage.get();
}

[[nodiscard]] CoreHandle make_core(const Options& options, const WorkloadConfig& workload) {
    release_producer();
    PipelineConfig pipeline = options.node.pipeline;
    pipeline.pinned_cpus = stage_cpus(options);
    CoreHandle core{new PipelinedExchangeCore(
        oeme::bench::core_config_for(workload, options.node.core), pipeline)};
    {
        const std::lock_guard lock{served_core().mutex};
        served_core().core = core.get();
    }
    if (oeme::core::FileSnapshotStorage* storage = bench_storage(options); storage != nullptr) {
        core->set_storage(*storage);
    }
    if (options.replicating()) {
        // One endpoint for the process: each successive core takes the standby's next connection.
        static std::unique_ptr<oeme::core::ReplicationEndpoint> endpoint;
        if (endpoint == nullptr) {
            if (oeme::core::FrameHub* hub = frame_hub(options); hub != nullptr) {
                endpoint = hub->listen();
            } else {
                auto tcp = std::make_unique<oeme::core::TcpEndpoint>(
                    options.node.replication_port, options.node.replication_address,
                    oeme::core::TcpTuning{.busy_poll =
                                              std::chrono::microseconds{options.busy_poll_us}});
                std::cout << "  replication link: TCP port " << tcp->port() << "\n";
                endpoint = std::move(tcp);
            }
            std::cout << "  replicating: a standby connects"
                      << (options.node.pipeline.replica_on_loss
                                  == oeme::core::Replicator::Config::OnLoss::WAIT
                              ? "; nothing is answered until it does\n"
                              : "; without one, answers wait for the local disk\n");
            if (options.busy_poll_us > 0) {
                std::cout << "  replication link: busy poll " << options.busy_poll_us
                          << " us asked\n";
            }
        }
        core->set_replication(*endpoint);
    }
    for (const auto& spec : oeme::bench::symbols_of(workload)) {
        if (core->add_symbol(spec) != CommandResultCode::SUCCESS) {
            std::cerr << "could not register symbol " << spec.symbol_id << "\n";
            return nullptr;
        }
    }
    if (false) {
        std::cerr << "could not register the symbol\n";
        return nullptr;
    }
    return core;
}

std::int64_t submit_each(PipelinedExchangeCore& core,
                         std::span<const OrderCommand> stream,
                         std::size_t batch) {
    std::int64_t last = -1;
    if (batch > 1) {
        for (std::size_t at = 0; at < stream.size(); at += batch) {
            last = core.submit_service(stream.subspan(at, std::min(batch, stream.size() - at)));
        }
        return last;
    }
    for (const OrderCommand& cmd : stream) {
        last = core.submit_service(cmd);
    }
    return last;
}

void submit_all(PipelinedExchangeCore& core,
                std::span<const OrderCommand> stream,
                std::size_t batch = 1) {
    const std::int64_t last = submit_each(core, stream, batch);
    if (last >= 0) {
        static_cast<void>(core.await(last));
    }
}

// The core must be running with nothing being fed.
std::optional<bool> probe_standby(PipelinedExchangeCore& core, double& milliseconds) {
    const auto began = Clock::now();
    const std::optional<bool> agreed = core.probe_replica(std::chrono::seconds{60});
    milliseconds = std::chrono::duration<double, std::milli>(Clock::now() - began).count();
    return agreed;
}

void report_frame_hub(const Options& options) {
    oeme::core::FrameHub* hub = options.dpdk_eal.empty() ? nullptr : frame_hub(options);
    if (hub == nullptr) {
        return;
    }
    const oeme::core::FrameHub::Counters c = hub->counters();
    std::cout << "  frame link   " << c.frames_sent << " frames sent, " << c.frames_received
              << " received, " << c.segments_resent << " segments sent again in " << c.go_backs
              << " go-back(s), " << c.bare_acks << " bare acknowledgements, " << c.refused
              << " refused by the port, " << c.resets_sent << "/" << c.resets_received
              << " resets sent/received\n";
}

void report_replication(PipelinedExchangeCore& core, bool probe) {
    const oeme::core::Replicator* replicator = core.replicator();
    if (replicator == nullptr) {
        return;
    }
    if (probe && !replicator->connected()) {
        std::cout << "  standby      none connected"
                  << (replicator->degraded() ? " (went on without it)" : "") << "; no comparison\n";
    } else if (probe) {
        double ms = 0.0;
        const std::optional<bool> agreed = probe_standby(core, ms);
        std::cout << "  standby      the state hash "
                  << (!agreed.has_value() ? "NOT ANSWERED"
                      : *agreed           ? "agrees"
                                          : "DISAGREES")
                  << " (" << std::fixed << std::setprecision(1) << ms << " ms)\n";
    }
    const oeme::core::Replicator::Counters c = replicator->counters();
    std::cout << "  replication  " << c.messages << " frames, " << std::fixed
              << std::setprecision(0) << static_cast<double>(c.bytes) / 1048576.0 << " MiB, "
              << c.acks << " acks (" << std::setprecision(1)
              << (c.acks == 0 ? 0.0 : static_cast<double>(c.messages) / static_cast<double>(c.acks))
              << " frames an ack), " << c.resent << " sent as a standby connected, "
              << c.connections << " connection(s), " << c.stalls << " stalls on the retained copy, "
              << c.degradations << " time(s) without the standby, " << c.evicted
              << " retained messages let go unacknowledged\n";
    if (c.ack_samples > 0) {
        std::cout << "  acknowledged " << std::setprecision(1)
                  << static_cast<double>(c.ack_nanos) / static_cast<double>(c.ack_samples) / 1000.0
                  << " us after the send on average (" << c.ack_samples
                  << " frames timed), at most " << static_cast<double>(c.ack_max_nanos) / 1000.0
                  << " us\n";
    }
}

// A session the primary sends nothing (it refused the standby, as a new run does) empties the
// folder, so the next starts from nothing.
void run_standby(const Options& options, const WorkloadConfig& workload) {
    using oeme::core::StandbyReplica;
    const std::size_t colon = options.standby_of.rfind(':');
    if (colon == std::string::npos) {
        std::cerr << "--standby wants host:port\n";
        return;
    }
    const std::string host = options.standby_of.substr(0, colon);
    const auto port = static_cast<std::uint16_t>(std::stoi(options.standby_of.substr(colon + 1)));
    const char* ack = options.standby_ack == StandbyReplica::Ack::RECEIVED  ? "received"
                      : options.standby_ack == StandbyReplica::Ack::WRITTEN ? "written"
                                                                            : "durable";
    std::cout << "  standby of " << host << ":" << port << ", acknowledging when " << ack
              << ", journal "
              << (options.standby_journal.empty() ? "none" : options.standby_journal) << "\n";

    bool start_over = false;
    for (int session = 1;; ++session) {
        auto core = std::make_unique<PipelinedExchangeCore>(
            oeme::bench::core_config_for(workload, options.node.core),
            PipelineConfig{.ring_buffer_size = 1'024,
                           .matching_shards = options.node.pipeline.matching_shards,
                           .risk_shards = options.node.pipeline.risk_shards});
        for (const auto& spec : oeme::bench::symbols_of(workload)) {
            if (core->add_symbol(spec) != CommandResultCode::SUCCESS) {
                std::cerr << "could not register symbol " << spec.symbol_id << "\n";
                return;
            }
        }
        std::unique_ptr<oeme::core::FileSnapshotStorage> journal;
        std::int64_t held = -1;
        if (!options.standby_journal.empty()) {
            if (start_over) {
                std::error_code ec;
                for (const auto& entry :
                     std::filesystem::directory_iterator{options.standby_journal, ec}) {
                    if (entry.path().filename().string().starts_with("standby")) {
                        std::filesystem::remove(entry.path(), ec);
                    }
                }
                start_over = false;
            }
            journal = std::make_unique<oeme::core::FileSnapshotStorage>(options.standby_journal,
                                                                        "standby");
            if (options.standby_partition_mb > 0) {
                journal->set_max_journal_file_size(
                    static_cast<std::size_t>(options.standby_partition_mb) << 20);
            }
            const auto restoring = Clock::now();
            const std::optional<std::int64_t> restored =
                StandbyReplica::restore(*core, *journal, 0);
            if (!restored.has_value()) {
                std::cerr << "the standby's folder holds nothing it can start from\n";
                return;
            }
            held = *restored;
            if (held >= 0) {
                std::cout << "  restored to " << held << " from "
                          << journal->snapshot_ids(oeme::core::SnapshotModule::DESCRIPTOR, 0).size()
                          << " snapshot(s) and the journal, in " << std::fixed
                          << std::setprecision(2)
                          << std::chrono::duration<double>(Clock::now() - restoring).count() << " s"
                          << std::endl;
            }
            if (!journal->start_journal(0)) {
                std::cerr << "could not start the standby's journal\n";
                return;
            }
        }

        std::unique_ptr<oeme::core::ReplicationLink> link;
        const auto give_up = Clock::now() + std::chrono::seconds{session == 1 ? 600 : 60};
        while (link == nullptr && Clock::now() < give_up) {
            if (oeme::core::FrameHub* hub = frame_hub(options); hub != nullptr) {
                link = hub->connect(std::chrono::seconds{1});
            } else {
                link = oeme::core::tcp_connect(
                    host, port, std::chrono::milliseconds{0},
                    oeme::core::TcpTuning{.busy_poll =
                                              std::chrono::microseconds{options.busy_poll_us}});
            }
            if (link == nullptr) {
                std::this_thread::sleep_for(std::chrono::milliseconds{200});
            }
        }
        if (link == nullptr) {
            std::cout << "  no primary to follow; done\n";
            return;
        }
        if (options.busy_poll_us > 0) {
            std::cout << "  replication link: busy poll " << link->busy_poll().count()
                      << " us in force\n";
        }

        StandbyReplica::Config standby_config{.ack = options.standby_ack};
        if (options.standby_queue_mb >= 0) {
            standby_config.queue_bytes =
                static_cast<std::size_t>(options.standby_queue_mb) * 1'000'000U;
        }
        if (options.standby_snapshot_s >= 0) {
            standby_config.snapshot_every = std::chrono::seconds{options.standby_snapshot_s};
        }
        StandbyReplica standby{*core, journal.get(), standby_config, held};
        standby.start(std::move(link));
        std::cout << "\n  session " << session
                  << "\n      s    received     applied     written   unapplied  unwritten  "
                     "frames/s    MB/s  held MB  waits"
                  << std::endl;
        const auto began = Clock::now();
        std::uint64_t frames_before = 0;
        std::uint64_t bytes_before = 0;
        for (int tick = 1; !standby.disconnected() && !standby.failed(); ++tick) {
            std::this_thread::sleep_until(began + std::chrono::seconds{tick});
            if (tick % 10 != 0) {
                continue;
            }
            const StandbyReplica::Counters c = standby.counters();
            std::cout << std::setw(7) << tick << std::setw(12) << standby.received()
                      << std::setw(12) << standby.applied() << std::setw(12) << standby.written()
                      << std::setw(12) << c.queued << std::setw(11) << c.unwritten << std::setw(10)
                      << (c.frames - frames_before) / 10 << std::setw(8) << std::fixed
                      << std::setprecision(1)
                      << static_cast<double>(c.bytes - bytes_before) / 10.0 / 1'000'000.0
                      << std::setw(9)
                      << static_cast<double>(std::max(c.queued_bytes, c.unwritten_bytes))
                             / 1'000'000.0
                      << std::setw(7) << c.held_back << std::endl;
            frames_before = c.frames;
            bytes_before = c.bytes;
        }
        standby.stop();
        const StandbyReplica::Counters c = standby.counters();
        std::cout << "  session " << session << ": " << c.frames << " frames, " << std::fixed
                  << std::setprecision(0) << static_cast<double>(c.bytes) / 1048576.0 << " MiB, "
                  << c.acks << " acks, " << c.syncs << " syncs, up to " << standby.applied()
                  << "; probes agreed " << c.probes_matched << ", disagreed " << c.probes_mismatched
                  << "; " << c.snapshots << " snapshots, "
                  << (c.snapshots == 0 ? 0.0
                                       : static_cast<double>(c.snapshot_nanos)
                                             / static_cast<double>(c.snapshots) / 1e6)
                  << " ms each, the last at " << c.last_snapshot << std::endl;
        report_frame_hub(options);
        start_over = c.frames == 0;
        if (standby.failed()) {
            std::cout << "  FAILED: " << standby.failure() << std::endl;
            return;
        }
    }
}

// A fast but wrong core prints the same numbers as a fast one, so the balance identity must close.
[[nodiscard]] bool valid(PipelinedExchangeCore& core) {
    const auto balances = core.total_balance_report();
    if (!balances.has_value()) {
        std::cerr << "the balance report could not be taken\n";
        return false;
    }
    if (!balances->identity_holds()) {
        std::cerr
            << "the balance identity does not hold: the run is not measuring a correct core\n";
        return false;
    }
    return !core.failed();
}

// One stream is cut into chunks: a fresh stream per repeat would grow the book past its cap.
template <typename Prepare, typename Process, typename Recycle>
Spread measure_layer(const Options& options,
                     const WorkloadConfig& workload,
                     Prepare prepare,
                     Process process,
                     Recycle recycle,
                     double& accepted_fraction,
                     oeme::bench::Counters::Reading& counted) {
    const std::size_t chunks = options.warmup_cycles + options.repeats;
    oeme::bench::StreamSource source{workload};
    std::vector<OrderCommand> stream = source.take(0xBEE, options.messages * chunks, 1);
    prepare(stream);

    std::vector<double> per_op;
    per_op.reserve(options.repeats);
    std::size_t accepted = 0;
    std::size_t counted_results = 0;

    for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
        const std::span<OrderCommand> commands{stream.data() + chunk * options.messages,
                                               options.messages};

        static const oeme::bench::Counters counters;
        counters.start();
        const auto started = Clock::now();
        for (OrderCommand& cmd : commands) {
            process(cmd);
        }
        const auto finished = Clock::now();
        counters.stop();

        // Rejecting everything is fast, so the accepted share is reported beside the cost.
        const bool measured = chunk >= options.warmup_cycles;
        for (OrderCommand& cmd : commands) {
            recycle(cmd); // first: it brings the outcome back from the core's copy
            if (measured) {
                if (oeme::core::is_success_like(cmd.result_code)) {
                    ++accepted;
                }
                ++counted_results;
            }
        }

        if (measured) {
            const double nanos =
                std::chrono::duration<double, std::nano>(finished - started).count();
            per_op.push_back(nanos / static_cast<double>(commands.size()));

            const oeme::bench::Counters::Reading reading = counters.read();
            counted.cycles += reading.cycles;
            counted.instructions += reading.instructions;
            counted.cache_misses += reading.cache_misses;
            counted.branch_misses += reading.branch_misses;
        }
    }

    accepted_fraction = counted_results == 0
                            ? 0.0
                            : static_cast<double>(accepted) / static_cast<double>(counted_results);
    return spread_of(per_op);
}

struct LayerResult {
    Spread cost;
    double accepted = 0.0;
    oeme::bench::Counters::Reading counted;
    std::size_t commands = 0;
};

// Without risk's valid-for-matching mark, the book silently places nothing.
void clear_for_matching(std::span<OrderCommand> stream) {
    for (OrderCommand& cmd : stream) {
        if (cmd.command == oeme::core::OrderCommandType::PLACE_ORDER) {
            cmd.result_code = oeme::core::CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
    }
}

// Loaded before timing, so no copy is timed.
struct CoreStream {
    std::unique_ptr<oeme::core::CommandArena> arena;
    const OrderCommand* base = nullptr;

    void load(std::span<OrderCommand> stream) {
        clear_for_matching(stream);
        arena = std::make_unique<oeme::core::CommandArena>(stream.size());
        base = stream.data();
        for (std::size_t i = 0; i < stream.size(); ++i) {
            oeme::core::load_command((*arena)[i], stream[i]);
        }
    }
    oeme::core::CoreCommand& of(const OrderCommand& cmd) const {
        return (*arena)[static_cast<std::size_t>(&cmd - base)];
    }
    void settle(OrderCommand& cmd, oeme::core::MatcherEventPool& pool) const {
        oeme::core::CoreCommand& core = of(cmd);
        cmd.result_code = core.result_code;
        pool.release_chain(core.matcher_event);
        core.matcher_event = oeme::core::kNoEvent;
    }
};

LayerResult measure_book(const Options& options, const WorkloadConfig& workload) {
    oeme::core::MatcherEventPool pool{options.messages / 4 + 1'024};
    oeme::core::OrderBook book{oeme::bench::symbol_of(workload), pool};

    CoreStream core;
    LayerResult out;
    out.cost = measure_layer(
        options, workload, [&core](std::span<OrderCommand> stream) { core.load(stream); },
        [&book, &core](OrderCommand& cmd) { book.process(core.of(cmd)); },
        [&pool, &core](OrderCommand& cmd) { core.settle(cmd, pool); }, out.accepted, out.counted);
    out.commands = options.messages * options.repeats;
    return out;
}

LayerResult measure_reference_book(const Options& options, const WorkloadConfig& workload) {
    oeme::core::MatcherEventPool pool{options.messages / 4 + 1'024};
    oeme::core::OrderBookNaive book{oeme::bench::symbol_of(workload), pool};

    LayerResult out;
    out.cost = measure_layer(
        options, workload,
        [](std::span<OrderCommand> stream) {
            for (OrderCommand& cmd : stream) {
                if (cmd.command == oeme::core::OrderCommandType::PLACE_ORDER) {
                    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
                }
            }
        },
        [&book](OrderCommand& cmd) { book.process(cmd); },
        [&pool](OrderCommand& cmd) {
            pool.release_chain(cmd.matcher_event);
            cmd.matcher_event = oeme::core::kNoEvent;
        },
        out.accepted, out.counted);
    out.commands = options.messages * options.repeats;
    return out;
}

LayerResult measure_match(const Options& options, const WorkloadConfig& workload) {
    oeme::core::MatcherEventPool pool{options.messages / 4 + 1'024};
    oeme::core::MatchingEngineRouter router{
        pool, oeme::bench::core_config_for(workload, options.node.core).matching};
    for (const auto& spec : oeme::bench::symbols_of(workload)) {
        router.add_symbol(spec);
    }

    CoreStream core;
    LayerResult out;
    out.cost = measure_layer(
        options, workload, [&core](std::span<OrderCommand> stream) { core.load(stream); },
        [&router, &core](OrderCommand& cmd) { router.process(core.of(cmd)); },
        [&pool, &core](OrderCommand& cmd) { core.settle(cmd, pool); }, out.accepted, out.counted);
    out.commands = options.messages * options.repeats;
    return out;
}

LayerResult measure_core(const Options& options, const WorkloadConfig& workload) {
    auto core = std::make_unique<oeme::core::ExchangeCore>(
        oeme::bench::core_config_for(workload, options.node.core));
    for (const auto& spec : oeme::bench::symbols_of(workload)) {
        if (core->add_symbol(spec) != oeme::core::CommandResultCode::SUCCESS) {
            std::cerr << "could not register symbol " << spec.symbol_id << "\n";
            return {};
        }
    }
    if (false) {
        std::cerr << "could not register the symbol\n";
        return {};
    }

    // Without accounts every order is refused cheaply, and risk would measure as nearly free.
    for (OrderCommand cmd : oeme::bench::accounts(workload)) {
        core->process_service(cmd);
        core->event_pool().release_chain(cmd.matcher_event);
    }

    LayerResult out;
    out.cost = measure_layer(
        options, workload,
        // The risk engine sets the flag itself.
        [](std::span<OrderCommand>) {}, [&core](OrderCommand& cmd) { core->process_service(cmd); },
        [&core](OrderCommand& cmd) {
            core->event_pool().release_chain(cmd.matcher_event);
            cmd.matcher_event = oeme::core::kNoEvent;
        },
        out.accepted, out.counted);
    out.commands = options.messages * options.repeats;
    return out;
}

// No per-stage counters: they die with their threads, and this takes the core down.
[[nodiscard]] std::optional<Spread> measure_throughput(const Options& options,
                                                       const WorkloadConfig& workload) {
    auto core = make_core(options, workload);
    if (core == nullptr) {
        return std::nullopt;
    }
    core->start();
    if (!pin_producer(options)) {
        core->stop();
        return std::nullopt;
    }

    submit_all(*core, oeme::bench::accounts(workload));
    if (options.balance) {
        submit_all(*core,
                   oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards));
    }

    // One stream cut into chunks, as in `measure_layer`, so the books stay at their cap.
    const std::size_t chunks = options.warmup_cycles + options.repeats;
    const std::vector<OrderCommand> stream =
        oeme::bench::trading(workload, 0xBEE, options.messages * chunks, 1);

    std::vector<double> rates;
    rates.reserve(options.repeats);
    for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
        const std::span<const OrderCommand> commands{stream.data() + chunk * options.messages,
                                                     options.messages};

        const auto started = Clock::now();
        submit_all(*core, commands);
        const auto finished = Clock::now();

        if (chunk >= options.warmup_cycles) {
            const double seconds = std::chrono::duration<double>(finished - started).count();
            rates.push_back(static_cast<double>(commands.size()) / seconds / 1'000'000.0);
        }
    }

    const bool sound = valid(*core);
    core->stop();
    if (!sound) {
        return std::nullopt;
    }
    return spread_of(rates);
}

// A matching shard owns symbols, so shapes differ only with several; compare ratios, not numbers.
void run_scale(const Options& options, const WorkloadConfig& workload) {
    struct Shape {
        std::int32_t risk;
        std::int32_t matching;
    };
    static constexpr std::array<Shape, 5> kShapes = {Shape{1, 1}, Shape{1, 2}, Shape{1, 4},
                                                     Shape{2, 2}, Shape{2, 4}};

    const LayerResult single = measure_core(options, workload);
    const double single_rate = single.cost.median > 0.0 ? 1'000.0 / single.cost.median : 0.0;

    std::cout << "  " << workload.symbol_count << " symbol"
              << (workload.symbol_count == 1 ? "" : "s") << ", "
              << (workload.margin ? "margin" : "spot") << ", " << options.messages << " messages x "
              << options.repeats << "\n\n";

    std::cout << "  shape          M msg/s           range    vs 1x1   vs 1 thread\n";
    std::cout << "  one thread   " << std::fixed << std::setprecision(2) << std::setw(9)
              << single_rate << "                        --          1.00x\n";

    double first = 0.0;
    for (const Shape& shape : kShapes) {
        Options shaped = options;
        shaped.node.pipeline.risk_shards = shape.risk;
        shaped.node.pipeline.matching_shards = shape.matching;

        const std::optional<Spread> rate = measure_throughput(shaped, workload);
        if (!rate.has_value()) {
            std::cout << "  " << shape.risk << "x" << shape.matching << "          refused\n";
            continue;
        }
        if (!(first > 0.0)) {
            first = rate->median;
        }

        std::cout << "  " << shape.risk << "x" << shape.matching << "        " << std::fixed
                  << std::setprecision(2) << std::setw(9) << rate->median << std::setw(9)
                  << rate->low << " to " << std::setw(6) << rate->high << std::setw(9)
                  << (first > 0.0 ? rate->median / first : 0.0) << "x" << std::setw(14)
                  << (single_rate > 0.0 ? rate->median / single_rate : 0.0) << "x\n";
    }

    std::cout << "\n  Ratios, not numbers: this is the mode the container measures worst.\n";
    if (workload.symbol_count < 4) {
        std::cout << "  Only " << workload.symbol_count
                  << " symbol(s): a matching shard owns symbols, so the shard columns\n"
                  << "  above cannot rise. Re-run with --symbols 32 or more.\n";
    }
}

void run_layers(const Options& options, const WorkloadConfig& workload) {
    if (!pin_producer(options)) {
        return;
    }

    struct Row {
        std::string_view name;
        LayerResult (*measure)(const Options&, const WorkloadConfig&);
    };
    const std::array<Row, 3> kRows = {
        Row{options.reference ? "order book (naive)" : "order book",
            options.reference ? measure_reference_book : measure_book},
        Row{"+ routing and events", measure_match}, Row{"+ risk engine", measure_core}};

    std::cout << "  layer                     ns/op           range      adds   accepted\n";

    // A venue's stream spans many symbols, which one book cannot take, so it starts at the router.
    const std::size_t first = workload.venue ? 1 : 0;
    const std::size_t rows = options.layer == Layer::Book ? 1 : kRows.size();

    std::vector<LayerResult> results;
    results.reserve(rows);

    double previous = 0.0;
    bool unresolved = false;
    for (std::size_t index = first; index < rows; ++index) {
        const Row& row = kRows[index];
        const LayerResult result = row.measure(options, workload);
        results.push_back(result);

        std::cout << "  " << std::left << std::setw(22) << row.name << std::right << std::fixed
                  << std::setprecision(1) << std::setw(8) << result.cost.median << std::setw(8)
                  << result.cost.low << " to " << std::setw(6) << result.cost.high << std::setw(9)
                  << (result.cost.median - previous) << std::setw(9) << std::setprecision(0)
                  << result.accepted * 100.0 << "%\n";
        // Each layer contains the one before it, so a negative difference is noise.
        if (result.cost.median < previous) {
            std::cout << "        ^ negative: the two layers are within the noise of this run."
                      << " Use more messages or more repeats.\n";
            unresolved = true;
        }
        previous = result.cost.median;
    }

    if (rows > 1) {
        std::cout << "\n  Single-threaded. What the pipeline costs to coordinate is its own\n"
                  << "  per-message time minus the last row above.\n";
        if (unresolved) {
            std::cout
                << "  Some layers did not separate: read the table as one number, not four.\n";
        }
    }

    if (!results.empty() && results.front().counted.cycles != 0) {
        std::cout << "\n  layer                   cycles/op    instr/op     IPC"
                  << "   cache miss/op   branch miss/op\n";
        for (std::size_t index = 0; index < results.size(); ++index) {
            const LayerResult& result = results[index];
            const std::size_t row = first + index;
            const auto per = [&result](std::uint64_t total) {
                return result.commands == 0
                           ? 0.0
                           : static_cast<double>(total) / static_cast<double>(result.commands);
            };
            std::cout << "  " << std::left << std::setw(22) << kRows[row].name << std::right
                      << std::fixed << std::setprecision(1) << std::setw(10)
                      << per(result.counted.cycles) << std::setw(12)
                      << per(result.counted.instructions) << std::setprecision(2) << std::setw(8)
                      << result.counted.per_cycle() << std::setw(16)
                      << per(result.counted.cache_misses) << std::setw(17)
                      << per(result.counted.branch_misses) << "\n";
        }
    } else if (!results.empty()) {
        std::cout << "\n  No processor counters on this host -- usually a virtual machine.\n";
    }
}

[[nodiscard]] std::vector<std::pair<int, std::string>> stage_threads() {
    std::vector<std::pair<int, std::string>> found;

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator{"/proc/self/task", ec}) {
        std::ifstream comm{entry.path() / "comm"};
        std::string name;
        if (!std::getline(comm, name) || !name.starts_with("ec-")) {
            continue;
        }
        found.emplace_back(std::stoi(entry.path().filename().string()), name);
    }

    // Sorted by name, so two runs compare row by row.
    std::ranges::sort(
        found, [](const auto& left, const auto& right) { return left.second < right.second; });
    return found;
}

[[nodiscard]] std::uint64_t cpu_time_ns(int tid) {
    const std::string path = tid == 0 ? std::string{"/proc/thread-self/schedstat"}
                                      : "/proc/self/task/" + std::to_string(tid) + "/schedstat";
    std::ifstream in{path};
    std::uint64_t ns = 0;
    in >> ns;
    return in ? ns : 0;
}

// Migrations need the kernel's scheduler statistics; without them they read as zero.
struct Switches {
    std::uint64_t voluntary = 0;
    std::uint64_t involuntary = 0;
    std::uint64_t migrations = 0;
};

[[nodiscard]] Switches switches_of(int tid) {
    Switches out;
    const std::string task = "/proc/self/task/" + std::to_string(tid);
    std::ifstream status{task + "/status"};
    for (std::string line; std::getline(status, line);) {
        const std::size_t colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        if (line.starts_with("voluntary_ctxt_switches")) {
            out.voluntary = std::stoull(line.substr(colon + 1));
        } else if (line.starts_with("nonvoluntary_ctxt_switches")) {
            out.involuntary = std::stoull(line.substr(colon + 1));
        }
    }
    std::ifstream sched{task + "/sched"};
    for (std::string line; std::getline(sched, line);) {
        const std::size_t colon = line.find(':');
        if (line.starts_with("se.nr_migrations") && colon != std::string::npos) {
            out.migrations = std::stoull(line.substr(colon + 1));
        }
    }
    return out;
}

void describe_venue(const oeme::bench::VenueStream& venue, const WorkloadConfig& workload) {
    const oeme::bench::VenueStats& stats = venue.stats();
    const auto share = [](const std::vector<std::uint64_t>& per_symbol, std::size_t top) {
        std::uint64_t total = 0;
        std::uint64_t head = 0;
        for (std::size_t s = 0; s < per_symbol.size(); ++s) {
            total += per_symbol[s];
            head += s < top ? per_symbol[s] : 0;
        }
        return total == 0 ? 0.0 : 100.0 * static_cast<double>(head) / static_cast<double>(total);
    };
    const auto per_trade = [&stats](std::size_t from, std::size_t to) {
        std::uint64_t messages = 0;
        std::uint64_t trades = 0;
        for (std::size_t s = from; s < std::min(to, stats.messages.size()); ++s) {
            messages += stats.messages[s];
            trades += stats.trades[s];
        }
        return trades == 0 ? 0.0 : static_cast<double>(messages) / static_cast<double>(trades);
    };

    const auto pct = [&stats](std::uint64_t n) {
        return stats.total == 0 ? 0.0
                                : 100.0 * static_cast<double>(n) / static_cast<double>(stats.total);
    };
    std::cout << std::fixed << std::setprecision(0) << "  venue stream: " << stats.total
              << " messages after " << stats.fill << " that open the books, " << stats.refused
              << " refused\n"
              << "    messages, top 1 / 10 / 50 symbols  " << share(stats.messages, 1) << "% / "
              << share(stats.messages, 10) << "% / " << share(stats.messages, 50) << "%\n"
              << "    trades,   top 1 / 10 / 50 symbols  " << share(stats.trades, 1) << "% / "
              << share(stats.trades, 10) << "% / " << share(stats.trades, 50) << "%\n"
              << "    messages a trade, ranks 1-10 / 11-100 / 101+  " << per_trade(0, 10) << " / "
              << per_trade(10, 100) << " / " << per_trade(100, stats.messages.size()) << "\n"
              << "    market makers, " << std::setprecision(1)
              << 100.0 * workload.venue_maker_accounts << "% of accounts, sent "
              << (stats.total == 0 ? 0.0
                                   : 100.0 * static_cast<double>(stats.maker_messages)
                                         / static_cast<double>(stats.total))
              << "% of messages\n"
              << "    mix: places " << pct(stats.places) << "% (immediate " << pct(stats.iocs)
              << "%), cancels " << pct(stats.cancels) << "%, moves " << pct(stats.moves) << "%"
              << (stats.own_stp == 0
                      ? std::string{}
                      : "; " + std::to_string(stats.own_stp) + " places with their own STP")
              << "\n"
              << "    books held at " << venue.target(0) << " orders for the busiest symbol, "
              << venue.target(stats.messages.size() - 1) << " for the quietest; " << venue.resting()
              << " resting in all\n";
}

void run_stage_counters(const Options& options,
                        PipelinedExchangeCore& core,
                        std::size_t messages,
                        oeme::bench::StreamSource& source) {
    const std::vector<std::pair<int, std::string>> stages = stage_threads();
    if (stages.empty()) {
        return;
    }

    std::vector<std::unique_ptr<oeme::bench::Counters>> counters;
    counters.reserve(stages.size());
    for (const auto& [tid, name] : stages) {
        static_cast<void>(name);
        counters.push_back(std::make_unique<oeme::bench::Counters>(tid));
    }
    if (!counters.front()->available()) {
        std::cout << "\n  No processor counters on this host -- usually a virtual machine.\n";
        return;
    }

    // The stream is built first, so the producer's row is the cost of submitting alone.
    const std::vector<OrderCommand> stream = source.take(0xC0FFEE, messages, 700'000'000);
    oeme::bench::Counters producer;

    std::vector<std::uint64_t> cpu_before;
    for (const auto& [tid, name] : stages) {
        static_cast<void>(name);
        cpu_before.push_back(cpu_time_ns(tid));
    }
    const std::uint64_t producer_before = cpu_time_ns(0);
    const auto wall_before = std::chrono::steady_clock::now();

    for (const auto& one : counters) {
        one->start();
    }
    producer.start();
    submit_all(core, stream);
    producer.stop();
    for (const auto& one : counters) {
        one->stop();
    }

    const auto wall = static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                              std::chrono::steady_clock::now() - wall_before)
                                              .count());
    const auto busy = [wall](std::uint64_t before, std::uint64_t after) {
        return wall <= 0.0 || after < before ? 0.0
                                             : 100.0 * static_cast<double>(after - before) / wall;
    };
    std::vector<double> cpu_share;
    for (std::size_t i = 0; i < stages.size(); ++i) {
        cpu_share.push_back(busy(cpu_before[i], cpu_time_ns(stages[i].first)));
    }
    const double producer_share = busy(producer_before, cpu_time_ns(0));

    std::cout << "\n  stage            cycles/op    instr/op     IPC   cache miss/op"
              << "   branch miss/op   on cpu\n";
    const auto row = [messages](const std::string& name,
                                const oeme::bench::Counters::Reading& reading, double share) {
        const auto per = [messages](std::uint64_t total) {
            return messages == 0 ? 0.0 : static_cast<double>(total) / static_cast<double>(messages);
        };
        std::cout << "  " << std::left << std::setw(15) << name << std::right << std::fixed
                  << std::setprecision(1) << std::setw(10) << per(reading.cycles) << std::setw(12)
                  << per(reading.instructions) << std::setprecision(2) << std::setw(8)
                  << reading.per_cycle() << std::setw(16) << per(reading.cache_misses)
                  << std::setw(17) << per(reading.branch_misses) << std::setprecision(0)
                  << std::setw(8) << share << "%\n";
    };
    for (std::size_t i = 0; i < stages.size(); ++i) {
        row(stages[i].second, counters[i]->read(), cpu_share[i]);
    }
    row("producer", producer.read(), producer_share);
    std::cout << "  \"on cpu\" is the share of the run each thread spent on a processor,\n"
              << "  kernel included. Under --wait block the one near 100% is the limit.\n";
    std::cout << "  Per message through the pipeline, not per message that stage handled.\n";
    if (options.node.pipeline.wait_strategy == CoreWaitStrategy::BUSY_SPIN) {
        std::cout
            << "  BUSY_SPIN: these say how long each stage was alive, not what it did. A\n"
            << "  spinning stage retires instructions with nothing to do, which is why every\n"
            << "  row above is about the same. Re-run with --wait block to read them.\n";
    } else {
        std::cout << "  A stage well under one instruction per cycle is waiting, not working.\n";
    }
}

class PerfControl {
public:
    PerfControl() {
        if (const char* path = std::getenv("OEME_PERF_CTL"); path != nullptr && path[0] != '\0') {
            out_.open(path);
        }
    }
    void enable() { say("enable"); }
    void disable() { say("disable"); }

private:
    void say(const char* what) {
        if (out_.is_open()) {
            out_ << what << '\n' << std::flush;
        }
    }
    std::ofstream out_;
};

void describe_boundary(const Options& options, const std::string& mode, std::int64_t group) {
    std::ostringstream text;
    const std::string journal =
        !options.journaling()              ? "none (journaling off)"
        : options.node.journal_dir.empty() ? "serialised and compressed, not written"
        : options.node.pipeline.group_commit
            ? "written to files by a thread of its own, a group of blocks to each fsync"
            : "written to files, each block fsync'd";
    if (mode == "matching-only") {
        text << "start: a shard takes a command from its loaded chunk; end: its event chain is "
                "back in the pool."
             << " Stages: matching (router, book, events); no risk, no grouping, no results stage."
             << " Queueing: none. Batching: none, one command after another, the next eight looked "
                "ahead."
             << " Synchronous within a shard. Journal I/O: none."
             << (options.core_latency
                     ? " Latency: each command by the TSC, the look-ahead's prefetches included."
                     : "");
    } else if (mode == "throughput") {
        text << "start: the first command submitted; end: the last command's result handed over."
             << " Stages: grouping, risk (R1), matching, risk (R2), results"
             << (options.journaling() ? ", journal" : "")
             << ". Queueing: inside (the rings between stages). Batching: groups of " << group
             << (options.batch > 1 ? ", submissions of " + std::to_string(options.batch)
                                   : std::string{})
             << ". Asynchronous: the producer does not wait for results. Journal I/O: " << journal
             << ".";
    } else if (mode == "latency") {
        text << "start: the time the message was due to be sent (no coordinated omission); end: "
                "the results"
             << " stage hands its result over. Stages: all"
             << (options.journaling() ? ", journal included" : "")
             << ". Queueing: included (the producer falling behind its plan, and the rings). "
                "Batching: groups of "
             << group
             << (options.burst > 1 ? ", arrivals in bursts of " + std::to_string(options.burst)
                                   : std::string{})
             << ". Asynchronous. Journal I/O: " << journal << ".";
    } else {
        text << "one layer of the core driven on one thread: start and end around the layer's call "
                "for a chunk"
             << " of commands. No queueing, no batching, synchronous, no journal I/O.";
    }
    std::cout << "  boundary (" << mode << "): " << text.str() << "\n\n";
    report().add("boundary_" + mode, text.str());
}

// Counted on the generator's model books, which agree with the core's command for command.
void report_rates(const oeme::bench::VenueStream& venue, double commands_per_second_m) {
    const oeme::bench::VenueStats& stats = venue.stats();
    if (stats.total == 0) {
        return;
    }
    const double executions =
        static_cast<double>(stats.executions) / static_cast<double>(stats.total);
    const double events = static_cast<double>(stats.events) / static_cast<double>(stats.total);
    std::cout << std::fixed << std::setprecision(3) << "  per command: " << executions
              << " executions, " << events << " matcher events; at the median rate:\n"
              << std::setprecision(2) << "    commands " << commands_per_second_m
              << " M/s, executions " << commands_per_second_m * executions
              << " M/s, outbound events " << commands_per_second_m * (1.0 + events)
              << " M/s (a result and its events)\n";
    report().add_number("executions_per_command", executions);
    report().add_number("events_per_command", events);
    report().add_number("commands_m_per_s", commands_per_second_m);
    report().add_number("executions_m_per_s", commands_per_second_m * executions);
    report().add_number("outbound_events_m_per_s", commands_per_second_m * (1.0 + events));
}

void report_targets(const std::string& what,
                    const LatencyHistogram& histogram,
                    std::initializer_list<std::pair<double, std::int64_t>> targets,
                    double ns_per_unit = 1.0) {
    std::cout << "  targets (" << what << "):";
    for (const auto& [fraction, ns] : targets) {
        const double got = static_cast<double>(histogram.percentile(fraction)) * ns_per_unit;
        std::cout << "  p" << std::setprecision(fraction >= 0.999 ? 1 : 0) << fraction * 100.0
                  << " <= " << std::setprecision(0) << static_cast<double>(ns) << " ns: " << got
                  << " ns " << (got <= static_cast<double>(ns) ? "met" : "NOT met") << ";";
        report().add("target_" + what + "_p" + std::to_string(fraction),
                     std::to_string(got) + " ns against " + std::to_string(ns)
                         + (got <= static_cast<double>(ns) ? " met" : " not met"));
    }
    std::cout << "\n";
}

// A chunk's rate is its messages over the slowest shard's time; the shards start it together.
void run_matching_only(const Options& options, const WorkloadConfig& workload) {
    namespace core = oeme::core;
    const auto shard_count = static_cast<std::size_t>(options.node.pipeline.matching_shards);
    const std::size_t chunks = options.warmup_cycles + options.repeats;

    oeme::bench::StreamSource source{workload};
    std::vector<OrderCommand> stream = source.take(0xBEE, options.messages * chunks, 1);
    if (source.venue() != nullptr) {
        describe_venue(*source.venue(), workload);
    }

    struct Shard {
        std::vector<std::vector<OrderCommand>> commands;
        std::vector<CoreStream> loaded;
        std::unique_ptr<core::MatcherEventPool> pool;
        std::unique_ptr<core::MatchingEngineRouter> router;
        std::vector<double> seconds;
        std::size_t accepted = 0;
        std::size_t handled = 0;
        LatencyHistogram ticks;
        std::uint64_t tsc = 0;
        double nanos = 0.0;
    };
    std::vector<Shard> shards(shard_count);
    const std::vector<core::CoreSymbolSpecification> specs = oeme::bench::symbols_of(workload);
    for (std::size_t j = 0; j < shard_count; ++j) {
        Shard& shard = shards[j];
        shard.commands.resize(chunks);
        shard.loaded.resize(chunks);
        shard.pool = std::make_unique<core::MatcherEventPool>(options.messages / 4 + 1'024);
        shard.router = std::make_unique<core::MatchingEngineRouter>(
            *shard.pool, oeme::bench::core_config_for(workload, options.node.core).matching,
            core::ShardSpec::of(static_cast<std::int32_t>(j),
                                options.node.pipeline.matching_shards));
        for (const auto& spec : specs) {
            shard.router->add_symbol(spec);
        }
    }
    // Each move goes to the shard the book leaves, then the one it joins, then the rest, so the
    // book is handed over before it is taken and every shard files the symbol anew.
    core::BookHandover handover{shard_count};
    if (options.balance && shard_count > 1) {
        for (Shard& shard : shards) {
            shard.router->set_handover(&handover);
        }
        std::int64_t sequence = 0;
        for (const OrderCommand& move :
             oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards)) {
            const auto from =
                static_cast<std::size_t>(shards[0].router->symbol_shards().owner(move.symbol));
            const auto to = static_cast<std::size_t>(move.size);
            std::vector<std::size_t> order{from, to};
            for (std::size_t j = 0; j < shard_count; ++j) {
                if (j != from && j != to) {
                    order.push_back(j);
                }
            }
            for (const std::size_t j : order) {
                core::CoreCommand cmd{};
                cmd.command = core::OrderCommandType::MOVE_SYMBOL;
                cmd.symbol = move.symbol;
                cmd.size = move.size;
                shards[j].router->process(sequence, cmd);
            }
            ++sequence;
        }
    }
    for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
        for (std::size_t i = 0; i < options.messages; ++i) {
            const OrderCommand& cmd = stream[chunk * options.messages + i];
            const auto owner =
                static_cast<std::size_t>(shards[0].router->symbol_shards().owner(cmd.symbol));
            shards[owner].commands[chunk].push_back(cmd);
        }
    }
    stream.clear();
    stream.shrink_to_fit();
    for (Shard& shard : shards) {
        for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
            shard.loaded[chunk].load(shard.commands[chunk]);
        }
    }

    // The distances the pipeline's matching stage looks ahead (BatchProcessor::kPrefetch*).
    constexpr std::size_t ahead[4] = {8, 6, 4, 2};
    // The barrier's completion runs once a chunk, before any shard starts it.
    PerfControl perf;
    std::size_t chunks_started = 0;
    auto on_chunk = [&]() noexcept {
        if (chunks_started++ == options.warmup_cycles) {
            perf.enable();
        }
    };
    std::barrier start(static_cast<std::ptrdiff_t>(shard_count), on_chunk);
    std::vector<std::thread> threads;
    threads.reserve(shard_count);
    for (std::size_t j = 0; j < shard_count; ++j) {
        threads.emplace_back([&, j] {
            if (j < options.node.pipeline.pinned_cpus.size()) {
                static_cast<void>(pin_this_thread(options.node.pipeline.pinned_cpus[j]));
            }
            Shard& shard = shards[j];
            for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
                start.arrive_and_wait();
                const CoreStream& loaded = shard.loaded[chunk];
                std::vector<OrderCommand>& mine = shard.commands[chunk];
                const std::size_t count = mine.size();
                core::MatchingEngineRouter& router = *shard.router;
                // Two copies of the loop, so the throughput one has no timing in it.
                const auto run = [&](auto timed) {
                    for (std::size_t k = 0; k < count; ++k) {
                        [[maybe_unused]] std::uint64_t t0 = 0;
                        if constexpr (decltype(timed)::value) {
                            t0 = oeme::core::platform::ticks();
                        }
                        if (k + ahead[0] < count) {
                            static_cast<void>(router.prefetch_far(loaded.of(mine[k + ahead[0]])));
                        }
                        if (k + ahead[1] < count) {
                            static_cast<void>(router.prefetch_near(loaded.of(mine[k + ahead[1]])));
                        }
                        if (k + ahead[2] < count) {
                            static_cast<void>(router.prefetch_close(loaded.of(mine[k + ahead[2]])));
                        }
                        if (k + ahead[3] < count) {
                            static_cast<void>(
                                router.prefetch_closest(loaded.of(mine[k + ahead[3]])));
                        }
                        router.process(loaded.of(mine[k]));
                        loaded.settle(mine[k], *shard.pool);
                        if constexpr (decltype(timed)::value) {
                            shard.ticks.record(
                                static_cast<std::int64_t>(oeme::core::platform::ticks() - t0));
                        }
                    }
                };
                const bool timed = options.core_latency && chunk >= options.warmup_cycles;
                const std::uint64_t tsc_began = oeme::core::platform::ticks();
                const auto began = Clock::now();
                if (timed) {
                    run(std::true_type{});
                } else {
                    run(std::false_type{});
                }
                const auto ended = Clock::now();
                if (timed) {
                    shard.tsc += oeme::core::platform::ticks() - tsc_began;
                    shard.nanos += std::chrono::duration<double, std::nano>(ended - began).count();
                }
                shard.seconds.push_back(std::chrono::duration<double>(ended - began).count());
                if (chunk >= options.warmup_cycles) {
                    for (const OrderCommand& cmd : shard.commands[chunk]) {
                        shard.accepted +=
                            cmd.result_code == core::CommandResultCode::SUCCESS ? 1U : 0U;
                    }
                    shard.handled += shard.commands[chunk].size();
                }
            }
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }
    perf.disable();

    std::vector<double> rates;
    for (std::size_t chunk = options.warmup_cycles; chunk < chunks; ++chunk) {
        double slowest = 0.0;
        for (const Shard& shard : shards) {
            slowest = std::max(slowest, shard.seconds[chunk]);
        }
        rates.push_back(static_cast<double>(options.messages) / slowest / 1'000'000.0);
    }
    const Spread rate = spread_of(rates);
    std::cout << "  matching only, " << shard_count << " shard" << (shard_count == 1 ? "" : "s")
              << ", no risk, no grouping\n";
    std::cout << "  throughput   " << std::fixed << std::setprecision(2) << rate.median
              << " M msg/s   (" << options.repeats << " runs, " << rate.low << " to " << rate.high
              << ")"
              << (options.core_latency ? "  (each command timed: not the throughput to compare)"
                                       : "")
              << "\n";
    double measured_seconds = 0.0;
    record_throughput(rate);
    for (std::size_t r = 0; r < rates.size(); ++r) {
        report().run("matching_only", r, rates[r], "M_msg/s");
        measured_seconds += static_cast<double>(options.messages) / (rates[r] * 1e6);
    }
    report().add_number("measured_seconds", measured_seconds);
    if (source.venue() != nullptr) {
        report_rates(*source.venue(), rate.median);
    }
    if (options.core_latency) {
        LatencyHistogram ticks;
        std::uint64_t tsc = 0;
        double nanos = 0.0;
        for (const Shard& shard : shards) {
            ticks.merge(shard.ticks);
            tsc += shard.tsc;
            nanos += shard.nanos;
        }
        const double ns_per_tick = tsc == 0 ? 0.0 : nanos / static_cast<double>(tsc);
        const auto ns = [&](double fraction) {
            return static_cast<double>(ticks.percentile(fraction)) * ns_per_tick;
        };
        std::cout << std::setprecision(1) << "  matching core latency, a command, " << ticks.count()
                  << " commands, TSC at " << std::setprecision(3) << 1.0 / ns_per_tick << " GHz:\n"
                  << std::setprecision(0) << "    p50 " << ns(0.50) << "  p90 " << ns(0.90)
                  << "  p95 " << ns(0.95) << "  p99 " << ns(0.99) << "  p99.9 " << ns(0.999)
                  << "  p99.99 " << ns(0.9999) << "  max "
                  << static_cast<double>(ticks.max()) * ns_per_tick << "  (ns)\n";
        report_targets("matching_core", ticks, {{0.50, 300}, {0.99, 1'000}, {0.999, 2'000}},
                       ns_per_tick);
        report().add_number("tsc_ns_per_tick", ns_per_tick);
        report().histogram("matching_core_ticks", ticks);
    }
    std::cout << "\n";
    std::cout << "  shard    share of messages   ns/op   accepted\n";
    std::size_t total = 0;
    for (const Shard& shard : shards) {
        total += shard.handled;
    }
    for (std::size_t j = 0; j < shard_count; ++j) {
        const Shard& shard = shards[j];
        double seconds = 0.0;
        for (std::size_t chunk = options.warmup_cycles; chunk < chunks; ++chunk) {
            seconds += shard.seconds[chunk];
        }
        std::cout << "  " << std::setw(5) << j << std::setw(16) << std::setprecision(1)
                  << (total == 0
                          ? 0.0
                          : 100.0 * static_cast<double>(shard.handled) / static_cast<double>(total))
                  << "%" << std::setw(11) << std::setprecision(1)
                  << (shard.handled == 0 ? 0.0 : seconds * 1e9 / static_cast<double>(shard.handled))
                  << std::setw(9) << std::setprecision(0)
                  << (shard.handled == 0 ? 0.0
                                         : 100.0 * static_cast<double>(shard.accepted)
                                               / static_cast<double>(shard.handled))
                  << "%\n";
    }
}

// Any snapshot id the run does not otherwise use.
constexpr std::int64_t kRecoverySnapshot = 77;

struct MarketDataCount {
    std::array<std::uint64_t, 7> by_type{};
    std::unique_ptr<oeme::core::MarketDataEngine> engine;
};

void attach_market_data(PipelinedExchangeCore& core,
                        const WorkloadConfig& workload,
                        MarketDataCount& count) {
    count.engine = std::make_unique<oeme::core::MarketDataEngine>(
        [&count](const oeme::core::MarketDataMessage& m) {
            ++count.by_type[static_cast<std::size_t>(m.type)];
        });
    for (const auto& spec : oeme::bench::symbols_of(workload)) {
        count.engine->add_symbol(spec);
    }
    oeme::core::MarketDataEngine* engine = count.engine.get();
    core.set_results_handler(
        [engine](const OrderCommand& cmd, const oeme::core::EventPoolView& events) {
            engine->on_result(cmd, events);
        });
}

void run_throughput(const Options& options, const WorkloadConfig& workload) {
    auto core = make_core(options, workload);
    if (core == nullptr) {
        return;
    }
    MarketDataCount market_data;
    if (options.market_data) {
        attach_market_data(*core, workload, market_data);
    }
    core->start();
    if (!pin_producer(options)) {
        core->stop();
        return;
    }

    submit_all(*core, oeme::bench::accounts(workload));
    if (options.balance) {
        submit_all(*core,
                   oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards));
    }

    // One stream cut into chunks, as in `measure_layer`, so the books stay at their cap.
    const std::size_t chunks = options.warmup_cycles + options.repeats;
    oeme::bench::StreamSource source{workload};
    // NOP is not materialised, so the rate is the pipeline's and not that of reading memory.
    const std::vector<OrderCommand> stream = options.nop
                                                 ? std::vector<OrderCommand>{}
                                                 : source.take(0xBEE, options.messages * chunks, 1);
    if (source.venue() != nullptr) {
        describe_venue(*source.venue(), workload);
    }

    std::vector<double> rates;
    rates.reserve(options.repeats);
    std::int64_t measured_groups = 0;
    std::size_t measured_commands = 0;
    const std::size_t producers = options.producers;
    PerfControl perf;
    PositionSampler sampler{*core};
    double snapshot_seconds = 0.0;
    const std::vector<std::pair<int, std::string>> stages = stage_threads();
    std::vector<Switches> switched_before;
    for (const auto& [tid, name] : stages) {
        static_cast<void>(name);
        switched_before.push_back(switches_of(tid));
    }
    for (std::size_t chunk = 0; chunk < chunks; ++chunk) {
        // Shares are cut by user, so one user's commands keep their order across producers.
        std::vector<std::vector<OrderCommand>> shares(producers > 1 ? producers : 0);
        if (producers > 1 && !options.nop) {
            for (std::vector<OrderCommand>& share : shares) {
                share.reserve(options.messages / producers + options.messages / 8);
            }
            for (std::size_t i = 0; i < options.messages; ++i) {
                const OrderCommand& cmd = stream[chunk * options.messages + i];
                shares[static_cast<std::size_t>(cmd.uid) % producers].push_back(cmd);
            }
        }
        std::size_t submitted = options.messages;

        if (options.recovery && chunk == options.warmup_cycles) {
            // Taken under load: the pipeline pauses while every shard writes its part.
            const auto paused = Clock::now();
            if (core->snapshot(kRecoverySnapshot, now_ns()) != CommandResultCode::SUCCESS) {
                std::cerr << "the snapshot for --recovery failed\n";
            }
            snapshot_seconds = std::chrono::duration<double>(Clock::now() - paused).count();
        }
        if (chunk >= options.warmup_cycles) {
            perf.enable();
        }
        const std::int64_t groups_before = core->groups_formed();
        if (options.positions && chunk >= options.warmup_cycles) {
            sampler.start();
        }
        const auto started = Clock::now();
        if (producers > 1) {
            std::vector<std::int64_t> last(producers, -1);
            std::vector<std::thread> threads;
            threads.reserve(producers);
            const std::size_t each = options.messages / producers;
            for (std::size_t p = 0; p < producers; ++p) {
                threads.emplace_back([&, p] {
                    if (const std::optional<int> cpu = producer_cpu(options, p); cpu.has_value()) {
                        static_cast<void>(pin_this_thread(*cpu));
                    }
                    if (options.nop) {
                        OrderCommand nop{};
                        nop.command = oeme::core::OrderCommandType::NOP;
                        if (options.batch > 1) {
                            const std::vector<OrderCommand> nops(options.batch, nop);
                            for (std::size_t i = 0; i < each; i += options.batch) {
                                last[p] =
                                    core->submit_service(std::span<const OrderCommand>{nops}.first(
                                        std::min(options.batch, each - i)));
                            }
                        } else {
                            for (std::size_t i = 0; i < each; ++i) {
                                last[p] = core->submit_service(nop);
                            }
                        }
                    } else {
                        last[p] = submit_each(*core, shares[p], options.batch);
                    }
                });
            }
            for (std::thread& thread : threads) {
                thread.join();
            }
            static_cast<void>(core->await(*std::max_element(last.begin(), last.end())));
            if (options.nop) {
                submitted = each * producers;
            }
        } else if (options.nop) {
            OrderCommand nop{};
            nop.command = oeme::core::OrderCommandType::NOP;
            std::int64_t last = -1;
            if (options.batch > 1) {
                const std::vector<OrderCommand> nops(options.batch, nop);
                for (std::size_t i = 0; i < options.messages; i += options.batch) {
                    last = core->submit_service(std::span<const OrderCommand>{nops}.first(
                        std::min(options.batch, options.messages - i)));
                }
            } else {
                for (std::size_t i = 0; i < options.messages; ++i) {
                    last = core->submit_service(nop);
                }
            }
            static_cast<void>(core->await(last));
        } else {
            submit_all(*core,
                       std::span<const OrderCommand>{stream.data() + chunk * options.messages,
                                                     options.messages},
                       options.batch);
        }
        const auto finished = Clock::now();
        if (chunk >= options.warmup_cycles) {
            perf.disable();
        }
        sampler.stop();

        if (chunk >= options.warmup_cycles) {
            const double seconds = std::chrono::duration<double>(finished - started).count();
            rates.push_back(static_cast<double>(submitted) / seconds / 1'000'000.0);
            measured_groups += core->groups_formed() - groups_before;
            measured_commands += submitted;
        }
    }

    const Spread rate = spread_of(rates);
    std::cout << "  throughput   " << std::fixed << std::setprecision(2) << rate.median
              << " M msg/s   (" << options.repeats << " runs, " << rate.low << " to " << rate.high
              << ")\n";
    if (options.positions) {
        sampler.report(std::cout, options.node.pipeline.ring_buffer_size);
    }
    report_replication(*core, true);
    report_frame_hub(options);
    if (core->journal_syncs() > 0) {
        std::cout << "  journal      " << core->journal_syncs() << " syncs for "
                  << core->journal_blocks() << " blocks (" << std::setprecision(1)
                  << static_cast<double>(core->journal_blocks())
                         / static_cast<double>(core->journal_syncs())
                  << " a sync), warm-up included\n";
        const double syncs = static_cast<double>(core->journal_syncs());
        std::cout << "  flusher      a sync: write " << std::setprecision(0)
                  << static_cast<double>(core->journal_write_nanos()) / syncs / 1000.0
                  << " us, fdatasync "
                  << static_cast<double>(core->journal_sync_nanos()) / syncs / 1000.0 << " us, "
                  << std::setprecision(2)
                  << static_cast<double>(core->journal_bytes()) / syncs / 1048576.0 << " MiB; "
                  << std::setprecision(0)
                  << static_cast<double>(core->journal_bytes())
                         / static_cast<double>(core->journal_write_nanos()) * 1000.0
                  << " MB/s while writing; " << std::setprecision(1)
                  << static_cast<double>(core->journal_bytes())
                         / static_cast<double>(core->journal_blocks()) / 1024.0
                  << " KiB a block\n";
    }
    if (measured_groups > 0) {
        std::cout << "  groups       " << measured_groups << " formed, " << std::setprecision(1)
                  << static_cast<double>(measured_commands) / static_cast<double>(measured_groups)
                  << " commands each on average\n";
    }
    double measured_seconds = 0.0;
    record_throughput(rate);
    report().answers(core->answer_counts());
    for (std::size_t r = 0; r < rates.size(); ++r) {
        report().run("throughput", r, rates[r], "M_msg/s");
        measured_seconds += static_cast<double>(options.messages) / (rates[r] * 1e6);
    }
    report().add_number("measured_seconds", measured_seconds);
    if (source.venue() != nullptr) {
        report_rates(*source.venue(), rate.median);
    }
    if (options.market_data) {
        static constexpr std::array<std::string_view, 7> kNames = {
            "order added", "order changed", "order deleted", "trade", "level", "top", "status"};
        std::uint64_t all = 0;
        for (const std::uint64_t n : market_data.by_type) {
            all += n;
        }
        const double commands =
            static_cast<double>(options.messages * (options.warmup_cycles + options.repeats));
        std::cout << "  market data: " << std::setprecision(2)
                  << static_cast<double>(all) / commands << " messages a command, "
                  << rate.median * static_cast<double>(all) / commands
                  << " M/s at the median rate:";
        for (std::size_t t = 0; t < kNames.size(); ++t) {
            std::cout << (t == 0 ? " " : ", ") << kNames[t] << " " << std::setprecision(3)
                      << static_cast<double>(market_data.by_type[t]) / commands;
        }
        std::cout << "\n";
        report().add_number("market_data_messages_per_command",
                            static_cast<double>(all) / commands);
    }
    if (!stages.empty()) {
        std::cout << "  stage            switches: voluntary  involuntary   migrations   (the runs "
                     "above)\n";
        for (std::size_t i = 0; i < stages.size(); ++i) {
            const Switches now = switches_of(stages[i].first);
            const Switches& was = switched_before[i];
            std::cout << "  " << std::left << std::setw(15) << stages[i].second << std::right
                      << std::setw(21) << now.voluntary - was.voluntary << std::setw(13)
                      << now.involuntary - was.involuntary << std::setw(13)
                      << now.migrations - was.migrations << "\n";
            report().add("switches_" + stages[i].second,
                         std::to_string(now.voluntary - was.voluntary) + " voluntary, "
                             + std::to_string(now.involuntary - was.involuntary) + " involuntary, "
                             + std::to_string(now.migrations - was.migrations) + " migrations");
        }
    }

    if (!valid(*core)) {
        std::cout << "  INVALID -- the numbers above mean nothing\n";
    }

    // While the stages are still running: a counter group dies with its thread.
    run_stage_counters(options, *core, options.messages, source);

    double hash_seconds = 0.0;
    std::optional<oeme::core::StateHashReport> primary_hash;
    if (options.recovery) {
        const auto asked = Clock::now();
        primary_hash = core->state_hash_report();
        hash_seconds = std::chrono::duration<double>(Clock::now() - asked).count();
    }

    core->stop();

    if (options.recovery) {
        auto recovered = make_core(options, workload);
        const auto began = Clock::now();
        const bool ok = recovered != nullptr && recovered->recover(kRecoverySnapshot);
        const double seconds = std::chrono::duration<double>(Clock::now() - began).count();
        const double replayed = static_cast<double>(options.messages * (options.repeats + 1));
        std::cout << std::fixed << std::setprecision(3)
                  << "  snapshot under load: " << snapshot_seconds * 1e3
                  << " ms;  recovery from it: " << seconds << " s for about "
                  << std::setprecision(0) << replayed << " commands journaled after it ("
                  << std::setprecision(2) << replayed / seconds / 1e6 << " M/s)"
                  << (ok ? "" : "  FAILED") << "\n";
        report().add_number("snapshot_pause_ms", snapshot_seconds * 1e3);
        report().add_number("recovery_seconds", seconds);
        report().add("recovery", ok ? "ok" : "failed");
        report().measure("snapshot_pause_ms", snapshot_seconds * 1e3);
        report().measure("recovery_s", seconds);

        std::optional<oeme::core::StateHashReport> recovered_hash;
        if (ok) {
            recovered->start();
            recovered_hash = recovered->state_hash_report();
            recovered->stop();
        }
        const bool same = primary_hash.has_value() && recovered_hash.has_value()
                          && primary_hash->hashes == recovered_hash->hashes;
        std::cout << "  state hash on the running core: " << std::setprecision(3)
                  << hash_seconds * 1e3 << " ms;  recovered core's hash "
                  << (same ? "equals the primary's" : "DIFFERS from the primary's") << "\n";
        report().add_number("state_hash_ms", hash_seconds * 1e3);
        report().add("recovered_hash", same ? "equal" : "different");
        report().measure("recovered_differs", same ? 0.0 : 1.0);
    }
}

struct StageCalibration {
    std::int64_t ns0 = 0;
    std::uint64_t ticks0 = 0;
    std::int64_t ns1 = 0;
    std::uint64_t ticks1 = 0;

    [[nodiscard]] std::int64_t ns(std::uint64_t ticks) const {
        const double per_tick =
            static_cast<double>(ns1 - ns0) / static_cast<double>(ticks1 - ticks0);
        return ns0
               + static_cast<std::int64_t>(
                   static_cast<double>(static_cast<std::int64_t>(ticks - ticks0)) * per_tick);
    }
};

// `wait` runs from the stage before's release (for grouping, the planned send) to the pickup;
// R2 is off the path to the results stage and counts from matching's release.
void report_stages(const PipelinedExchangeCore& core,
                   const std::vector<std::int64_t>& submitted,
                   const StageCalibration& clock,
                   std::int64_t rate) {
    const auto& stages = core.stage_traces();
    if (stages.empty()) {
        return;
    }
    const std::int64_t lo = stages.front().shards.front()->lo();
    const std::int64_t hi = stages.front().shards.front()->hi();
    const auto count = static_cast<std::size_t>(hi - lo);
    // R2 may not have settled the window's last group, which waits for the next.
    for (const auto& stage : stages) {
        for (const auto& shard : stage.shards) {
            if (stage.on_path && !shard->complete()) {
                std::cout << "\n  stages: " << shard->name()
                          << "'s trace is not whole; no breakdown\n";
                return;
            }
        }
    }

    struct Times {
        std::vector<std::int64_t> ready;
        std::vector<std::int64_t> pickup;
    };
    const auto times_of = [&](const PipelinedExchangeCore::TracedStage& stage) {
        Times out{std::vector<std::int64_t>(count, 0), std::vector<std::int64_t>(count, 0)};
        for (const auto& shard : stage.shards) {
            const auto releases = shard->releases();
            const auto pickups = shard->pickups();
            std::size_t r = 0;
            std::size_t p = 0;
            for (std::size_t i = 0; i < count; ++i) {
                const std::int64_t c = lo + static_cast<std::int64_t>(i);
                while (r < releases.size() && releases[r].sequence < c) {
                    ++r;
                }
                while (p < pickups.size() && pickups[p].sequence < c) {
                    ++p;
                }
                if (r == releases.size()) {
                    out.ready[i] = -1; // a shard has not released it yet: left out
                    continue;
                }
                const std::int64_t ready = clock.ns(releases[r].ticks);
                if (out.ready[i] >= 0 && ready >= out.ready[i]) {
                    out.ready[i] = ready;
                    // A shard with nothing of its own in the batch releases without picking up.
                    out.pickup[i] =
                        p < pickups.size() ? std::min(clock.ns(pickups[p].ticks), ready) : ready;
                }
            }
        }
        return out;
    };

    std::vector<Times> times;
    for (const auto& stage : stages) {
        times.push_back(times_of(stage));
    }
    const auto find = [&](std::string_view name) -> const Times* {
        for (std::size_t s = 0; s < stages.size(); ++s) {
            if (stages[s].name == name) {
                return &times[s];
            }
        }
        return nullptr;
    };
    const Times* grouping = find("grouping");
    const Times* r1 = find("R1 holds");
    const Times* matching = find("matching");
    const Times* journal = find("journal");

    LatencyHistogram end_to_end;
    const auto us = [](std::int64_t nanos) { return static_cast<double>(nanos) / 1'000.0; };
    std::cout
        << "\n  at " << std::setprecision(0) << static_cast<double>(rate) / 1'000.0
        << "K, by stage (us)"
        << "                  count  wait: 50%      99%    99.9%  held: 50%      99%    99.9%\n";
    for (std::size_t s = 0; s < stages.size(); ++s) {
        LatencyHistogram wait;
        LatencyHistogram held;
        for (std::size_t i = 0; i < count; ++i) {
            if (times[s].ready[i] < 0) {
                continue; // R2: the window's last group, not settled yet
            }
            std::int64_t before = submitted[i];
            if (stages[s].name == "R1 holds" || stages[s].name == "journal") {
                before = grouping->ready[i];
            } else if (stages[s].name == "matching") {
                before = r1->ready[i];
            } else if (stages[s].name == "results") {
                before = std::max(matching->ready[i], journal != nullptr ? journal->ready[i] : 0);
                end_to_end.record(std::max<std::int64_t>(times[s].ready[i] - submitted[i], 0));
            } else if (stages[s].name == "R2 settles") {
                before = matching->ready[i];
            }
            wait.record(std::max<std::int64_t>(times[s].pickup[i] - before, 0));
            held.record(std::max<std::int64_t>(times[s].ready[i] - times[s].pickup[i], 0));
        }
        std::cout << "    " << std::left << std::setw(12) << stages[s].name << std::setw(16)
                  << (stages[s].on_path ? "" : "(off the path)") << std::right << std::setw(9)
                  << wait.count() << std::setprecision(2) << std::setw(11)
                  << us(wait.percentile(0.50)) << std::setw(9) << us(wait.percentile(0.99))
                  << std::setw(9) << us(wait.percentile(0.999)) << std::setw(11)
                  << us(held.percentile(0.50)) << std::setw(9) << us(held.percentile(0.99))
                  << std::setw(9) << us(held.percentile(0.999)) << "\n";
        report().histogram("stage_wait_" + stages[s].name, wait);
        report().histogram("stage_held_" + stages[s].name, held);
    }
    std::cout << "    end to end, to the results stage's release: 50% " << std::setprecision(2)
              << us(end_to_end.percentile(0.50)) << ", 99% " << us(end_to_end.percentile(0.99))
              << ", 99.9% " << us(end_to_end.percentile(0.999)) << " (us)\n";
}

// The repeats merge into one histogram so the far tail has samples.
void measure_at(PipelinedExchangeCore& core,
                oeme::bench::StreamSource& source,
                const Options& options,
                std::int64_t rate,
                LatencyHistogram& histogram,
                bool& measuring,
                double& achieved,
                bool trace_first = false) {
    const auto interval_ns = static_cast<std::int64_t>(1'000'000'000.0 / static_cast<double>(rate));
    histogram.reset();

    double total_seconds = 0.0;
    std::size_t total_messages = 0;

    for (std::size_t run = 0; run < options.repeats; ++run) {
        std::vector<OrderCommand> stream =
            source.take(0xBEE + run, options.messages,
                        900'000'000 + static_cast<std::int64_t>(run) * 100'000'000);

        const bool tracing = trace_first && run == 0;
        StageCalibration clock;
        std::vector<std::int64_t> submitted;
        if (tracing) {
            const std::int64_t lo = core.claimed() + 1;
            core.trace_stages(lo, lo + static_cast<std::int64_t>(stream.size()));
            submitted.reserve(stream.size());
            clock.ns0 = now_ns();
            clock.ticks0 = oeme::core::trace_ticks();
        }

        const std::int64_t start = now_ns();
        measuring = true;
        std::int64_t last = -1;

        const auto burst = static_cast<std::int64_t>(options.burst);
        for (std::size_t i = 0; i < stream.size(); ++i) {
            // With bursts, a burst's messages are all due when its first is.
            const auto at = static_cast<std::int64_t>(i);
            const std::int64_t planned = start + (at - at % burst) * interval_ns;

            // Spin, not sleep: a sleep of a microsecond is not a microsecond.
            while (now_ns() < planned) {
            }

            // The planned time, not the actual: this removes coordinated omission, since a late
            // producer's message is already late, and so is every one behind it.
            stream[i].timestamp = planned;
            last = core.submit_client(stream[i]);
            if (tracing) {
                submitted.push_back(planned);
            }
        }
        if (last >= 0) {
            static_cast<void>(core.await(last));
        }
        measuring = false;
        if (tracing) {
            clock.ns1 = now_ns();
            clock.ticks1 = oeme::core::trace_ticks();
            core.stop_tracing();
            report_stages(core, submitted, clock, rate);
        }

        total_seconds += static_cast<double>(now_ns() - start) / 1e9;
        total_messages += stream.size();
    }

    achieved = static_cast<double>(total_messages) / total_seconds / 1'000'000.0;
}

void run_latency(const Options& options, const WorkloadConfig& workload) {
    auto core = make_core(options, workload);
    if (core == nullptr) {
        return;
    }

    LatencyHistogram histogram;

    // kWithL2: any message that carried an L2 snapshot, which grouping asks for periodically.
    enum Class { kPlace, kCancel, kMove, kOther, kWithL2, kClassCount };
    static constexpr std::array<std::string_view, kClassCount> kClassNames = {
        "place", "cancel", "move", "other", "carried L2"};
    std::array<LatencyHistogram, kClassCount> by_class;

    bool measuring = false;

    // On the results thread, once per command: the only writer of the histograms.
    core->set_results_handler([&histogram, &by_class, &measuring](
                                  const OrderCommand& cmd, const oeme::core::EventPoolView&) {
        if (!measuring) {
            return;
        }
        const std::int64_t latency = now_ns() - cmd.timestamp;
        histogram.record(latency);

        switch (cmd.command) {
        case oeme::core::OrderCommandType::PLACE_ORDER:
            by_class[kPlace].record(latency);
            break;
        case oeme::core::OrderCommandType::CANCEL_ORDER:
            by_class[kCancel].record(latency);
            break;
        case oeme::core::OrderCommandType::MOVE_ORDER:
            by_class[kMove].record(latency);
            break;
        default:
            by_class[kOther].record(latency);
            break;
        }

        // Crosses the classes above rather than joining them.
        if (cmd.market_data != nullptr) {
            by_class[kWithL2].record(latency);
        }
    });
    core->start();
    if (!pin_producer(options)) {
        core->stop();
        return;
    }

    submit_all(*core, oeme::bench::accounts(workload));
    if (options.balance) {
        submit_all(*core,
                   oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards));
    }
    oeme::bench::StreamSource source{workload};
    for (std::size_t cycle = 0; cycle < options.warmup_cycles; ++cycle) {
        submit_all(*core, source.take(0xA11CE + cycle, options.messages,
                                      1 + static_cast<std::int64_t>(cycle) * 100'000'000));
    }
    if (source.venue() != nullptr) {
        describe_venue(*source.venue(), workload);
    }

    static constexpr std::array<std::int64_t, 10> kRamp = {
        125'000,   250'000,   500'000,   1'000'000, 2'000'000,
        3'000'000, 4'000'000, 5'000'000, 6'000'000, 7'000'000};

    std::vector<std::int64_t> rates;
    if (options.ramp) {
        rates.assign(kRamp.begin(), kRamp.end());
    } else {
        rates.push_back(options.rate);
    }

    std::cout << "  rate      achieved      50%      90%      95%      99%    99.9%   99.99%"
              << "    worst\n";

    const auto microseconds = [](std::int64_t nanos) {
        return static_cast<double>(nanos) / 1'000.0;
    };

    // From the first, slowest rate, where a tail is a signal rather than a queue.
    std::array<LatencyHistogram, kClassCount> first_breakdown;
    std::int64_t breakdown_rate = 0;

    for (const std::int64_t rate : rates) {
        double achieved = 0.0;
        for (LatencyHistogram& one : by_class) {
            one.reset();
        }
        measure_at(*core, source, options, rate, histogram, measuring, achieved,
                   options.stages && rate == rates.front());

        if (breakdown_rate == 0) {
            breakdown_rate = rate;
            for (std::size_t c = 0; c < kClassCount; ++c) {
                first_breakdown[c] = by_class[c];
            }
        }

        std::cout << "  " << std::setw(5) << std::fixed << std::setprecision(0)
                  << static_cast<double>(rate) / 1'000.0 << "K" << std::setw(10)
                  << std::setprecision(0) << achieved * 1'000.0 << "K" << std::setprecision(1)
                  << std::setw(8) << microseconds(histogram.percentile(0.50)) << std::setw(9)
                  << microseconds(histogram.percentile(0.90)) << std::setw(9)
                  << microseconds(histogram.percentile(0.95)) << std::setw(9)
                  << microseconds(histogram.percentile(0.99)) << std::setw(9)
                  << microseconds(histogram.percentile(0.999)) << std::setw(9)
                  << microseconds(histogram.percentile(0.9999)) << std::setw(9)
                  << microseconds(histogram.max()) << "  (us)\n";

        report().histogram("pipeline_" + std::to_string(rate), histogram);
        report().run("latency_p50_us", static_cast<std::size_t>(rate),
                     microseconds(histogram.percentile(0.50)), "us_at_rate");
        report().run("latency_p99_us", static_cast<std::size_t>(rate),
                     microseconds(histogram.percentile(0.99)), "us_at_rate");
        report().run("latency_p999_us", static_cast<std::size_t>(rate),
                     microseconds(histogram.percentile(0.999)), "us_at_rate");
        if (rate == rates.front()) { // the criteria name the first rate's
            record_latency(histogram);
            report().measure("achieved_per_s", achieved * 1e6);
            report().answers(core->answer_counts());
        }
        report_targets("pipeline_at_" + std::to_string(rate), histogram,
                       {{0.50, 1'000}, {0.99, 5'000}, {0.999, 10'000}});

        if (histogram.percentile(0.50) > 10'000'000) {
            std::cout << "  (median past 10 ms: the ramp stops here)\n";
            break;
        }
    }

    if (breakdown_rate != 0 && first_breakdown[kPlace].count() != 0) {
        std::cout << "\n  at " << std::setprecision(0)
                  << static_cast<double>(breakdown_rate) / 1'000.0
                  << "K, by command class        count      50%      99%    99.9%    worst\n";
        for (std::size_t i = 0; i < kClassCount; ++i) {
            const LatencyHistogram& one = first_breakdown[i];
            if (one.count() == 0) {
                continue;
            }
            std::cout << "  " << std::left << std::setw(26) << kClassNames[i] << std::right
                      << std::setw(9) << one.count() << std::setprecision(1) << std::setw(9)
                      << microseconds(one.percentile(0.50)) << std::setw(9)
                      << microseconds(one.percentile(0.99)) << std::setw(9)
                      << microseconds(one.percentile(0.999)) << std::setw(9)
                      << microseconds(one.max()) << "  (us)\n";
        }
    }

    report_replication(*core, true);
    report_frame_hub(options);
    if (!valid(*core)) {
        std::cout << "  INVALID -- the numbers above mean nothing\n";
    }
    core->stop();
    if (core->journal_syncs() > 0) {
        std::cout << "  journal (whole run) " << core->journal_syncs() << " syncs for "
                  << core->journal_blocks() << " blocks, " << std::fixed << std::setprecision(1)
                  << static_cast<double>(core->journal_blocks())
                         / static_cast<double>(core->journal_syncs())
                  << " a sync\n";
    }
}

} // namespace

[[nodiscard]] double peak_memory_mib() {
    rusage usage{};
    if (::getrusage(RUSAGE_SELF, &usage) != 0) {
        return 0.0;
    }
    return static_cast<double>(usage.ru_maxrss) / 1024.0;
}

[[nodiscard]] std::string huge_page_setting() {
    std::ifstream file{"/sys/kernel/mm/transparent_hugepage/enabled"};
    std::string modes;
    std::getline(file, modes);
    const std::size_t open = modes.find('[');
    const std::size_t close = modes.find(']');
    const std::string mode = open != std::string::npos && close != std::string::npos && close > open
                                 ? modes.substr(open + 1, close - open - 1)
                                 : std::string{"unknown"};

    const char* tunables = std::getenv("GLIBC_TUNABLES");
    const std::string_view told{tunables != nullptr ? tunables : ""};
    const bool asks = told.find("glibc.malloc.hugetlb=1") != std::string_view::npos
                      || told.find("glibc.malloc.hugetlb=2") != std::string_view::npos;

    if (mode == "always") {
        return "on for everything (transparent huge pages: always)";
    }
    if (mode == "madvise") {
        return asks ? "on (madvise, and GLIBC_TUNABLES has malloc ask)"
                    : "OFF: madvise, and malloc does not ask -- "
                      "export GLIBC_TUNABLES=glibc.malloc.hugetlb=1";
    }
    return "OFF (transparent huge pages: " + mode + ")";
}

std::string minutes_path_for(const std::string& json_path) {
    const std::string stem =
        json_path.ends_with(".json") ? json_path.substr(0, json_path.size() - 5) : json_path;
    return stem + ".minutes.jsonl";
}

double resident_mib() {
    std::ifstream statm{"/proc/self/statm"};
    long pages = 0;
    long resident = 0;
    statm >> pages >> resident;
    return static_cast<double>(resident) * static_cast<double>(::sysconf(_SC_PAGESIZE))
           / (1024.0 * 1024.0);
}

constexpr int kGeneratorCpu = 2;

// A core thread on the generator's CPU makes the run measure the generator, not the core.
[[nodiscard]] bool shares_generator_cpu(const Options& options) {
    const auto has = [](const std::vector<int>& cpus) {
        return std::find(cpus.begin(), cpus.end(), kGeneratorCpu) != cpus.end();
    };
    return has(options.node.pipeline.pinned_cpus) || has(options.node.pipeline.compress_cpus)
           || options.node.pipeline.flush_cpu == kGeneratorCpu
           || options.node.pipeline.sync_cpu == kGeneratorCpu
           || options.node.pipeline.replica_cpu == kGeneratorCpu;
}

void run_soak(const Options& options, const WorkloadConfig& workload) {
    auto core = make_core(options, workload);
    if (core == nullptr) {
        return;
    }
    const auto minutes = static_cast<std::size_t>((options.duration + 59) / 60);
    std::vector<LatencyHistogram> per_minute(minutes + 1);
    LatencyHistogram whole;
    std::atomic<std::int64_t> origin{0};
    bool measuring = false;
    core->set_results_handler([&](const OrderCommand& cmd, const oeme::core::EventPoolView&) {
        if (!measuring) {
            return;
        }
        const std::int64_t latency = now_ns() - cmd.timestamp;
        const auto minute = static_cast<std::size_t>(
            (cmd.timestamp - origin.load(std::memory_order_relaxed)) / 60'000'000'000LL);
        per_minute[std::min(minute, minutes)].record(latency);
        whole.record(latency);
    });
    core->start();
    if (!pin_producer(options)) {
        core->stop();
        return;
    }
    submit_all(*core, oeme::bench::accounts(workload));
    if (options.balance) {
        submit_all(*core,
                   oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards));
    }

    // A chunk stays under malloc's mmap threshold and the heap is never trimmed: a chunk mapped and
    // unmapped each time shoots down the TLB on every CPU of the process, the stages' included.
    constexpr std::size_t kChunk = 100'000;
    constexpr std::size_t kAhead = 30;
    static_cast<void>(::mallopt(M_MMAP_THRESHOLD, 32 * 1024 * 1024));
    static_cast<void>(::mallopt(M_TRIM_THRESHOLD, std::numeric_limits<int>::max()));
    oeme::bench::StreamSource source{workload};
    std::mutex lock;
    std::condition_variable changed;
    std::deque<std::vector<OrderCommand>> ready;
    bool done = false;
    std::thread generator{[&] {
        static_cast<void>(pin_this_thread(kGeneratorCpu));
        while (true) {
            std::vector<OrderCommand> chunk = source.take(0x50AC, kChunk, 1);
            std::unique_lock guard{lock};
            changed.wait(guard, [&] { return done || ready.size() < kAhead; });
            if (done) {
                return;
            }
            ready.push_back(std::move(chunk));
            changed.notify_all();
        }
    }};
    const auto next_chunk = [&] {
        std::unique_lock guard{lock};
        changed.wait(guard, [&] { return !ready.empty(); });
        std::vector<OrderCommand> chunk = std::move(ready.front());
        ready.pop_front();
        changed.notify_all();
        return chunk;
    };
    // Warm up unmeasured and unpaced; the clock starts once the generator is fully ahead.
    for (std::size_t chunk = 0; chunk < options.warmup_cycles * 10; ++chunk) {
        submit_all(*core, next_chunk());
    }
    {
        std::unique_lock guard{lock};
        changed.wait(guard, [&] { return ready.size() == kAhead; });
    }

    std::cout << "  " << options.duration << " s at " << options.rate
              << " a second, the stream generated as it goes\n"
              << "  minute  achieved   behind    50%      99%    99.9%   99.99%    worst   resident"
              << (jitter() != nullptr ? "    pauses  longest" : "") << "\n";
    std::int64_t interval_ns =
        static_cast<std::int64_t>(1'000'000'000.0 / static_cast<double>(options.rate));
    std::int64_t base_offset = 0;
    std::int64_t scheduled = 0;
    std::int64_t burst_left = 0;
    std::int64_t burst_offset = 0;
    const std::int64_t start = now_ns();
    origin.store(start, std::memory_order_relaxed);
    const std::int64_t end = start + options.duration * 1'000'000'000LL;
    measuring = true;
    std::int64_t last = -1;
    std::int64_t worst_behind = 0;
    std::vector<double> resident(minutes + 1, 0.0);
    std::vector<oeme::core::JitterMonitor::Window> pauses(minutes + 1);
    if (jitter() != nullptr) {
        static_cast<void>(jitter()->take_window());
    }
    std::vector<std::int64_t> sent(minutes + 1, 0);
    std::vector<std::int64_t> behind(minutes + 1, 0);
    std::size_t minute_seen = 0;
    // A hold moves the schedule later by `paused`, so no command counts as late for it.
    std::int64_t paused = 0;
    struct Probe {
        std::size_t minute;
        std::optional<bool> agreed;
        double ms;
    };
    std::vector<Probe> probes;
    const bool probing = core->replicator() != nullptr && options.probe_minutes > 0;
    const auto hold = [&](auto&& what) {
        const std::int64_t stopped = now_ns();
        if (last >= 0) {
            static_cast<void>(core->await(last));
        }
        measuring = false;
        what();
        paused += now_ns() - stopped;
        origin.store(start + paused, std::memory_order_relaxed);
        measuring = true;
    };

    // A minute is written once results passed its last command, so nothing records into it.
    std::vector<std::int64_t> last_of_minute(minutes + 1, -1);
    std::size_t minutes_written = 0;
    const auto us = [](std::int64_t nanos) { return static_cast<double>(nanos) / 1'000.0; };
    const auto write_minutes = [&](std::size_t upto) {
        const std::int64_t answered = core->stage_positions().results;
        while (minutes_written < upto && minutes_written < minutes
               && last_of_minute[minutes_written] <= answered) {
            const std::size_t m = minutes_written++;
            const LatencyHistogram& h = per_minute[m];
            const double length = m + 1 < minutes ? 60.0
                                                  : static_cast<double>(options.duration)
                                                        - 60.0 * static_cast<double>(m);
            using oeme::bench::json_number;
            std::string line = "{\"minute\": " + std::to_string(m + 1) + ", \"commands\": "
                               + std::to_string(sent[m]) + ", \"achieved_per_s\": "
                               + json_number(static_cast<double>(sent[m]) / length)
                               + ", \"behind_us\": " + json_number(us(behind[m]))
                               + ", \"latency_p50_us\": " + json_number(us(h.percentile(0.50)))
                               + ", \"latency_p99_us\": " + json_number(us(h.percentile(0.99)))
                               + ", \"latency_p999_us\": " + json_number(us(h.percentile(0.999)))
                               + ", \"latency_p9999_us\": " + json_number(us(h.percentile(0.9999)))
                               + ", \"latency_worst_us\": " + json_number(us(h.percentile(1.0)))
                               + ", \"resident_mib\": " + json_number(resident[m]);
            if (jitter() != nullptr) {
                line += ", \"pauses\": " + std::to_string(pauses[m].pauses)
                        + ", \"longest_gap_us\": "
                        + json_number(us(static_cast<std::int64_t>(pauses[m].max_ns)));
            }
            report().minute(line + "}");
        }
    };

    const std::vector<oeme::bench::TimelineStep>& timeline = options.timeline;
    std::size_t next_step = 0;
    std::int64_t snapshot_id = 1'000; // past kRecoverySnapshot's
    double snapshot_pause_ms = -1.0;
    std::int64_t timeline_failed = 0;
    std::int64_t balances_changed = 0;
    std::int64_t probes_disagreed = 0;
    const auto perform = [&](const oeme::bench::TimelineStep& step) {
        const std::int64_t began = now_ns();
        bool ok = true;
        std::string detail;
        const auto service = [&](OrderCommandType type, std::int64_t place, auto fill) {
            OrderCommand cmd{};
            cmd.command = type;
            cmd.symbol = workload.symbol_id + static_cast<std::int32_t>(place);
            fill(cmd);
            cmd.timestamp = now_ns();
            last = core->submit_service(cmd);
            detail = "sent";
        };
        const std::string& a = step.action;
        if (a == "snapshot") {
            const CommandResultCode code = core->snapshot(snapshot_id++, now_ns());
            ok = code == CommandResultCode::SUCCESS;
            detail = std::string{oeme::core::name(code)};
            snapshot_pause_ms =
                std::max(snapshot_pause_ms, static_cast<double>(now_ns() - began) / 1e6);
        } else if (a == "halt" || a == "resume") {
            service(OrderCommandType::SET_SYMBOL_STATUS, step.symbol, [&](OrderCommand& c) {
                c.size = static_cast<std::int64_t>(a == "halt" ? oeme::core::SymbolStatus::HALTED
                                                               : oeme::core::SymbolStatus::TRADING);
            });
        } else if (a == "move_symbol") {
            service(OrderCommandType::MOVE_SYMBOL, step.symbol,
                    [&](OrderCommand& c) { c.size = step.shard; });
        } else if (a == "cancel_account") {
            service(OrderCommandType::CANCEL_ACCOUNT_ORDERS, 0, [&](OrderCommand& c) {
                c.symbol = 0;
                c.uid = workload.first_uid + step.user;
            });
        } else if (a == "cancel_symbol") {
            service(OrderCommandType::CANCEL_SYMBOL_ORDERS, step.symbol, [](OrderCommand&) {});
        } else if (a == "set_mark_price") {
            service(OrderCommandType::SET_MARK_PRICE, step.symbol,
                    [&](OrderCommand& c) { c.price = step.price; });
        } else if (a == "rate") {
            base_offset = static_cast<std::int64_t>(step.at_s * 1e9);
            scheduled = 0;
            interval_ns =
                static_cast<std::int64_t>(1'000'000'000.0 / static_cast<double>(step.rate));
            detail = std::to_string(step.rate) + " a second";
        } else if (a == "burst") {
            burst_left = step.count;
            burst_offset = static_cast<std::int64_t>(step.at_s * 1e9);
            detail = std::to_string(step.count) + " at once";
        } else if (a == "probe") {
            hold([&] {
                double ms = 0.0;
                const std::optional<bool> agreed = probe_standby(*core, ms);
                ok = agreed.value_or(false);
                detail = !agreed.has_value() ? "no answer" : *agreed ? "agrees" : "disagrees";
                probes_disagreed += ok ? 0 : 1;
            });
        } else if (a == "check_balances") {
            hold([&] {
                const std::optional<oeme::core::TotalCurrencyBalanceReport> totals =
                    core->total_balance_report();
                ok = totals.has_value()
                     && !oeme::core::MoneyCheck::check_totals(*totals).has_value();
                detail = !totals.has_value() ? "no answer"
                         : ok                ? "every total holds"
                                             : "a total changed";
                balances_changed += ok ? 0 : 1;
            });
        }
        timeline_failed += ok ? 0 : 1;
        report().step("{\"at_s\": " + oeme::bench::json_number(step.at_s)
                      + ", \"action\": " + oeme::bench::json_string(a) + ", \"done_at_s\": "
                      + oeme::bench::json_number(static_cast<double>(began - start - paused) / 1e9)
                      + ", \"took_ms\": "
                      + oeme::bench::json_number(static_cast<double>(now_ns() - began) / 1e6)
                      + ", \"ok\": " + (ok ? "true" : "false")
                      + ", \"detail\": " + oeme::bench::json_string(detail) + "}");
        std::cout << "  at " << std::fixed << std::setprecision(1) << step.at_s << " s: " << a
                  << ", " << detail << (ok ? "" : " -- FAILED") << "\n";
    };

    while (true) {
        std::vector<OrderCommand> chunk = next_chunk();
        bool over = false;
        for (OrderCommand& cmd : chunk) {
            std::int64_t offset = 0;
            if (burst_left > 0) {
                offset = burst_offset;
            } else {
                offset = base_offset
                         + (scheduled - scheduled % static_cast<std::int64_t>(options.burst))
                               * interval_ns;
            }
            if (start + offset >= end) {
                over = true;
                break;
            }
            while (next_step < timeline.size()
                   && static_cast<std::int64_t>(timeline[next_step].at_s * 1e9) <= offset) {
                // At its time, not when the producer, ahead of the schedule, gets there.
                const std::int64_t due =
                    start + paused + static_cast<std::int64_t>(timeline[next_step].at_s * 1e9);
                while (now_ns() < due) {
                }
                perform(timeline[next_step++]);
                // A rate or a burst replans this very command.
                offset =
                    burst_left > 0
                        ? burst_offset
                        : base_offset
                              + (scheduled - scheduled % static_cast<std::int64_t>(options.burst))
                                    * interval_ns;
            }
            const auto minute =
                std::min(static_cast<std::size_t>(offset / 60'000'000'000LL), minutes);
            if (minute != minute_seen) {
                resident[minute_seen] = resident_mib();
                if (jitter() != nullptr) {
                    pauses[minute_seen] = jitter()->take_window();
                }
                last_of_minute[minute_seen] = last;
                minute_seen = minute;
                write_minutes(minute);
                if (probing && minute % static_cast<std::size_t>(options.probe_minutes) == 0
                    && core->replicator()->connected()) {
                    hold([&] {
                        double ms = 0.0;
                        const std::optional<bool> agreed = probe_standby(*core, ms);
                        probes.push_back(Probe{minute, agreed, ms});
                        probes_disagreed += agreed.value_or(false) ? 0 : 1;
                    });
                }
            }
            const std::int64_t planned = start + paused + offset;
            std::int64_t now = now_ns();
            while (now < planned) {
                now = now_ns();
            }
            behind[minute] = std::max(behind[minute], now - planned);
            worst_behind = std::max(worst_behind, now - planned);
            ++sent[minute];
            cmd.timestamp = planned;
            last = core->submit_client(cmd);
            if (burst_left > 0) {
                --burst_left;
            } else {
                ++scheduled;
            }
        }
        if (over) {
            break;
        }
    }
    // When the last command went: later than the schedule's end when the producer fell behind.
    const std::int64_t sending_ended = now_ns();
    if (last >= 0) {
        static_cast<void>(core->await(last));
    }
    measuring = false;
    resident[minute_seen] = resident_mib();
    if (jitter() != nullptr) {
        pauses[minute_seen] = jitter()->take_window();
    }
    last_of_minute[minute_seen] = last;
    write_minutes(minutes);
    {
        std::lock_guard guard{lock};
        done = true;
    }
    changed.notify_all();
    generator.join();

    for (std::size_t m = 0; m < minutes; ++m) {
        const LatencyHistogram& h = per_minute[m];
        std::cout << std::fixed << std::setw(8) << m + 1 << std::setw(9) << std::setprecision(0)
                  << static_cast<double>(sent[m]) / 60.0 / 1'000.0 << "K" << std::setw(8)
                  << std::setprecision(1) << us(behind[m]) << std::setw(9) << us(h.percentile(0.50))
                  << std::setw(9) << us(h.percentile(0.99)) << std::setw(9)
                  << us(h.percentile(0.999)) << std::setw(9) << us(h.percentile(0.9999))
                  << std::setw(9) << us(h.percentile(1.0)) << std::setw(9) << std::setprecision(0)
                  << resident[m] << " MiB";
        if (jitter() != nullptr) {
            std::cout << std::setw(8) << pauses[m].pauses << std::setw(9) << std::setprecision(1)
                      << us(pauses[m].max_ns);
        }
        std::cout << "\n";
    }
    report().histogram("soak_whole", whole);
    std::cout << "  whole run: " << whole.count() << " commands, 50% " << std::setprecision(1)
              << us(whole.percentile(0.50)) << ", 99% " << us(whole.percentile(0.99)) << ", 99.9% "
              << us(whole.percentile(0.999)) << ", 99.99% " << us(whole.percentile(0.9999))
              << ", worst " << us(whole.percentile(1.0)) << " us; producer at worst "
              << us(worst_behind) << " us behind\n";
    for (const Probe& probe : probes) {
        std::cout << "  probe at minute " << probe.minute << ": the standby "
                  << (!probe.agreed.has_value() ? "DID NOT ANSWER"
                      : *probe.agreed           ? "agrees"
                                                : "DISAGREES")
                  << ", " << std::setprecision(1) << probe.ms << " ms\n";
    }
    report_replication(*core, true);
    report_frame_hub(options);
    const bool is_valid = valid(*core);
    if (!is_valid) {
        std::cout << "  INVALID -- the numbers above mean nothing\n";
    }

    std::int64_t total = 0;
    for (const std::int64_t n : sent) {
        total += n;
    }
    oeme::bench::Report& r = report();
    record_latency(whole);
    r.measure("commands", static_cast<double>(total));
    // Over the time the sending took, holds left out, so a producer that fell behind achieves less.
    const double sending_s =
        static_cast<double>(std::max<std::int64_t>(sending_ended - start - paused, 1)) / 1e9;
    r.measure("achieved_per_s", static_cast<double>(total)
                                    / std::max(sending_s, static_cast<double>(options.duration)));
    r.measure("behind_worst_us", us(worst_behind));
    r.measure("resident_growth_mib", minutes >= 2 ? resident[minutes - 1] - resident[0] : 0.0);
    r.measure("timeline_failed", static_cast<double>(timeline_failed));
    r.measure("balances_changed", static_cast<double>(balances_changed));
    r.measure("probes_disagreed", static_cast<double>(probes_disagreed));
    if (snapshot_pause_ms >= 0.0) {
        r.measure("snapshot_pause_ms", snapshot_pause_ms);
    }
    r.measure("stage_failed", core->failed() ? 1.0 : 0.0);
    r.measure("invalid", is_valid ? 0.0 : 1.0);
    r.answers(core->answer_counts());
    core->stop();
}

void retain_snapshots(oeme::core::FileSnapshotStorage& store, std::int64_t keep) {
    std::vector<std::int64_t> ids = store.snapshot_ids(oeme::core::SnapshotModule::DESCRIPTOR, 0);
    std::ranges::sort(ids);
    while (static_cast<std::int64_t>(ids.size()) > keep) {
        const std::int64_t id = ids.front();
        ids.erase(ids.begin());
        for (const std::int32_t partition : store.journal_partitions(id)) {
            static_cast<void>(store.drop_journal_partition(id, partition));
        }
        static_cast<void>(store.drop_snapshot(id));
    }
    if (!ids.empty()) {
        for (const std::int64_t id :
             store.snapshot_ids(oeme::core::SnapshotModule::RISK_ENGINE, 0)) {
            if (id < ids.front()) {
                static_cast<void>(store.drop_snapshot(id));
            }
        }
    }
}

double median_of(std::vector<double> values) {
    if (values.empty()) {
        return 0.0;
    }
    std::ranges::sort(values);
    return values[values.size() / 2];
}

// Lap 0 is the warm-up; every later lap must be answered as the one before, result for result.
void run_tape_soak(const Options& options, const WorkloadConfig& workload) {
    namespace tape = oeme::bench::tape;
    oeme::bench::Report& r = report();
    tape::TapeSpec spec;
    spec.workload = workload;
    spec.seed = static_cast<std::uint64_t>(options.tape_seed);
    spec.commands = options.tape_commands > 0 ? options.tape_commands : options.rate * 300;
    spec.standing_share = options.tape_standing;
    if (const std::string why = tape::refusal(spec); !why.empty()) {
        std::cerr << "tape: " << why << "\n";
        r.measure("invalid", 1.0);
        return;
    }
    std::error_code made;
    std::filesystem::create_directories(options.tape_dir, made);
    const std::string path =
        (std::filesystem::path{options.tape_dir} / tape::file_name(spec)).string();
    std::string error;
    std::unique_ptr<tape::TapeFile> file = tape::TapeFile::open(path, options.tape_memory, error);
    if (file == nullptr) {
        const unsigned threads = options.tape_generators > 0
                                     ? static_cast<unsigned>(options.tape_generators)
                                     : std::max(1U, std::thread::hardware_concurrency());
        std::cout << "  generating the tape: " << spec.commands << " commands a lap on " << threads
                  << " threads, into " << path << "\n";
        const tape::WriteResult written = tape::write_tape(spec, path, threads, &std::cout);
        if (!written.ok) {
            std::cerr << "tape: " << written.error << "\n";
            r.measure("invalid", 1.0);
            return;
        }
        std::cout << std::fixed << std::setprecision(2)
                  << "  tape written: " << static_cast<double>(written.bytes) / 1e9 << " GB, "
                  << static_cast<double>(written.bytes) / static_cast<double>(spec.commands)
                  << " bytes a command, in " << std::setprecision(0) << written.seconds << " s\n";
        r.add_number("tape_generated_s", written.seconds);
        file = tape::TapeFile::open(path, options.tape_memory, error);
        if (file == nullptr) {
            std::cerr << "tape: " << error << "\n";
            r.measure("invalid", 1.0);
            return;
        }
    }
    r.add("tape", path);
    r.add_number("tape_commands", static_cast<double>(spec.commands));
    r.add_number("tape_bytes", static_cast<double>(file->bytes()));
    std::cout << std::fixed << "  tape " << path << ": " << spec.commands << " commands a lap, "
              << file->frames() << " frames, " << std::setprecision(2)
              << static_cast<double>(file->bytes()) / 1e9 << " GB"
              << (options.tape_memory ? ", in memory" : ", mapped") << "\n";

    auto core = make_core(options, workload);
    if (core == nullptr) {
        return;
    }
    const bool paced = options.rate > 0;
    const auto minutes = static_cast<std::size_t>((options.duration + 59) / 60);
    std::vector<LatencyHistogram> per_minute(paced ? minutes + 1 : 0);
    LatencyHistogram whole;
    std::atomic<std::int64_t> origin{0};
    std::atomic<bool> measuring{false};
    if (paced) {
        core->set_results_handler([&](const OrderCommand& cmd, const oeme::core::EventPoolView&) {
            if (!measuring.load(std::memory_order_relaxed)) {
                return;
            }
            const std::int64_t latency = now_ns() - cmd.timestamp;
            const auto minute = static_cast<std::size_t>(
                (cmd.timestamp - origin.load(std::memory_order_relaxed)) / 60'000'000'000LL);
            per_minute[std::min(minute, minutes)].record(latency);
            whole.record(latency);
        });
    }
    core->start();
    if (!pin_producer(options)) {
        core->stop();
        return;
    }
    const std::size_t step = std::max<std::size_t>(options.batch, 1);
    submit_all(*core, oeme::bench::accounts(workload), step);
    if (options.balance) {
        submit_all(*core,
                   oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards));
    }
    submit_all(*core, file->standing(), step);

    using Counts = oeme::core::AnswerCounts;
    const std::array kinds{Counts::command_index(OrderCommandType::PLACE_ORDER),
                           Counts::command_index(OrderCommandType::CANCEL_ORDER),
                           Counts::command_index(OrderCommandType::MOVE_ORDER),
                           Counts::command_index(OrderCommandType::INCREASE_ORDER)};
    const auto cells = [&] {
        std::vector<std::uint64_t> out;
        out.reserve(kinds.size() * Counts::kResults);
        for (const std::size_t kind : kinds) {
            for (std::size_t result = 0; result < Counts::kResults; ++result) {
                out.push_back(core->answer_counts().at(kind, result));
            }
        }
        return out;
    };

    tape::TapePlayer player{*file, static_cast<unsigned>(options.tape_decoders), options.tape_cpus};
    std::int64_t last = -1;
    const auto send = [&](std::span<const OrderCommand> commands) {
        if (step == 1) {
            for (const OrderCommand& cmd : commands) {
                last = core->submit_service(cmd);
            }
            return;
        }
        for (std::size_t at = 0; at < commands.size(); at += step) {
            last = core->submit_service(commands.subspan(at, std::min(step, commands.size() - at)));
        }
    };

    const std::int64_t warm_began = now_ns();
    bool broken = false;
    while (true) {
        const tape::TapePlayer::Batch batch = player.next();
        if (player.failed()) {
            broken = true;
            break;
        }
        send(batch.commands);
        if (batch.lap_end) {
            break;
        }
    }
    if (last >= 0) {
        static_cast<void>(core->await(last));
    }
    std::cout << std::fixed << "  warm-up: lap 0 in " << std::setprecision(1)
              << static_cast<double>(now_ns() - warm_began) / 1e9 << " s\n";
    tape::LapCheck lap_check{cells()};

    std::cout << "  " << options.duration << " s from the tape, "
              << (paced ? std::to_string(options.rate) + " a second" : std::string{"unpaced"})
              << "\n"
              << "  minute  achieved"
              << (paced ? "   behind    50%      99%    99.9%    worst" : "") << "   resident"
              << (jitter() != nullptr ? "    pauses  longest" : "") << "\n";
    const std::int64_t start = now_ns();
    const std::int64_t end = start + options.duration * 1'000'000'000LL;
    std::int64_t paused = 0;
    origin.store(start, std::memory_order_relaxed);
    const std::int64_t interval_ns =
        paced ? std::max<std::int64_t>(1'000'000'000LL / options.rate, 1) : 0;
    std::int64_t scheduled = 0;
    std::vector<std::int64_t> sent(minutes + 1, 0);
    std::vector<std::int64_t> behind(minutes + 1, 0);
    std::vector<double> resident(minutes + 1, 0.0);
    std::vector<oeme::core::JitterMonitor::Window> pauses(minutes + 1);
    std::vector<std::int64_t> last_of_minute(minutes + 1, -1);
    if (jitter() != nullptr) {
        static_cast<void>(jitter()->take_window());
    }
    std::size_t minute_seen = 0;
    std::size_t minutes_written = 0;
    std::int64_t worst_behind = 0;
    std::vector<OrderCommand> stamped(step);
    measuring.store(true, std::memory_order_relaxed);

    // The schedule moves later by the hold's time, so nothing counts as late for it.
    const auto hold = [&](auto&& what) {
        const std::int64_t stopped = now_ns();
        if (last >= 0) {
            static_cast<void>(core->await(last));
        }
        measuring.store(false, std::memory_order_relaxed);
        what();
        paused += now_ns() - stopped;
        origin.store(start + paused, std::memory_order_relaxed);
        measuring.store(true, std::memory_order_relaxed);
    };

    const auto us = [](std::int64_t nanos) { return static_cast<double>(nanos) / 1'000.0; };
    const auto write_minutes = [&](std::size_t upto) {
        const std::int64_t answered = core->stage_positions().results;
        while (minutes_written < upto && minutes_written < minutes
               && last_of_minute[minutes_written] <= answered) {
            const std::size_t m = minutes_written++;
            const double length = m + 1 < minutes ? 60.0
                                                  : static_cast<double>(options.duration)
                                                        - 60.0 * static_cast<double>(m);
            using oeme::bench::json_number;
            std::string line = "{\"minute\": " + std::to_string(m + 1) + ", \"commands\": "
                               + std::to_string(sent[m]) + ", \"achieved_per_s\": "
                               + json_number(static_cast<double>(sent[m]) / length);
            if (paced) {
                const LatencyHistogram& h = per_minute[m];
                line += ", \"behind_us\": " + json_number(us(behind[m]))
                        + ", \"latency_p50_us\": " + json_number(us(h.percentile(0.50)))
                        + ", \"latency_p99_us\": " + json_number(us(h.percentile(0.99)))
                        + ", \"latency_p999_us\": " + json_number(us(h.percentile(0.999)))
                        + ", \"latency_worst_us\": " + json_number(us(h.percentile(1.0)));
            }
            line += ", \"resident_mib\": " + json_number(resident[m]);
            if (jitter() != nullptr) {
                line += ", \"pauses\": " + std::to_string(pauses[m].pauses)
                        + ", \"longest_gap_us\": "
                        + json_number(us(static_cast<std::int64_t>(pauses[m].max_ns)));
            }
            report().minute(line + "}");
            std::cout << std::fixed << std::setw(8) << m + 1 << std::setw(9) << std::setprecision(2)
                      << static_cast<double>(sent[m]) / length / 1e6 << "M";
            if (paced) {
                const LatencyHistogram& h = per_minute[m];
                std::cout << std::setw(8) << std::setprecision(1) << us(behind[m]) << std::setw(9)
                          << us(h.percentile(0.50)) << std::setw(9) << us(h.percentile(0.99))
                          << std::setw(9) << us(h.percentile(0.999)) << std::setw(9)
                          << us(h.percentile(1.0));
            }
            std::cout << std::setw(9) << std::setprecision(0) << resident[m] << " MiB";
            if (jitter() != nullptr) {
                std::cout << std::setw(8) << pauses[m].pauses << std::setw(9)
                          << std::setprecision(1) << us(pauses[m].max_ns);
            }
            std::cout << "\n" << std::flush;
        }
    };
    const auto close_minute = [&](std::size_t minute) {
        resident[minute_seen] = resident_mib();
        if (jitter() != nullptr) {
            pauses[minute_seen] = jitter()->take_window();
        }
        last_of_minute[minute_seen] = last;
        minute_seen = minute;
        write_minutes(minute);
    };

    struct Lap {
        std::int64_t lap;
        double seconds;
        std::uint64_t commands;
        bool same;
    };
    std::vector<Lap> laps;
    std::vector<std::array<std::int64_t, 2>> funds; // each account's base and quote at lap 1's end
    double laps_funded = -1.0;
    std::int64_t lap_began = start;
    std::int64_t first_differed = 0;
    std::int64_t balances_changed = 0;
    std::int64_t balance_checks = 0;
    std::int64_t probes_disagreed = 0;
    std::int64_t snapshots = 0;
    std::int64_t snapshot_failed = 0;
    std::int64_t snapshot_id = 1'000;
    std::int64_t last_snapshot = -1;
    double snapshot_pause_ms = 0.0;
    std::int64_t next_balances = options.balances_every_s;
    std::int64_t next_snapshot = options.snapshot_every_s;
    const bool probing = core->replicator() != nullptr && options.probe_minutes > 0;
    oeme::core::FileSnapshotStorage* const store = bench_storage(options);

    bool over = false;
    while (!over && !broken) {
        const tape::TapePlayer::Batch batch = player.next();
        if (player.failed()) {
            broken = true;
            break;
        }
        for (std::size_t at = 0; at < batch.commands.size() && !over; at += step) {
            const std::span<const OrderCommand> chunk =
                batch.commands.subspan(at, std::min(step, batch.commands.size() - at));
            std::size_t minute = 0;
            if (paced) {
                const std::int64_t offset = scheduled * interval_ns;
                const std::int64_t planned = start + paused + offset;
                if (planned >= end + paused) {
                    over = true;
                    break;
                }
                std::int64_t now = now_ns();
                while (now < planned) {
                    now = now_ns();
                }
                minute = std::min(static_cast<std::size_t>(offset / 60'000'000'000LL), minutes);
                behind[minute] = std::max(behind[minute], now - planned);
                worst_behind = std::max(worst_behind, now - planned);
                std::ranges::copy(chunk, stamped.begin());
                for (std::size_t i = 0; i < chunk.size(); ++i) {
                    stamped[i].timestamp = planned;
                }
                send(std::span<const OrderCommand>{stamped}.first(chunk.size()));
                scheduled += static_cast<std::int64_t>(chunk.size());
            } else {
                const std::int64_t now = now_ns();
                if (now - paused >= end) {
                    over = true;
                    break;
                }
                minute = std::min(
                    static_cast<std::size_t>((now - paused - start) / 60'000'000'000LL), minutes);
                send(chunk);
            }
            if (minute != minute_seen) {
                close_minute(minute);
                if (probing && minute % static_cast<std::size_t>(options.probe_minutes) == 0
                    && core->replicator()->connected()) {
                    hold([&] {
                        double ms = 0.0;
                        const std::optional<bool> agreed = probe_standby(*core, ms);
                        probes_disagreed += agreed.value_or(false) ? 0 : 1;
                        std::cout << "  probe at minute " << minute << ": the standby "
                                  << (!agreed.has_value() ? "DID NOT ANSWER"
                                      : *agreed           ? "agrees"
                                                          : "DISAGREES")
                                  << "\n";
                    });
                }
            }
            sent[minute] += static_cast<std::int64_t>(chunk.size());
        }
        if (over) {
            break;
        }
        const std::int64_t elapsed_s = (now_ns() - start - paused) / 1'000'000'000LL;
        if (options.balances_every_s > 0 && elapsed_s >= next_balances) {
            next_balances += options.balances_every_s;
            hold([&] {
                const std::optional<oeme::core::TotalCurrencyBalanceReport> totals =
                    core->total_balance_report();
                const bool ok = totals.has_value()
                                && !oeme::core::MoneyCheck::check_totals(*totals).has_value();
                ++balance_checks;
                balances_changed += ok ? 0 : 1;
                if (!ok) {
                    std::cout << "  at " << elapsed_s << " s: a currency's total CHANGED\n";
                }
            });
        }
        if (options.snapshot_every_s > 0 && elapsed_s >= next_snapshot && store != nullptr) {
            next_snapshot += options.snapshot_every_s;
            const std::int64_t began = now_ns();
            const CommandResultCode code = core->snapshot(snapshot_id, now_ns());
            snapshot_pause_ms =
                std::max(snapshot_pause_ms, static_cast<double>(now_ns() - began) / 1e6);
            if (code == CommandResultCode::SUCCESS) {
                last_snapshot = snapshot_id;
                ++snapshots;
                retain_snapshots(*store, options.snapshot_keep);
            } else {
                ++snapshot_failed;
                std::cout << "  snapshot " << snapshot_id << " failed: " << oeme::core::name(code)
                          << "\n";
            }
            ++snapshot_id;
        }
        if (batch.lap_end) {
            hold([&] {
                const tape::LapCheck::Lap checked = lap_check.end(cells());
                if (!checked.same && first_differed == 0) {
                    first_differed = batch.lap;
                    for (const std::size_t i : checked.differing) {
                        std::cout << "    " << Counts::command_name(kinds[i / Counts::kResults])
                                  << " " << Counts::result_name(i % Counts::kResults) << ": "
                                  << checked.before[i] << " -> " << checked.now[i] << "\n";
                    }
                }
                const double seconds = static_cast<double>(now_ns() - lap_began) / 1e9;
                laps.push_back(Lap{batch.lap, seconds, checked.commands, checked.same});
                std::cout << "  lap " << batch.lap << ": " << std::setprecision(1) << seconds
                          << " s, " << std::setprecision(2)
                          << static_cast<double>(checked.commands) / seconds / 1e6
                          << " M/s, answers "
                          << (checked.first  ? "counted"
                              : checked.same ? "as the lap before"
                                             : "DIFFER from the lap before")
                          << "\n";
                // Reports scan every book, so only makers and ~1000 other accounts are sampled.
                if (batch.lap == 1 || batch.lap == 2) {
                    const std::int64_t makers = std::max<std::int64_t>(
                        1, static_cast<std::int64_t>(static_cast<double>(workload.users)
                                                     * workload.venue_maker_accounts));
                    std::vector<std::int64_t> sample;
                    for (std::int64_t u = 0; u < std::min(makers, workload.users); ++u) {
                        sample.push_back(u);
                    }
                    const std::int64_t stride =
                        std::max<std::int64_t>(1, (workload.users - makers) / 1'000);
                    for (std::int64_t u = makers; u < workload.users; u += stride) {
                        sample.push_back(u);
                    }
                    std::vector<std::array<std::int64_t, 2>> now_funds(sample.size());
                    for (std::size_t i = 0; i < sample.size(); ++i) {
                        const std::int64_t u = sample[i];
                        const auto user = core->single_user_report(workload.first_uid + u);
                        if (user.has_value()) {
                            const auto in = [&](std::int32_t currency) {
                                const auto it = user->balances.find(currency);
                                return it == user->balances.end() ? std::int64_t{0} : it->second;
                            };
                            now_funds[i] = {in(workload.base_currency),
                                            in(workload.quote_currency)};
                        }
                    }
                    if (batch.lap == 2 && !funds.empty()) {
                        const double fewest = tape::laps_funded(funds, now_funds);
                        laps_funded = fewest;
                        std::cout << "  the funds of " << sample.size() << " accounts last ";
                        if (std::isinf(fewest)) {
                            std::cout << "every lap";
                        } else {
                            std::cout << std::setprecision(0) << fewest << " more laps";
                        }
                        std::cout << " at a lap's drain, " << std::setprecision(1) << seconds
                                  << " s a lap\n";
                        // Once an account runs dry its commands are refused, and the
                        // laps after it differ: say so now rather than hours in.
                        const double left = static_cast<double>(options.duration)
                                            - static_cast<double>(now_ns() - start) / 1e9;
                        if (fewest * seconds < left) {
                            std::cout << "  WARNING: the funds run out about "
                                      << std::setprecision(0) << fewest * seconds / 60.0
                                      << " min from now, before the run ends: raise "
                                         "workload.funding (--funding)\n";
                        }
                    }
                    funds = std::move(now_funds);
                }
            });
            lap_began = now_ns();
        }
    }
    const std::int64_t sending_ended = now_ns();
    if (last >= 0) {
        static_cast<void>(core->await(last));
    }
    measuring.store(false, std::memory_order_relaxed);
    close_minute(minutes);
    write_minutes(minutes);
    if (broken) {
        std::cout << "  the tape could not be decoded: the run stopped\n";
    }

    std::int64_t total = 0;
    for (const std::int64_t n : sent) {
        total += n;
    }
    // The first hour's minutes are the baseline; the drift is the farthest a later
    // minute -- every minute, in a run of an hour or less -- strays from their median.
    const std::size_t whole_minutes = static_cast<std::size_t>(options.duration / 60);
    const std::size_t baseline = std::min<std::size_t>(whole_minutes, 60);
    std::vector<double> rate_minutes;
    std::vector<double> tail_minutes;
    for (std::size_t m = 0; m < baseline; ++m) {
        rate_minutes.push_back(static_cast<double>(sent[m]) / 60.0);
        if (paced) {
            tail_minutes.push_back(us(per_minute[m].percentile(0.999)));
        }
    }
    const double rate_median = median_of(rate_minutes);
    const double tail_median = median_of(tail_minutes);
    double rate_drift = 0.0;
    double tail_drift = 0.0;
    const std::size_t from = whole_minutes > 60 ? 60 : 0;
    for (std::size_t m = from; m < whole_minutes; ++m) {
        if (rate_median > 0.0) {
            rate_drift =
                std::max(rate_drift,
                         std::abs(static_cast<double>(sent[m]) / 60.0 - rate_median) / rate_median);
        }
        if (paced && tail_median > 0.0) {
            tail_drift =
                std::max(tail_drift,
                         std::abs(us(per_minute[m].percentile(0.999)) - tail_median) / tail_median);
        }
    }
    const double resident_base = whole_minutes > 60 ? resident[59] : resident[0];
    const double resident_last = whole_minutes > 0 ? resident[whole_minutes - 1] : resident[0];
    const double sending_s =
        static_cast<double>(std::max<std::int64_t>(sending_ended - start - paused, 1)) / 1e9;
    std::int64_t laps_differed = 0;
    for (const Lap& lap : laps) {
        laps_differed += lap.same ? 0 : 1;
    }
    std::cout << std::setprecision(2) << "  whole run: " << total << " commands, "
              << static_cast<double>(total) / sending_s / 1e6
              << " M/s; a minute's throughput at most " << rate_drift * 100.0
              << "% from the first hour's median"
              << (paced ? "; p99.9 at most " + oeme::bench::json_number(tail_drift * 100.0) + "%"
                        : std::string{})
              << "; " << laps.size() << " laps compared, " << laps_differed
              << " differed; resident " << resident_base << " -> " << resident_last << " MiB\n";
    if (paced) {
        record_latency(whole);
        r.histogram("soak_whole", whole);
        r.measure("behind_worst_us", us(worst_behind));
        r.measure("p999_drift_pct", tail_drift * 100.0);
    }
    r.measure("commands", static_cast<double>(total));
    r.measure("achieved_per_s", static_cast<double>(total) / sending_s);
    r.measure("throughput_drift_pct", rate_drift * 100.0);
    r.measure("resident_growth_pct",
              resident_base > 0.0 ? (resident_last - resident_base) / resident_base * 100.0 : 0.0);
    r.measure("laps", static_cast<double>(laps.size()));
    r.measure("laps_differed", static_cast<double>(laps_differed));
    r.measure("first_lap_differed", static_cast<double>(first_differed));
    if (laps_funded >= 0.0) {
        r.measure("laps_funded", std::isinf(laps_funded) ? 1e12 : laps_funded);
    }
    r.measure("balance_checks", static_cast<double>(balance_checks));
    r.measure("balances_changed", static_cast<double>(balances_changed));
    r.measure("probes_disagreed", static_cast<double>(probes_disagreed));
    r.measure("tape_waits", static_cast<double>(player.waits()));
    r.measure("tape_broken", broken ? 1.0 : 0.0);
    if (options.snapshot_every_s > 0) {
        r.measure("snapshots", static_cast<double>(snapshots));
        r.measure("snapshot_failed", static_cast<double>(snapshot_failed));
        r.measure("snapshot_pause_ms", snapshot_pause_ms);
    }
    report_replication(*core, true);
    const bool is_valid = valid(*core);
    if (!is_valid) {
        std::cout << "  INVALID -- the numbers above mean nothing\n";
    }
    r.measure("stage_failed", core->failed() ? 1.0 : 0.0);
    r.measure("invalid", is_valid ? 0.0 : 1.0);
    r.answers(core->answer_counts());

    if (last_snapshot >= 0) {
        const std::optional<oeme::core::StateHashReport> live = core->state_hash_report();
        core->stop();
        Options plain = options;
        plain.node.pipeline.replication = false;
        auto recovered = make_core(plain, workload);
        const auto began = Clock::now();
        const bool ok = recovered != nullptr && recovered->recover(last_snapshot);
        const double seconds = std::chrono::duration<double>(Clock::now() - began).count();
        std::optional<oeme::core::StateHashReport> again;
        if (ok) {
            recovered->start();
            again = recovered->state_hash_report();
            recovered->stop();
        }
        const bool same = live.has_value() && again.has_value() && live->hashes == again->hashes;
        std::cout << "  recovered from snapshot " << last_snapshot << " and its journal in "
                  << std::setprecision(0) << seconds << " s: the state hash "
                  << (same ? "equals the live core's" : "DIFFERS from the live core's") << "\n";
        r.measure("recovery_s", seconds);
        r.measure("recovered_differs", same ? 0.0 : 1.0);
        return;
    }
    core->stop();
}

void report_memory() {
    const double mib = peak_memory_mib();
    if (mib > 0.0) {
        std::cout << "\n  peak memory   " << std::fixed << std::setprecision(0) << mib
                  << " MiB resident\n";
    }
}

int main(int argc, char** argv) {
    // Line-buffered even into a file, so a run that dies keeps its last lines.
    static_cast<void>(std::setvbuf(stdout, nullptr, _IOLBF, 0));
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    oeme::bench::ParsedOptions parsed = oeme::bench::parse_options(args);
    for (const std::string& error : parsed.errors) {
        std::cerr << error << "\n";
    }
    if (parsed.usage) {
        usage();
    }
    if (!parsed.errors.empty() || parsed.usage) {
        return parsed.errors.empty() ? 0 : 2;
    }
    if (parsed.print) {
        std::cout << oeme::bench::print_options(parsed.options);
        return 0;
    }
    if (parsed.json) {
        std::cout << oeme::bench::bench_settings_json();
        return 0;
    }
    if (parsed.options.scenario_runner != "oeme_bench") {
        std::cerr << "scenario " << parsed.options.scenario_name << " is run by "
                  << parsed.options.scenario_runner << "\n";
        return 2;
    }
    if (parsed.table) {
        std::cout << oeme::bench::bench_settings_markdown();
        return 0;
    }
    const Options& options = parsed.options;
    static_cast<void>(startup_cpus()); // read before anything narrows it

    std::unique_ptr<oeme::core::JitterMonitor> jitter_thread;
    if (options.node.jitter) {
        jitter_thread =
            std::make_unique<oeme::core::JitterMonitor>(oeme::core::JitterMonitor::Config{
                .cpu = options.node.jitter_cpu,
                .threshold = std::chrono::nanoseconds{options.node.jitter_threshold_ns},
                .interval = std::chrono::milliseconds{options.node.jitter_interval_ms}});
        if (!jitter_thread->start()) {
            std::cerr << jitter_thread->failure() << "\n";
            return 2;
        }
        jitter() = jitter_thread.get();
        std::cout << "jitter thread on "
                  << (options.node.jitter_cpu < 0
                          ? std::string{"any CPU"}
                          : "CPU " + std::to_string(options.node.jitter_cpu))
                  << ": gaps of " << static_cast<double>(options.node.jitter_threshold_ns) / 1'000.0
                  << " us and more are pauses\n";
    }

    // Between cores the exposition is empty and /healthz fails.
    std::unique_ptr<oeme::core::MetricsServer> metrics_server;
    if (options.node.metrics_port != 0) {
        metrics_server = std::make_unique<oeme::core::MetricsServer>(
            static_cast<std::uint16_t>(options.node.metrics_port),
            [] {
                const std::lock_guard lock{served_core().mutex};
                std::string text = served_core().core == nullptr
                                       ? std::string{}
                                       : oeme::core::primary_metrics(*served_core().core);
                if (jitter() != nullptr) {
                    text += oeme::core::jitter_metrics(*jitter());
                }
                return text;
            },
            [] {
                const std::lock_guard lock{served_core().mutex};
                return served_core().core != nullptr && !served_core().core->failed();
            },
            options.node.metrics_address);
        std::cout << "metrics on port " << metrics_server->port() << ": GET /metrics, /healthz\n";
    }

    const WorkloadConfig workload = oeme::bench::workload_of(options);

    {
        std::string line;
        for (int i = 0; i < argc; ++i) {
            line += (i == 0 ? "" : " ") + std::string{argv[i]};
        }
        report().add("command_line", line);
        report().add("profile", !options.has_profile() ? (options.venue ? "venue (W3)" : "default")
                                                       : options.profile);
        std::ostringstream shape;
        shape << options.symbols << " symbols, " << options.users << " accounts";
        if (options.venue) {
            shape << "; places " << workload.venue_place_share << ", cancels "
                  << workload.venue_cancel_share << " (rest moves), aggressive "
                  << workload.venue_aggressive_share << " decaying " << workload.venue_trade_decay
                  << ", skew " << workload.venue_message_skew << ", at best "
                  << workload.venue_at_best << ", hot share " << workload.venue_hot_share
                  << ", depth x" << workload.venue_depth_scale << ", lots 1-"
                  << workload.venue_size_max << ", sweep " << workload.venue_sweep_levels
                  << (workload.venue_hold_depth ? "" : ", books grow");
            if (workload.venue_own_stp_share > 0.0) {
                shape << ", own STP " << workload.venue_own_stp_share;
            }
        } else {
            shape << ", " << options.resting_orders << " resting a book";
        }
        report().add("workload", shape.str());
        std::ostringstream runtime;
        runtime << options.node.pipeline.risk_shards << " risk x "
                << options.node.pipeline.matching_shards << " matching, ring "
                << options.node.pipeline.ring_buffer_size << ", wait "
                << (options.node.pipeline.wait_strategy == CoreWaitStrategy::BUSY_SPIN  ? "busy"
                    : options.node.pipeline.wait_strategy == CoreWaitStrategy::YIELDING ? "yield"
                                                                                        : "block")
                << ", journal "
                << (options.journaling()
                        ? (options.node.journal_dir.empty() ? "to memory" : "to files")
                        : "off")
                << ", batch " << options.batch << ", producers " << options.producers << ", burst "
                << options.burst;
        report().add("runtime", runtime.str());
        report().add_number("warmup_cycles", options.warmup_cycles);
        report().add_number("messages_per_run", options.messages);
        report().add_number("repetitions", options.repeats);
        report().print(std::cout);
    }

    if (!options.standby_of.empty()) {
        run_standby(options, workload);
        return 0;
    }

    // A layer mode starts no pipeline and needs one CPU; `--matching-only` needs one per shard.
    const std::vector<int> stages = options.layer == Layer::None && !options.matching_only
                                        ? stage_cpus(options)
                                        : std::vector<int>{};
    const std::size_t cpus_needed =
        options.matching_only ? static_cast<std::size_t>(options.node.pipeline.matching_shards)
                              : stages.size() + options.producers;
    if (options.node.pipeline.pinned_cpus.empty()) {
        std::cout << "OEME benchmark\n"
                  << "  No benchmark host, no core isolation, no pinning.\n"
                  << "  These numbers are comparable with each other and with nothing else.\n\n";
    } else {
        if (options.node.pipeline.pinned_cpus.size() < cpus_needed) {
            std::cerr << "--pin needs " << cpus_needed << " CPUs for this mode: "
                      << (options.matching_only ? "one per matching shard"
                          : stages.empty()      ? "one for the thread doing the work"
                                                : "one per stage thread and one per producer")
                      << "\n";
            return 2;
        }
        // Applied once the core is up, for the reason in `release_producer`.
        const int producer = options.node.pipeline.pinned_cpus[stages.size()];

        if (options.matching_only) {
            std::cout << "OEME benchmark\n  matching shards pinned to CPUs ";
            for (std::size_t i = 0; i < cpus_needed; ++i) {
                std::cout << (i == 0 ? "" : ",") << options.node.pipeline.pinned_cpus[i];
            }
            std::cout << ".\n\n";
        } else if (stages.empty()) {
            std::cout << "OEME benchmark\n  single-threaded, pinned to CPU " << producer << ".\n\n";
        } else {
            std::cout << "OEME benchmark\n  stages pinned to CPUs ";
            for (std::size_t i = 0; i < stages.size(); ++i) {
                std::cout << (i == 0 ? "" : ",") << stages[i];
            }
            std::cout << (options.producers > 1 ? ", producers to " : ", producer to ");
            for (std::size_t p = 0; p < options.producers; ++p) {
                std::cout << (p == 0 ? "" : ",")
                          << options.node.pipeline.pinned_cpus[stages.size() + p];
            }
            std::cout << ".\n"
                      << "  Check with: ps -eLo psr,comm | grep ec-\n\n";
        }
    }

    const std::int64_t group =
        options.node.pipeline.msgs_in_group_limit != 0
            ? options.node.pipeline.msgs_in_group_limit
            : std::min(PipelineConfig::kDefaultGroupLimit,
                       static_cast<std::int64_t>(options.node.pipeline.ring_buffer_size / 4));
    std::cout << "  ring " << options.node.pipeline.ring_buffer_size << ", groups of " << group
              << ", " << options.node.pipeline.risk_shards << " risk x "
              << options.node.pipeline.matching_shards << " matching shards, journaling "
              << (options.journaling() ? "on" : "off") << ", " << options.warmup_cycles
              << " warm-up cycles\n";
    std::cout << "  huge pages " << huge_page_setting() << "\n\n";
    std::cout << "  " << options.symbols << " symbol" << (options.symbols == 1 ? "" : "s") << ", "
              << options.users << " accounts, " << options.resting_orders
              << " resting orders each\n";

    if (!options.json_path.empty() && options.duration > 0) {
        const std::string minutes_path = minutes_path_for(options.json_path);
        if (!report().open_minutes(minutes_path)) {
            std::cerr << "could not write " << minutes_path << "\n";
            return 2;
        }
    }

    const auto finish = [&options, &workload]() {
        report_memory();
        if (const double mib = peak_memory_mib(); mib > 0.0) {
            report().measure("peak_memory_mib", mib);
        }
        if (jitter() != nullptr) {
            const std::uint64_t count = jitter()->pauses().count();
            const double longest = static_cast<double>(jitter()->max_ns()) / 1'000.0;
            std::cout << "  pauses       " << count << " of "
                      << static_cast<double>(options.node.jitter_threshold_ns) / 1'000.0
                      << " us or more; the longest gap " << std::fixed << std::setprecision(1)
                      << longest << " us\n";
            report().add_number("pauses", count);
            report().add_number("longest_gap_us", longest);
            report().measure("pauses", static_cast<double>(count));
            report().measure("longest_gap_us", longest);
        }
        if (!options.out_path.empty()) {
            if (report().write(options.out_path)) {
                std::cout << "  result in full: " << options.out_path << "\n";
            } else {
                std::cerr << "could not write " << options.out_path << "\n";
            }
        }
        // A failed criterion exits with 3.
        const std::vector<oeme::bench::Verdict> verdicts =
            oeme::bench::judge(options.criteria, report().measures());
        bool passed = true;
        if (!verdicts.empty()) {
            std::cout << "\n  criteria\n";
            for (const oeme::bench::Verdict& verdict : verdicts) {
                std::cout << "    " << oeme::bench::describe(verdict) << "\n";
                passed = passed && verdict.passed;
            }
            std::cout << "  scenario "
                      << (options.scenario_name.empty() ? std::string{"run"}
                                                        : options.scenario_name)
                      << (passed ? ": PASS" : ": FAIL") << "\n";
        }
        if (!options.json_path.empty()) {
            std::array<char, 24> hex{};
            std::snprintf(hex.data(), hex.size(), "%016llx",
                          static_cast<unsigned long long>(oeme::core::config_fingerprint(
                              oeme::bench::core_config_for(workload, options.node.core))));
            const oeme::bench::Report::Scenario scenario{.name = options.scenario_name,
                                                         .about = options.scenario_about,
                                                         .file = options.scenario_file,
                                                         .configuration =
                                                             oeme::bench::print_options(options),
                                                         .fingerprint = hex.data(),
                                                         .verdicts = verdicts};
            if (report().write_json(options.json_path, scenario)) {
                std::cout << "  report: " << options.json_path << "\n";
            } else {
                std::cerr << "could not write " << options.json_path << "\n";
                return 2;
            }
        }
        return passed ? 0 : 3;
    };

    if (options.matching_only) {
        describe_boundary(options, "matching-only", group);
        run_matching_only(options, workload);
        return finish();
    }

    if (options.scale) {
        run_scale(options, workload);
        return finish();
    }

    if (options.layer != Layer::None) {
        describe_boundary(options, "layers", group);
        run_layers(options, workload);
        return finish();
    }

    if (options.ramp) {
        describe_boundary(options, "latency", group);
        run_latency(options, workload);
        return finish();
    }

    if (options.duration > 0 && options.tape) {
        describe_boundary(options, options.rate > 0 ? "latency" : "throughput", group);
        run_tape_soak(options, workload);
        return finish();
    }
    if (options.duration > 0) {
        if (shares_generator_cpu(options)) {
            std::cerr << "CPU " << kGeneratorCpu
                      << " is the stream generator's in a --duration run; pin no thread of the "
                         "core there\n";
            return 2;
        }
        describe_boundary(options, "latency", group);
        run_soak(options, workload);
        return finish();
    }

    describe_boundary(options, "throughput", group);
    run_throughput(options, workload);
    if (options.rate > 0) {
        std::cout << "\n";
        describe_boundary(options, "latency", group);
        run_latency(options, workload);
    }
    return finish();
}
