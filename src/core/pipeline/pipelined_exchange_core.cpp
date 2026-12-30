// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "oeme/core/engine/config_fingerprint.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <optional>
#include <string>
#include <system_error>
#include <utility>

#include <pthread.h>
#include <sched.h>
#include <stdexcept>
#include <thread>

namespace oeme::core {
namespace {

// The group limit is at most a quarter ring, or it deadlocks: R2 advances only at its
// master's group boundaries, and producers cannot overtake R2 by a lap.
PipelineConfig checked(PipelineConfig config) {
    if (config.ring_buffer_size == 0) {
        config.ring_buffer_size = PipelineConfig::default_ring_size(config.journaling_enabled);
    }
    if (config.replication && (!config.journaling_enabled || !config.group_commit)) {
        throw std::invalid_argument{"replication needs journaling_enabled and group_commit"};
    }
    if (config.msgs_in_group_limit == 0) {
        config.msgs_in_group_limit =
            std::min(PipelineConfig::kDefaultGroupLimit,
                     static_cast<std::int64_t>(config.ring_buffer_size / 4));
    }
    if (config.msgs_in_group_limit > static_cast<std::int64_t>(config.ring_buffer_size / 4)) {
        throw std::invalid_argument{
            "msgs_in_group_limit must be at most a quarter of ring_buffer_size"};
    }
    static_cast<void>(ShardSpec::of(0, config.matching_shards));
    static_cast<void>(ShardSpec::of(0, config.risk_shards));
    if (static_cast<std::uint32_t>(config.matching_shards) >= MatcherEventPool::kMaxPools) {
        throw std::invalid_argument{"more matching shards than an event reference can name"};
    }
    // The note's top two values mean "every shard" and "none", so 64 shard ids at most.
    static_assert(stages::Route::kNoRisk >= 64 && stages::Route::kNoRisk < 128);
    if (config.risk_shards > 64) {
        throw std::invalid_argument{"more risk shards than the grouping stage's note can name"};
    }
    // The last node of pool kMaxPools - 1 has the reference kNoEvent.
    if (static_cast<std::uint32_t>(config.matching_shards + config.risk_shards)
        >= MatcherEventPool::kMaxPools) {
        throw std::invalid_argument{"more shards than an event reference can name"};
    }
    if (!config.pinned_cpus.empty()
        && config.pinned_cpus.size() < PipelinedExchangeCore::stage_thread_count(config)) {
        // Refused rather than partly applied: an unpinned stage would land on a pinned one.
        throw std::invalid_argument{"pinned_cpus has fewer entries than the pipeline has threads"};
    }
    return config;
}

struct PinFailure {
    std::string why;
    std::error_code code;

    [[noreturn]] void raise() const {
        if (code) {
            throw std::system_error{code, why};
        }
        throw std::runtime_error{why};
    }
};

// No fallback: a silently unpinned stage looks only like a very slow core.
bool pin_thread(std::thread& thread, int cpu, PinFailure& failure) {
    cpu_set_t wanted;
    CPU_ZERO(&wanted);
    CPU_SET(static_cast<std::size_t>(cpu), &wanted);

    const int set = ::pthread_setaffinity_np(thread.native_handle(), sizeof(wanted), &wanted);
    if (set != 0) {
        failure = {"could not pin a stage thread to CPU " + std::to_string(cpu),
                   {set, std::generic_category()}};
        return false;
    }

    cpu_set_t got;
    CPU_ZERO(&got);
    if (const int read = ::pthread_getaffinity_np(thread.native_handle(), sizeof(got), &got);
        read != 0) {
        failure = {"could not read back the affinity of a stage thread pinned to CPU "
                       + std::to_string(cpu),
                   {read, std::generic_category()}};
        return false;
    }
    if (!CPU_EQUAL(&wanted, &got)) {
        failure = {"a stage thread did not stay pinned to CPU " + std::to_string(cpu), {}};
        return false;
    }
    return true;
}

void name_thread(std::thread& thread, const std::string& name) {
    // Linux fails the call outright for a name over fifteen bytes.
    static_cast<void>(::pthread_setname_np(thread.native_handle(), name.substr(0, 15).c_str()));
}

[[nodiscard]] cpu_set_t allowed_cpus() {
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (::sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
        throw std::system_error{errno, std::generic_category(),
                                "could not read this process's CPU affinity"};
    }
    return allowed;
}

} // namespace

PipelinedExchangeCore::PipelinedExchangeCore(ExchangeCoreConfig core_config,
                                             PipelineConfig pipeline_config)
    : config_{checked(pipeline_config)},
      core_config_{[&] {
          // As in `ExchangeCore`: the two engines must agree about which symbols may exist.
          core_config.matching.margin_trading_enabled = core_config.risk.margin_trading_enabled;
          core_config.matching.risk_processing_enabled = core_config.risk.risk_processing_enabled;
          return core_config;
      }()},
      fingerprint_{config_fingerprint(core_config_)},
      ring_{config_.ring_buffer_size},
      arena_{&ring_[0], ring_.capacity()},
      routes_(ring_.capacity(), stages::Route::kEveryShard),
      risk_notes_(config_.risk_shards > 1 ? ring_.capacity() : 0, stages::Route::kEveryRisk),
      storage_{&no_storage_} {
    // Built in place, as a copied vector loses its capacity: a refresh never allocates.
    l2_buffers_.reserve(ring_.capacity());
    for (std::size_t i = 0; i < ring_.capacity(); ++i) {
        l2_buffers_.emplace_back(core_config_.matching.l2_refresh_depth);
        arena_.extras(i).l2_buffer = &l2_buffers_[i];
    }
    latency_ = std::make_unique<AnswerLatency>(ring_.capacity(), config_.latency_sample_shift);
    build_shards();
    wire_dependencies();
}

void PipelinedExchangeCore::set_storage(SnapshotStorage& storage) {
    storage_ = &storage;
    for (RiskShard& shard : risk_) {
        shard.engine->set_snapshots(snapshot_writer_);
    }
    for (MatchingShard& shard : matching_) {
        shard.router->set_snapshots(snapshot_writer_);
    }
}

void PipelinedExchangeCore::build_shards() {
    matching_.reserve(static_cast<std::size_t>(config_.matching_shards));
    risk_.reserve(static_cast<std::size_t>(config_.risk_shards));
    route_symbols_ = SymbolShards{config_.matching_shards - 1};
    handover_ = std::make_unique<BookHandover>(
        static_cast<std::size_t>(std::max(config_.matching_shards, 1)));

    for (std::int32_t id = 0; id < config_.matching_shards; ++id) {
        MatchingShard shard;

        // Pre-sized: a pool that grows allocates on a stage thread mid-batch.
        shard.pool = std::make_unique<MatcherEventPool>(core_config_.event_pool_capacity,
                                                        static_cast<std::uint32_t>(id));
        shard.router = std::make_unique<MatchingEngineRouter>(
            *shard.pool, core_config_.matching, ShardSpec::of(id, config_.matching_shards));
        shard.router->set_handover(handover_.get());
        shard.trades = std::make_unique<TradeCounts>();
        matching_.push_back(std::move(shard));

        pools_.push_back(matching_.back().pool.get());
    }
    symbol_counts_.resize(matching_.size());

    for (std::int32_t id = 0; id < config_.risk_shards; ++id) {
        RiskShard shard;
        shard.symbols = std::make_unique<SymbolSpecificationProvider>();
        shard.users = std::make_unique<UserProfileService>();
        // Pool ids continue after the matching shards: a report's chain spans every pool.
        shard.engine = std::make_unique<RiskEngine>(
            *shard.symbols, *shard.users, core_config_.risk, ShardSpec::of(id, config_.risk_shards),
            static_cast<std::uint32_t>(config_.matching_shards + id));
        risk_.push_back(std::move(shard));

        pools_.push_back(&risk_.back().engine->report_pool());
    }

    // After the engines: their handlers borrow them, and a growing vector would move them.
    grouping_ = std::make_unique<GroupingStage>(
        ring_, std::vector<const Sequence*>{}, WaitSpec::grouping(config_.wait_strategy),
        GroupingStage::Config{.msgs_in_group_limit = config_.msgs_in_group_limit,
                              .max_group_duration = config_.max_group_duration,
                              .l2_refresh_interval = config_.l2_refresh_interval},
        stages::Recycle{},
        stages::Route{.routes = routes_.data(),
                      .mask = routes_.size() - 1,
                      .shard_mask = config_.matching_shards - 1,
                      .risk_notes = risk_notes_.empty() ? nullptr : risk_notes_.data(),
                      .risk_mask = config_.risk_shards - 1,
                      .symbols = &route_symbols_});

    for (MatchingShard& shard : matching_) {
        shard.stage = std::make_unique<MatchingStage>(
            ring_, std::vector<const Sequence*>{}, WaitSpec::grouping(config_.wait_strategy),
            stages::Match{.matching = shard.router.get(),
                          .pool = shard.pool.get(),
                          .routes = routes_.data(),
                          .route_mask = routes_.size() - 1,
                          .shard = static_cast<std::uint8_t>(shard.router->shard().shard_id),
                          .shared = config_.matching_shards > 1,
                          .trades = shard.trades.get()});
    }

    for (RiskShard& shard : risk_) {
        shard.slave = std::make_unique<RiskSlaveStage>(
            ring_, std::vector<const Sequence*>{},
            stages::RiskRelease{shard.engine.get(),
                                EventPoolView{std::span<MatcherEventPool* const>{pools_}}});
        shard.master = std::make_unique<RiskMasterStage>(
            ring_, std::vector<const Sequence*>{}, WaitSpec::risk_master(config_.wait_strategy),
            *shard.slave,
            stages::RiskHold{.risk = shard.engine.get(),
                             .notes = risk_notes_.empty() ? nullptr : risk_notes_.data(),
                             .note_mask = ring_.capacity() - 1,
                             .shard = static_cast<std::uint8_t>(shard.engine->shard().shard_id),
                             .runs_ahead = config_.risk_ahead});
    }

    if (config_.journaling_enabled) {
        for (RiskShard& shard : risk_) {
            risk_done_.push_back(&shard.master->sequence());
        }
        for (MatchingShard& shard : matching_) {
            matching_done_.push_back(&shard.stage->sequence());
        }
        if (config_.group_commit) {
            const bool compresses = config_.journal_compressors != 0;
            flusher_ = std::make_unique<JournalFlusher>(
                &storage_, ring_.sequencer(),
                JournalFlusher::Config{.slots = compresses ? std::size_t{64} : std::size_t{32},
                                       .record_bytes = compresses
                                                           ? journal_writer_.buffer_size()
                                                           : journal_writer_.max_block_bytes(),
                                       .compressors = config_.journal_compressors,
                                       .compress_threshold = journal_writer_.compress_threshold(),
                                       .followed = config_.replication,
                                       .linger = config_.journal_linger});
            if (config_.replication) {
                replicator_ = std::make_unique<Replicator>(
                    *flusher_, ring_.sequencer(),
                    Replicator::Config{.retained_bytes = config_.replica_retained_bytes,
                                       .epoch = config_.replica_epoch,
                                       .fingerprint = fingerprint_,
                                       .on_loss = config_.replica_on_loss,
                                       .loss_timeout = config_.replica_loss_timeout,
                                       .clock = config_.replica_clock});
            }
        }
        journal_stage_ = std::make_unique<JournalStage>(
            ring_, std::vector<const Sequence*>{}, WaitSpec::grouping(config_.wait_strategy),
            stages::Journal{.writer = &journal_writer_,
                            .storage = &storage_,
                            .ring = &ring_,
                            .risk_done = &risk_done_,
                            .matching_done = &matching_done_,
                            .matching_half = &persist_matching_half_,
                            .matching_half_id = &persist_matching_half_id_,
                            .matching_half_ok = &persist_matching_half_ok_,
                            .group = &journal_group_,
                            .flusher = flusher_.get(),
                            .written_to = flusher_ == nullptr ? &journal_written_to_ : nullptr});
    }

    results_stage_ = std::make_unique<ResultsStage>(
        ring_, std::vector<const Sequence*>{}, WaitSpec::grouping(config_.wait_strategy),
        stages::Deliver{.handler = &results_,
                        .pools = &pools_,
                        .answers = &answers_,
                        .group = &results_group_,
                        .routes = routes_.data(),
                        .route_mask = routes_.size() - 1,
                        .shard_counts = &shard_counts_,
                        .outcomes = &session_outcomes_,
                        .persist_outcomes = &persist_outcomes_,
                        .persist_descriptor = &persist_descriptor_,
                        .written_to = journal_stage_ != nullptr && flusher_ == nullptr
                                          ? &journal_written_to_
                                          : nullptr,
                        .first_failed = &first_failed_,
                        .answer_counts = answer_counts_.get(),
                        .latency = latency_.get()});

    grouping_->measure_busy(config_.measure_stage_busy);
    results_stage_->measure_busy(config_.measure_stage_busy);
    grouping_->share_failures(&first_failed_);
    results_stage_->share_failures(&first_failed_);
    if (journal_stage_ != nullptr) {
        journal_stage_->measure_busy(config_.measure_stage_busy);
        journal_stage_->share_failures(&first_failed_);
    }
    for (RiskShard& shard : risk_) {
        shard.master->measure_busy(config_.measure_stage_busy);
        shard.slave->measure_busy(config_.measure_stage_busy);
        shard.master->share_failures(&first_failed_);
        shard.slave->share_failures(&first_failed_);
    }
    for (MatchingShard& shard : matching_) {
        shard.stage->measure_busy(config_.measure_stage_busy);
        shard.stage->share_failures(&first_failed_);
    }

    // Into memory only, on the stage's own thread: a disk write here would hold every answer.
    grouping_->set_sessions(
        &session_sequences_, [this](std::int64_t sequence, const CoreCommand& cmd) {
            return snapshot_writer_.capture(
                cmd.order_id, sequence, cmd.timestamp, SnapshotModule::SESSIONS, 0,
                [this](BytesWriter& body) { session_sequences_.write_snapshot(body); });
        });
    persist_outcomes_ = [this](std::int64_t sequence, const CoreCommand& cmd) {
        return snapshot_writer_.capture(
            cmd.order_id, sequence, cmd.timestamp, SnapshotModule::SESSIONS, 1,
            [this](BytesWriter& body) { session_outcomes_.write_snapshot(body); });
    };
    // Stored last: the descriptor makes the snapshot whole.
    persist_descriptor_ = [this](std::int64_t sequence, const CoreCommand& cmd) {
        return snapshot_writer_.seal(
            cmd.order_id, sequence, cmd.timestamp,
            descriptor_bytes(sequence, cmd.timestamp, StateHashReport{}, fingerprint_));
    };
}

void PipelinedExchangeCore::wire_dependencies() {
    // E does not depend on R2, which would put settlement on the response path.
    for (RiskShard& shard : risk_) {
        shard.master->barrier().add_dependent(grouping_->sequence());
    }
    for (MatchingShard& matching : matching_) {
        for (RiskShard& risk : risk_) {
            matching.stage->barrier().add_dependent(risk.master->sequence());
        }
    }
    for (RiskShard& risk : risk_) {
        for (MatchingShard& matching : matching_) {
            risk.slave->barrier().add_dependent(matching.stage->sequence());
        }
    }
    for (MatchingShard& matching : matching_) {
        results_stage_->barrier().add_dependent(matching.stage->sequence());
    }
    if (journal_stage_ != nullptr) {
        // Nothing is answered before it is durable, or held by the standby.
        journal_stage_->barrier().add_dependent(grouping_->sequence());
        if (replicator_ != nullptr) {
            results_stage_->barrier().add_dependent(replicator_->replicated());
        } else {
            results_stage_->barrier().add_dependent(
                flusher_ != nullptr ? flusher_->durable() : journal_stage_->sequence());
        }
    }

    // Gating on every stage stays correct if the graph changes.
    MultiProducerSequencer& sequencer = ring_.sequencer();
    sequencer.add_gating_sequence(grouping_->sequence());
    sequencer.add_gating_sequence(results_stage_->sequence());
    if (journal_stage_ != nullptr) {
        sequencer.add_gating_sequence(journal_stage_->sequence());
    }
    for (RiskShard& shard : risk_) {
        sequencer.add_gating_sequence(shard.master->sequence());
        sequencer.add_gating_sequence(shard.slave->sequence());
    }
    for (MatchingShard& shard : matching_) {
        sequencer.add_gating_sequence(shard.stage->sequence());
    }
}

PipelinedExchangeCore::~PipelinedExchangeCore() {
    stop();
}

CommandResultCode PipelinedExchangeCore::add_symbol(const CoreSymbolSpecification& spec) {
    if (spec.is_futures() && !core_config_.matching.margin_trading_enabled) {
        return CommandResultCode::RISK_MARGIN_TRADING_DISABLED;
    }

    CommandResultCode code = CommandResultCode::SUCCESS;
    for (RiskShard& shard : risk_) {
        code = shard.symbols->add_symbol(spec);
    }
    if (code != CommandResultCode::SUCCESS) {
        return code;
    }
    for (MatchingShard& shard : matching_) {
        shard.router->add_symbol(spec); // only the owner builds a book
    }
    return CommandResultCode::SUCCESS;
}

std::size_t PipelinedExchangeCore::stage_thread_count(const PipelineConfig& config) noexcept {
    return std::size_t{1} // grouping
           + (config.journaling_enabled ? std::size_t{1} : std::size_t{0})
           + static_cast<std::size_t>(config.risk_shards) // R1; R2 is inline
           + static_cast<std::size_t>(config.matching_shards) + std::size_t{1};
}

void PipelinedExchangeCore::start() {
    if (running_) {
        return;
    }
    if (failed()) {
        // A failure halts the sequencer for good; recover into a new core instead.
        throw std::logic_error{"a core whose pipeline has failed cannot be started again"};
    }
    if (replicator_ != nullptr && !replicator_->has_endpoint()) {
        throw std::logic_error{"replication is on and no endpoint was set"};
    }
    handover_->resume(); // a stop halted it

    // Cleared, or each loop would exit at once.
    grouping_->barrier().clear_alert();
    results_stage_->barrier().clear_alert();
    if (journal_stage_ != nullptr) {
        journal_stage_->barrier().clear_alert();
    }
    for (MatchingShard& shard : matching_) {
        shard.stage->barrier().clear_alert();
    }
    for (RiskShard& shard : risk_) {
        shard.master->barrier().clear_alert();
        shard.slave->barrier().clear_alert();
    }

    // Checked before any thread exists, so `start` can refuse without a teardown.
    if (!config_.pinned_cpus.empty()) {
        const cpu_set_t allowed = allowed_cpus();
        for (std::size_t i = 0; i < stage_thread_count(config_); ++i) {
            const int cpu = config_.pinned_cpus[i];
            if (cpu < 0 || !CPU_ISSET(static_cast<std::size_t>(cpu), &allowed)) {
                throw std::invalid_argument{"pinned_cpus names CPU " + std::to_string(cpu)
                                            + ", which this process may not run on"};
            }
        }
    }

    try {
        launch();
    } catch (...) {
        abandon_start();
        throw;
    }
}

void PipelinedExchangeCore::launch() {
    if (flusher_ != nullptr) {
        flusher_->start();
    }
    if (replicator_ != nullptr) {
        // Not the claimed cursor: commands submitted while stopped are still to be sent.
        replicator_->set_origin(results_stage_->sequence().get());
        replicator_->set_journal(storage_);
        replicator_->set_seed_source([store = storage_] { return newest_seed(*store); });
        replicator_->start();
    }

    for (RiskShard& shard : risk_) {
        shard.slave->start();
    }

    shard_counts_.clear();
    for (const MatchingShard& shard : matching_) {
        shard_counts_.push_back(shard.router->routed());
    }

    // A matching shard's ring region is half a lap of nodes; overflow spills to the free list.
    const auto lap = static_cast<std::int64_t>(ring_.capacity());
    for (MatchingShard& shard : matching_) {
        shard.pool->enter_ring(ring_.capacity() / 2, lap);
    }
    for (RiskShard& shard : risk_) {
        shard.engine->report_pool().enter_ring(0, lap);
    }

    // No stage starts until every thread is made and pinned: a failed start took nothing.
    launch_gate_.store(LaunchGate::SHUT, std::memory_order_relaxed);
    std::vector<std::string> names;
    names.reserve(stage_thread_count(config_));
    threads_.reserve(stage_thread_count(config_));
    const auto make = [&](std::string name, auto body) {
        if (config_.before_stage_thread) [[unlikely]] {
            config_.before_stage_thread(name);
        }
        threads_.emplace_back([this, body = std::move(body)]() mutable {
            if (pass_launch_gate()) {
                body();
            }
        });
        names.push_back(std::move(name));
    };

    make("ec-grouping", [this] { grouping_->run(); });
    if (journal_stage_ != nullptr) {
        make("ec-journal", [this] { journal_stage_->run(); });
    }
    for (RiskShard& shard : risk_) {
        make("ec-risk" + std::to_string(shard.engine->shard().shard_id),
             [&shard] { shard.master->run(); });
    }
    for (MatchingShard& shard : matching_) {
        make("ec-match" + std::to_string(shard.router->shard().shard_id),
             [&shard] { shard.stage->run(); });
    }
    make("ec-results", [this] { results_stage_->run(); });

    // `stage_thread_count` must match the creation order above, which indexes `pinned_cpus`.
    assert(threads_.size() == stage_thread_count(config_));

    for (std::size_t i = 0; i < threads_.size(); ++i) {
        name_thread(threads_[i], names[i]);
    }

    if (flusher_ != nullptr) {
        name_thread(flusher_->thread(), "ec-flush");
        PinFailure why;
        if (config_.flush_cpu >= 0 && !pin_thread(flusher_->thread(), config_.flush_cpu, why)) {
            why.raise();
        }
        name_thread(flusher_->sync_thread(), "ec-sync");
        if (config_.sync_cpu >= 0 && !pin_thread(flusher_->sync_thread(), config_.sync_cpu, why)) {
            why.raise();
        }
        std::vector<std::thread>& zippers = flusher_->compressor_threads();
        for (std::size_t i = 0; i < zippers.size(); ++i) {
            name_thread(zippers[i], "ec-zip" + std::to_string(i));
            if (i < config_.compress_cpus.size()
                && !pin_thread(zippers[i], config_.compress_cpus[i], why)) {
                why.raise();
            }
        }
    }
    if (replicator_ != nullptr) {
        name_thread(replicator_->thread(), "ec-replica");
        PinFailure why;
        if (config_.replica_cpu >= 0
            && !pin_thread(replicator_->thread(), config_.replica_cpu, why)) {
            why.raise();
        }
    }

    if (!config_.pinned_cpus.empty()) {
        PinFailure why;
        for (std::size_t i = 0; i < threads_.size(); ++i) {
            if (!pin_thread(threads_[i], config_.pinned_cpus[i], why)) {
                why.raise();
            }
        }
    }

    running_ = true;
    launch_gate_.store(LaunchGate::OPEN, std::memory_order_release);
    launch_gate_.notify_all();
}

bool PipelinedExchangeCore::pass_launch_gate() noexcept {
    launch_gate_.wait(LaunchGate::SHUT, std::memory_order_acquire);
    return launch_gate_.load(std::memory_order_acquire) == LaunchGate::OPEN;
}

void PipelinedExchangeCore::abandon_start() noexcept {
    // No stage has taken a command, so the core can be started again.
    launch_gate_.store(LaunchGate::ABANDONED, std::memory_order_release);
    launch_gate_.notify_all();
    handover_->halt();
    grouping_->halt();
    results_stage_->halt();
    if (journal_stage_ != nullptr) {
        journal_stage_->halt();
    }
    for (RiskShard& shard : risk_) {
        shard.master->halt();
    }
    for (MatchingShard& shard : matching_) {
        shard.stage->halt();
    }
    for (std::thread& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    threads_.clear();
    if (flusher_ != nullptr) {
        flusher_->stop();
    }
    if (replicator_ != nullptr) {
        // Not `stopping` first: with no standby yet and a policy other than
        // DEGRADE, a turn between the two would fail the core for good.
        replicator_->stop();
    }
    for (RiskShard& shard : risk_) {
        shard.slave->stop();
    }
    for (MatchingShard& shard : matching_) {
        shard.pool->leave_ring();
    }
    for (RiskShard& shard : risk_) {
        shard.engine->report_pool().leave_ring();
    }
    running_ = false;
}

void PipelinedExchangeCore::stop() {
    if (!running_) {
        return;
    }

    // A real command, not a flag, so everything in flight is processed first.
    if (replicator_ != nullptr) {
        replicator_->stopping();
    }

    OrderCommand shutdown{};
    shutdown.command = OrderCommandType::SHUTDOWN_SIGNAL;
    const std::int64_t sequence = publish(shutdown);

    const bool drained = await(sequence);
    // Every stage is past the signal, so no book move is under way to cut short.
    handover_->halt();

    grouping_->halt();
    results_stage_->halt();
    if (journal_stage_ != nullptr) {
        journal_stage_->halt();
    }
    for (RiskShard& shard : risk_) {
        shard.master->halt();
    }
    for (MatchingShard& shard : matching_) {
        shard.stage->halt();
    }

    // The slaves are not alerted: the results stage can pass the signal while the last group
    // still settles, and the drain ends on its own; only a dead stage needs the alert.
    if (!drained || failed()) {
        for (RiskShard& shard : risk_) {
            shard.slave->halt();
        }
    }

    for (std::thread& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    threads_.clear();
    if (flusher_ != nullptr) {
        flusher_->stop(); // writes and syncs what it was handed
    }
    if (replicator_ != nullptr) {
        replicator_->stop(); // sends what the flusher was handed
    }
    for (RiskShard& shard : risk_) {
        shard.slave->stop();
    }
    for (MatchingShard& shard : matching_) {
        shard.pool->leave_ring();
    }
    for (RiskShard& shard : risk_) {
        shard.engine->report_pool().leave_ring();
    }
    running_ = false;
}

std::int64_t PipelinedExchangeCore::submit_client(const OrderCommand& cmd) {
    return client_may_send(cmd.command) ? publish(cmd) : kNotPermitted;
}

void PipelinedExchangeCore::trace_stages(std::int64_t lo, std::int64_t hi) {
    stop_tracing();
    std::vector<TracedStage> traced;
    const auto stage = [&](std::string name, bool on_path, auto&& each) {
        TracedStage one{.name = std::move(name), .on_path = on_path, .shards = {}};
        each([&](StageBase& base, std::string shard) {
            one.shards.push_back(std::make_unique<StageTrace>(std::move(shard), lo, hi));
            base.set_trace(one.shards.back().get());
        });
        traced.push_back(std::move(one));
    };
    stage("grouping", true, [&](auto&& add) { add(*grouping_, "G"); });
    stage("R1 holds", true, [&](auto&& add) {
        for (std::size_t i = 0; i < risk_.size(); ++i) {
            add(*risk_[i].master, "R1." + std::to_string(i));
        }
    });
    stage("matching", true, [&](auto&& add) {
        for (std::size_t i = 0; i < matching_.size(); ++i) {
            add(*matching_[i].stage, "M." + std::to_string(i));
        }
    });
    if (journal_stage_ != nullptr) {
        stage("journal", true, [&](auto&& add) { add(*journal_stage_, "J"); });
    }
    stage("results", true, [&](auto&& add) { add(*results_stage_, "Res"); });
    stage("R2 settles", false, [&](auto&& add) {
        for (std::size_t i = 0; i < risk_.size(); ++i) {
            add(*risk_[i].slave, "R2." + std::to_string(i));
        }
    });
    // Kept: R2 may still write to a detached trace.
    if (!traced_.empty()) {
        retired_traces_.push_back(std::move(traced_));
    }
    traced_ = std::move(traced);
}

void PipelinedExchangeCore::stop_tracing() noexcept {
    grouping_->set_trace(nullptr);
    if (journal_stage_ != nullptr) {
        journal_stage_->set_trace(nullptr);
    }
    results_stage_->set_trace(nullptr);
    for (RiskShard& shard : risk_) {
        shard.master->set_trace(nullptr);
        shard.slave->set_trace(nullptr);
    }
    for (MatchingShard& shard : matching_) {
        shard.stage->set_trace(nullptr);
    }
}

std::int64_t PipelinedExchangeCore::claimed() const noexcept {
    return ring_.sequencer().cursor();
}

std::int64_t PipelinedExchangeCore::answered() const noexcept {
    return results_stage_->sequence().get();
}

std::optional<SeedSnapshot> PipelinedExchangeCore::newest_seed(SnapshotStorage& store) {
    std::vector<std::int64_t> ids = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    std::ranges::sort(ids);
    for (auto id = ids.rbegin(); id != ids.rend(); ++id) {
        if (const std::optional<SnapshotDescriptor> descriptor = read_descriptor(store, *id)) {
            return SeedSnapshot{
                .id = *id, .sequence = descriptor->sequence, .timestamp = descriptor->timestamp};
        }
    }
    return std::nullopt;
}

PipelinedExchangeCore::StagePositions PipelinedExchangeCore::stage_positions() const {
    StagePositions out;
    // A hold ending as positions are read is harmless: a stall watch allows a whole bound.
    out.held_by_standby = replicator_ != nullptr && replicator_->held_by_standby();
    out.claimed = claimed();
    out.grouping = grouping_->sequence().get();
    out.results = results_stage_->sequence().get();
    if (journal_stage_ != nullptr) {
        out.journal = journal_stage_->sequence().get();
        out.durable = flusher_ != nullptr ? flusher_->durable().get() : out.journal;
    }
    if (replicator_ != nullptr) {
        out.replicated = replicator_->replicated().get();
    }
    for (const RiskShard& shard : risk_) {
        out.risk.push_back(shard.master->sequence().get());
        out.settle.push_back(shard.slave->sequence().get());
    }
    for (const MatchingShard& shard : matching_) {
        out.matching.push_back(shard.stage->sequence().get());
    }
    return out;
}

std::vector<PipelinedExchangeCore::StageActivity> PipelinedExchangeCore::stage_activity() const {
    std::vector<StageActivity> out;
    const auto one = [&out](std::string stage, std::int32_t shard, const StageStats& stats) {
        out.push_back(
            StageActivity{.stage = std::move(stage),
                          .shard = shard,
                          .batches = stats.batches.load(std::memory_order_relaxed),
                          .commands = stats.commands.load(std::memory_order_relaxed),
                          .busy_ticks = stats.busy_ticks.load(std::memory_order_relaxed)});
    };
    one("grouping", 0, grouping_->stats());
    if (journal_stage_ != nullptr) {
        one("journal", 0, journal_stage_->stats());
    }
    for (const RiskShard& shard : risk_) {
        one("risk", shard.engine->shard().shard_id, shard.master->stats());
        one("settle", shard.engine->shard().shard_id, shard.slave->stats());
    }
    for (const MatchingShard& shard : matching_) {
        one("matching", shard.router->shard().shard_id, shard.stage->stats());
    }
    one("results", 0, results_stage_->stats());
    return out;
}

std::int64_t PipelinedExchangeCore::submit_service(const OrderCommand& cmd) {
    return service_may_send(cmd.command) ? publish(cmd) : kNotPermitted;
}

std::int64_t PipelinedExchangeCore::submit_client(std::span<const OrderCommand> cmds) {
    for (const OrderCommand& cmd : cmds) {
        if (!client_may_send(cmd.command)) {
            return kNotPermitted;
        }
    }
    return publish_all(cmds);
}

std::int64_t PipelinedExchangeCore::submit_service(std::span<const OrderCommand> cmds) {
    for (const OrderCommand& cmd : cmds) {
        if (!service_may_send(cmd.command)) {
            return kNotPermitted;
        }
    }
    return publish_all(cmds);
}

std::int64_t PipelinedExchangeCore::publish_all(std::span<const OrderCommand> cmds) {
    // A run is at most a quarter ring, so it never waits for room it holds itself.
    MultiProducerSequencer& sequencer = ring_.sequencer();
    const std::size_t most =
        std::max<std::size_t>(1, std::min(kMostClaimedAtOnce, ring_.capacity() / 4));
    std::int64_t last = kRefused;
    std::size_t at = 0;
    while (at < cmds.size()) {
        const std::size_t run = std::min(most, cmds.size() - at);
        const std::int64_t hi = sequencer.next(static_cast<std::int64_t>(run));
        if (hi == MultiProducerSequencer::kHalted) {
            return kRefused; // a stage has failed, and nothing would read the slots
        }
        const std::int64_t lo = hi - static_cast<std::int64_t>(run) + 1;
        for (std::size_t i = 0; i < run; ++i) {
            fill_slot(lo + static_cast<std::int64_t>(i), cmds[at + i]);
        }
        if (latency_->on()) {
            latency_->stamp(lo, hi, platform::ticks());
        }
        sequencer.publish(lo, hi);
        last = hi;
        at += run;
    }
    return last;
}

std::int64_t PipelinedExchangeCore::submit_tick(ClockKey, std::int32_t symbol, std::int64_t time) {
    if (!running_) {
        return kRefused;
    }
    OrderCommand tick{};
    tick.command = OrderCommandType::TIME_TICK;
    tick.symbol = symbol;
    tick.timestamp = time;
    return publish(tick);
}

std::int64_t PipelinedExchangeCore::publish(const OrderCommand& cmd) {
    MultiProducerSequencer& sequencer = ring_.sequencer();
    const std::int64_t sequence = sequencer.next();
    if (sequence == MultiProducerSequencer::kHalted) {
        return kRefused; // a stage has failed, and nothing would read the slot
    }
    fill_slot(sequence, cmd);
    if (latency_->on() && latency_->sampled(sequence)) {
        latency_->stamp(sequence, sequence, platform::ticks());
    }
    sequencer.publish(sequence);
    return sequence;
}

void PipelinedExchangeCore::fill_slot(std::int64_t sequence, const OrderCommand& cmd) {
    // Field by field, not `slot = cmd`: the previous lap's `matcher_event` is the grouping
    // stage's to release. The producer writes the inputs only.
    CoreCommand& slot = ring_[sequence];
    slot.command = cmd.command;
    slot.order_id = cmd.order_id;
    slot.uid = cmd.uid;
    slot.symbol = cmd.symbol;
    slot.price = cmd.price;
    slot.size = cmd.size;
    slot.reserve_bid_price = cmd.reserve_bid_price;
    slot.timestamp = cmd.timestamp;
    slot.action = cmd.action;
    slot.order_type = cmd.order_type;
    slot.result_code = CommandResultCode::NEW;

    std::uint8_t flags = CoreCommand::stp_flags(cmd.stp);
    if (cmd.display_size != 0 || cmd.stop_price != 0 || cmd.expire_time != 0 || cmd.post_only
        || cmd.order_flags != 0) {
        CommandExtras& extras =
            arena_.extras(static_cast<std::size_t>(sequence) & (ring_.capacity() - 1));
        extras.display_size = cmd.display_size;
        extras.stop_price = cmd.stop_price;
        extras.expire_time = cmd.expire_time;
        extras.post_only = cmd.post_only;
        extras.order_flags = cmd.order_flags;
        flags |= CoreCommand::kHasOrderExtras;
    }
    if (cmd.user_cookie != 0 || cmd.client_seq != 0 || cmd.session_id != 0) {
        CommandExtras& extras =
            arena_.extras(static_cast<std::size_t>(sequence) & (ring_.capacity() - 1));
        extras.user_cookie = cmd.user_cookie;
        extras.session_id = cmd.session_id; // all three: the extras are a lap old
        extras.client_seq = cmd.client_seq;
        extras.duplicate = false;
        flags |= CoreCommand::kHasCookie;
    }
    slot.set_flags(flags);
}

bool PipelinedExchangeCore::await(std::int64_t sequence) {
    return await_for(sequence, std::chrono::nanoseconds::max());
}

bool PipelinedExchangeCore::await_for(std::int64_t sequence, std::chrono::nanoseconds limit) {
    if (sequence < 0) {
        return false;
    }
    const auto began = std::chrono::steady_clock::now();
    while (results_stage_->sequence().get() < sequence) {
        if (results_stage_->barrier().alerted() || failed()
            || std::chrono::steady_clock::now() - began >= limit) {
            break;
        }
        std::this_thread::yield();
    }
    // A failed stage publishes past the failing message, raising its flag first, so a reader
    // who saw the sequence also sees the failure.
    return results_stage_->sequence().get() >= sequence && !failed_at_or_before(sequence);
}

bool PipelinedExchangeCore::failed_at_or_before(std::int64_t sequence) const {
    if (flusher_ != nullptr && flusher_->failed()) {
        return true; // what it could not write is not known to be before or after
    }
    if (replicator_ != nullptr && replicator_->failed()) {
        return true; // nor what it could not send
    }
    // The journal stage fails at the end of a block, and no command of that block was written.
    if (journal_stage_ != nullptr && flusher_ == nullptr && journal_stage_->failed()
        && sequence > journal_written_to_.load(std::memory_order_acquire)) {
        return true;
    }
    const auto hit = [sequence](const auto& stage) {
        return stage.failed() && stage.failure().sequence <= sequence;
    };
    if (hit(*grouping_) || hit(*results_stage_)
        || (journal_stage_ != nullptr && hit(*journal_stage_))) {
        return true;
    }
    for (const RiskShard& shard : risk_) {
        if (hit(*shard.master) || hit(*shard.slave)) {
            return true;
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (hit(*shard.stage)) {
            return true;
        }
    }
    return false;
}

const UserProfile* PipelinedExchangeCore::profile(std::int64_t uid) const {
    for (const RiskShard& shard : risk_) {
        if (const UserProfile* found = shard.users->find(uid)) {
            return found;
        }
    }
    return nullptr;
}

const OrderBook* PipelinedExchangeCore::book(std::int32_t symbol) const {
    for (const MatchingShard& shard : matching_) {
        if (const OrderBook* found = shard.router->book(symbol)) {
            return found;
        }
    }
    return nullptr;
}

std::vector<const OrderBook*> PipelinedExchangeCore::books() const {
    std::vector<const OrderBook*> all;
    for (const MatchingShard& shard : matching_) {
        shard.router->for_each_book(
            [&all](std::int32_t, const OrderBook& book) { all.push_back(&book); });
    }
    return all;
}

std::map<std::int32_t, std::int64_t> PipelinedExchangeCore::merged_fees() const {
    std::map<std::int32_t, std::int64_t> total;
    for (const RiskShard& shard : risk_) {
        shard.engine->for_each_fee(
            [&total](std::int32_t currency, std::int64_t amount) { total[currency] += amount; });
    }
    return total;
}

std::size_t PipelinedExchangeCore::total_profiles() const {
    std::size_t total = 0;
    for (const RiskShard& shard : risk_) {
        total += shard.users->profile_count();
    }
    return total;
}

std::size_t PipelinedExchangeCore::total_books() const {
    std::size_t total = 0;
    for (const MatchingShard& shard : matching_) {
        total += shard.router->symbol_count();
    }
    return total;
}

namespace {

struct MatchingRead {
    const MatchingEngineRouter* router;
    const MatcherEventPool* pool;
    std::vector<std::pair<std::int32_t, std::uint32_t>>* counts;
    PipelinedExchangeCore::ShardCapacity out;

    static void run(void* context) noexcept {
        auto& self = *static_cast<MatchingRead*>(context);
        self.out.books = static_cast<std::int64_t>(self.router->symbol_count());
        std::int64_t resting = 0;
        self.counts->clear();
        self.router->for_each_book([&](std::int32_t symbol, const OrderBook& book) {
            resting += static_cast<std::int64_t>(book.order_count());
            self.counts->emplace_back(symbol, book.commands());
        });
        self.out.resting_orders = resting;
        self.out.events_in_use = static_cast<std::int64_t>(self.pool->in_use());
        self.out.events_allocated = static_cast<std::int64_t>(self.pool->capacity());
        self.out.fresh = true;
    }
};

struct RiskRead {
    const UserProfileService* users;
    PipelinedExchangeCore::ShardCapacity out;

    static void run(void* context) noexcept {
        auto& self = *static_cast<RiskRead*>(context);
        self.out.profiles = static_cast<std::int64_t>(self.users->profile_count());
        self.out.fresh = true;
    }
};

} // namespace

std::vector<PipelinedExchangeCore::SymbolLoad> PipelinedExchangeCore::busiest_symbols(
    std::span<const std::pair<std::int32_t, std::uint32_t>> now,
    std::span<const std::pair<std::int32_t, std::uint32_t>> before,
    double seconds) {
    std::vector<SymbolLoad> loads;
    std::size_t j = 0;
    for (const auto& [symbol, count] : now) {
        while (j < before.size() && before[j].first < symbol) {
            ++j;
        }
        const bool seen =
            j < before.size() && before[j].first == symbol && before[j].second <= count;
        const std::uint32_t commands = seen ? count - before[j].second : count;
        if (commands != 0) {
            loads.push_back({.symbol = symbol, .commands = commands, .per_second = 0.0});
        }
    }
    const std::size_t kept = std::min(loads.size(), kBusiestSymbols);
    std::ranges::partial_sort(loads, loads.begin() + static_cast<std::ptrdiff_t>(kept),
                              [](const SymbolLoad& a, const SymbolLoad& b) {
                                  return a.commands != b.commands ? a.commands > b.commands
                                                                  : a.symbol < b.symbol;
                              });
    loads.resize(kept);
    for (SymbolLoad& load : loads) {
        load.per_second = seconds > 0.0 ? static_cast<double>(load.commands) / seconds : 0.0;
    }
    return loads;
}

PipelinedExchangeCore::Capacity PipelinedExchangeCore::capacity(
    std::chrono::nanoseconds wait) const {
    const std::lock_guard lock{capacity_mutex_};
    std::vector<MatchingRead> matching;
    std::vector<RiskRead> risk;
    matching.reserve(matching_.size());
    risk.reserve(risk_.size());
    for (std::size_t i = 0; i < matching_.size(); ++i) {
        matching.push_back(MatchingRead{.router = matching_[i].router.get(),
                                        .pool = matching_[i].pool.get(),
                                        .counts = &symbol_counts_[i].read,
                                        .out = {}});
    }
    for (const RiskShard& shard : risk_) {
        risk.push_back(RiskRead{.users = shard.users.get(), .out = {}});
    }
    capacity_.matching.resize(matching.size());
    capacity_.risk.resize(risk.size());

    if (!running()) {
        std::ranges::for_each(matching, [](MatchingRead& r) { MatchingRead::run(&r); });
        std::ranges::for_each(risk, [](RiskRead& r) { RiskRead::run(&r); });
    } else {
        std::vector<StageProbe> probes(matching.size() + risk.size());
        std::vector<StageBase*> stages;
        stages.reserve(probes.size());
        for (std::size_t i = 0; i < matching.size(); ++i) {
            probes[i].run = &MatchingRead::run;
            probes[i].context = &matching[i];
            stages.push_back(matching_[i].stage.get());
        }
        for (std::size_t i = 0; i < risk.size(); ++i) {
            probes[matching.size() + i].run = &RiskRead::run;
            probes[matching.size() + i].context = &risk[i];
            stages.push_back(risk_[i].master.get());
        }
        std::vector<bool> offered(probes.size());
        for (std::size_t i = 0; i < probes.size(); ++i) {
            offered[i] = stages[i]->offer_probe(probes[i]);
        }
        const auto until = std::chrono::steady_clock::now() + wait;
        const auto all_done = [&] {
            for (std::size_t i = 0; i < probes.size(); ++i) {
                if (offered[i] && !probes[i].done.load(std::memory_order_acquire)) {
                    return false;
                }
            }
            return true;
        };
        while (!all_done() && std::chrono::steady_clock::now() < until) {
            std::this_thread::yield();
        }
        for (std::size_t i = 0; i < probes.size(); ++i) {
            if (offered[i] && !probes[i].done.load(std::memory_order_acquire)) {
                static_cast<void>(stages[i]->withdraw_probe(probes[i]));
            }
        }
    }
    // A shard that did not answer within `wait` keeps its last read, marked stale.
    const auto read_at = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < matching.size(); ++i) {
        if (matching[i].out.fresh) {
            SymbolCounts& counts = symbol_counts_[i];
            const double seconds = std::chrono::duration<double>(read_at - counts.at).count();
            matching[i].out.busiest = busiest_symbols(counts.read, counts.before, seconds);
            matching[i].out.interval_seconds = seconds;
            std::swap(counts.read, counts.before);
            counts.at = read_at;
            capacity_.matching[i] = std::move(matching[i].out);
        } else {
            capacity_.matching[i].fresh = false;
            capacity_.matching[i].busiest.clear();
            capacity_.matching[i].interval_seconds = 0.0;
        }
    }
    for (std::size_t i = 0; i < risk.size(); ++i) {
        if (risk[i].out.fresh) {
            capacity_.risk[i] = risk[i].out;
        } else {
            capacity_.risk[i].fresh = false;
        }
    }
    return capacity_;
}

std::size_t PipelinedExchangeCore::events_in_use() const {
    std::size_t total = 0;
    for (const MatchingShard& shard : matching_) {
        total += shard.pool->in_use();
    }
    for (const RiskShard& shard : risk_) {
        total += shard.engine->report_pool().in_use();
    }
    return total;
}

void PipelinedExchangeCore::rebuild_move_restrictions(MoveRestrictions& restrictions) const {
    restrictions.clear();
    for (const RiskShard& shard : risk_) {
        shard.engine->for_each_move_fact(
            [&restrictions](std::int64_t uid, bool suspended, std::uint8_t account_class) {
                restrictions.set_user(uid, suspended, account_class);
            },
            [&restrictions](std::size_t account_class) {
                restrictions.set_class_mode(account_class, true);
            });
    }
}

bool PipelinedExchangeCore::validate_internal_state() const {
    for (const RiskShard& shard : risk_) {
        if (!shard.users->validate_internal_state()) {
            return false;
        }
    }
    MoveRestrictions expected{core_config_.risk.risk_processing_enabled};
    rebuild_move_restrictions(expected);
    for (const MatchingShard& shard : matching_) {
        if (!shard.router->validate_internal_state() || !shard.pool->validate_internal_state()
            || shard.router->move_restrictions().refused() != expected.refused()) {
            return false;
        }
    }
    return true;
}

std::optional<std::map<std::int32_t, std::vector<std::byte>>> PipelinedExchangeCore::
    run_report_query(const ReportQuery& query,
                     bool mark_for_replica,
                     std::int64_t* query_sequence) {
    const std::lock_guard lock{query_mutex_};
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(serialize(query)));
    const std::int32_t transfer_id = next_query_transfer_id_++;

    std::int64_t last = -1;
    for (const BinaryFrame& frame : frames) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_QUERY;
        cmd.user_cookie = transfer_id;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        if (!frame.last) {
            last = publish(cmd);
            continue;
        }
        // Named before the last frame is published.
        MultiProducerSequencer& sequencer = ring_.sequencer();
        last = sequencer.next();
        if (last == MultiProducerSequencer::kHalted) {
            return std::nullopt;
        }
        answers_.query_sequence.store(last, std::memory_order_release);
        if (query_sequence != nullptr) {
            *query_sequence = last;
        }
        if (mark_for_replica && replicator_ != nullptr) {
            replicator_->mark(last); // before the publish: nothing past it is journaled yet
        }
        fill_slot(last, cmd);
        // Stamped as `publish` stamps, so a sampled query's latency is its own, not a lap old.
        if (latency_->on()) {
            latency_->stamp(last, last, platform::ticks());
        }
        sequencer.publish(last);
    }

    // A late answer is never taken for a later query's: each names its own sequence.
    if (!await_for(last, query_wait_) || answers_.query_code != CommandResultCode::SUCCESS) {
        return std::nullopt;
    }
    return std::exchange(answers_.query_sections, {});
}

std::optional<TotalCurrencyBalanceReport> PipelinedExchangeCore::total_balance_report() {
    const auto sections = run_report_query({ReportType::TOTAL_CURRENCY_BALANCE, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }
    TotalCurrencyBalanceReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_total_balance(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<FuturesRiskReport> PipelinedExchangeCore::futures_risk_report() {
    const auto sections = run_report_query({ReportType::FUTURES_RISK, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }
    FuturesRiskReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_futures_risk(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<SingleUserReport> PipelinedExchangeCore::single_user_report(std::int64_t uid) {
    const auto sections = run_report_query({ReportType::SINGLE_USER_REPORT, uid});
    if (!sections.has_value()) {
        return std::nullopt;
    }
    SingleUserReport merged;
    merged.uid = uid;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_single_user(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<StateHashReport> PipelinedExchangeCore::state_hash_report() {
    const auto sections = run_report_query({ReportType::STATE_HASH, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }
    StateHashReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_state_hash(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

bool PipelinedExchangeCore::load_state(SnapshotStorage& from, std::int64_t snapshot_id) {
    for (RiskShard& shard : risk_) {
        const std::optional<std::vector<std::byte>> body =
            from.load(snapshot_id, SnapshotModule::RISK_ENGINE, shard.engine->shard().shard_id);
        if (!body.has_value()) {
            return false;
        }
        BytesReader in{*body};
        if (!shard.engine->read_snapshot(in) || !in.exhausted()) {
            return false;
        }
    }

    for (MatchingShard& shard : matching_) {
        const std::optional<std::vector<std::byte>> body =
            from.load(snapshot_id, SnapshotModule::MATCHING_ENGINE, shard.router->shard().shard_id);
        if (!body.has_value()) {
            return false;
        }
        BytesReader in{*body};
        if (!shard.router->read_snapshot(in) || !in.exhausted()) {
            return false;
        }
    }
    route_symbols_ = matching_.front().router->symbol_shards();
    // Move restrictions are the risk shards' state; matching shards do not snapshot them.
    for (MatchingShard& shard : matching_) {
        rebuild_move_restrictions(shard.router->move_restrictions());
    }

    // No session tables means no sessions; one of two, or an unreadable one, is a failure.
    const bool has_sequences = from.exists(snapshot_id, SnapshotModule::SESSIONS, 0);
    const bool has_outcomes = from.exists(snapshot_id, SnapshotModule::SESSIONS, 1);
    if (has_sequences != has_outcomes) {
        return false;
    }
    const std::optional<std::vector<std::byte>> sequences =
        has_sequences ? from.load(snapshot_id, SnapshotModule::SESSIONS, 0) : std::nullopt;
    const std::optional<std::vector<std::byte>> outcomes =
        has_outcomes ? from.load(snapshot_id, SnapshotModule::SESSIONS, 1) : std::nullopt;
    if (sequences.has_value() != has_sequences || outcomes.has_value() != has_outcomes) {
        return false;
    }
    session_sequences_.clear();
    session_outcomes_.clear();
    if (sequences.has_value()) {
        BytesReader in{*sequences};
        if (!session_sequences_.read_snapshot(in) || !in.exhausted()) {
            return false;
        }
    }
    if (outcomes.has_value()) {
        BytesReader in{*outcomes};
        if (!session_outcomes_.read_snapshot(in) || !in.exhausted()) {
            return false;
        }
    }
    return true;
}

bool PipelinedExchangeCore::recover(std::int64_t snapshot_id,
                                    bool replay_journal,
                                    JournalDamage damage) {
    if (running_) {
        return false;
    }

    // Only a whole snapshot from a core configured alike: another would answer differently.
    const std::optional<SnapshotDescriptor> descriptor = read_descriptor(*storage_, snapshot_id);
    if (!descriptor.has_value()
        || (descriptor->fingerprint != fingerprint_
            && descriptor->fingerprint != accepted_fingerprint_)) {
        return false;
    }

    // The whole chain is validated before anything loads, so damage leaves the core untouched;
    // a torn tail was never acknowledged and is not replayed.
    std::optional<JournalCut> cut;
    const std::optional<std::vector<std::int64_t>> chain = read_journal_chain(
        snapshot_id, replay_journal, replay_journal ? damage : JournalDamage::REFUSE, cut);
    if (!chain.has_value()) {
        return false;
    }
    // A cut in a base the journal had already left would orphan the later journal.
    if (cut.has_value() && journal_went_on_elsewhere(*chain)) {
        return false;
    }

    if (!load_state(*storage_, snapshot_id)) {
        return false;
    }
    replay_group_.clear();
    replayed_to_ = descriptor->sequence;
    note_replayed_time(descriptor->timestamp);

    // Cut only once the snapshot has loaded, so a failed load leaves the journal intact.
    if (cut.has_value()
        && !storage_->truncate_journal_partition(cut->base, cut->partition, cut->bytes)) {
        return false;
    }

    // Journal on in the chain's last base, so a later recovery follows the same chain; an
    // unreplayed journal is set aside, as resuming it would replay commands never run here.
    if (!replay_journal) {
        for (const std::int64_t base : *chain) {
            if (!storage_->discard_journal(base)) {
                return false;
            }
        }
        return storage_->start_journal(snapshot_id);
    }
    if (!storage_->start_journal(chain->back())) {
        return false;
    }

    bool applied_all = true;
    bool read_all = true;
    for (const std::int64_t base : *chain) {
        // No journal for a base is not a failure: the snapshot is then the whole state.
        try {
            static_cast<void>(storage_->for_each_journal_partition(
                base, [&](std::int32_t, bool, std::span<const std::byte> part) {
                    const JournalEnd end = read_journal(
                        part, [this, &applied_all](OrderCommand cmd, std::int64_t sequence) {
                            if (!applied_all) {
                                return;
                            }
                            // The journaled persist half is a boundary marker, not a command.
                            replayed_to_ = std::max(replayed_to_, sequence);
                            note_replayed_time(cmd.timestamp);
                            if (cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
                                return;
                            }
                            applied_all = replay_one(sequence, cmd);
                        });
                    read_all =
                        read_all && (end == JournalEnd::CLEAN || end == JournalEnd::TORN_TAIL);
                }));
        } catch (const JournalUnreadable&) {
            read_all = false; // read a moment ago, and not now
        }
    }

    // The live core settled its last group on the way down.
    settle_replayed_group();

    return read_all && applied_all;
}

bool PipelinedExchangeCore::replay_journal_record(OrderCommand cmd, std::int64_t sequence) {
    if (running_) {
        return false;
    }
    note_replayed_time(cmd.timestamp);
    if (cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
        return true;
    }
    return replay_one(sequence, cmd);
}

std::optional<std::vector<std::int64_t>> PipelinedExchangeCore::read_journal_chain(
    std::int64_t snapshot_id,
    bool strict,
    JournalDamage damage,
    std::optional<JournalCut>& cut) {
    std::vector<std::int64_t> chain;
    std::int64_t base = snapshot_id;
    for (;;) {
        // It went on elsewhere if its last record persists a snapshot the journal moved to.
        bool ends_with_persist = false;
        std::int64_t persisted_id = 0;
        bool readable = true;
        try {
            static_cast<void>(storage_->for_each_journal_partition(
                base, [&](std::int32_t partition, bool last, std::span<const std::byte> part) {
                    if (!readable) {
                        return;
                    }
                    std::size_t stopped_at = 0;
                    const JournalEnd end = read_journal(
                        part,
                        [&](const OrderCommand& cmd, std::int64_t) {
                            ends_with_persist = cmd.command == OrderCommandType::PERSIST_STATE_RISK;
                            persisted_id = cmd.order_id;
                        },
                        &stopped_at);
                    if (end == JournalEnd::CORRUPT && last
                        && damage == JournalDamage::TRUNCATE_LAST_PARTITION) {
                        cut = JournalCut{.base = base, .partition = partition, .bytes = stopped_at};
                        return;
                    }
                    readable = end == JournalEnd::CLEAN || end == JournalEnd::TORN_TAIL;
                }));
        } catch (const JournalUnreadable&) {
            readable = false;
        }
        chain.push_back(base);
        if (cut.has_value()) {
            return chain; // what followed the damage is not read
        }
        if (!readable) {
            if (strict) {
                return std::nullopt;
            }
            return chain;
        }
        // Ids are never reused, so a chain that returns to a base it passed is not one.
        const bool seen = std::find(chain.begin(), chain.end(), persisted_id) != chain.end();
        if (!ends_with_persist || seen || !journal_moved_to(persisted_id)) {
            return chain;
        }
        base = persisted_id;
    }
}

bool PipelinedExchangeCore::journal_went_on_elsewhere(const std::vector<std::int64_t>& chain) {
    const auto goes_on_in = [this](std::int64_t base) -> std::optional<std::int64_t> {
        bool ends_with_persist = false;
        std::int64_t persisted_id = 0;
        bool readable = true;
        try {
            static_cast<void>(storage_->for_each_journal_partition(
                base, [&](std::int32_t, bool, std::span<const std::byte> part) {
                    if (!readable) {
                        return;
                    }
                    const JournalEnd end =
                        read_journal(part, [&](const OrderCommand& cmd, std::int64_t) {
                            ends_with_persist = cmd.command == OrderCommandType::PERSIST_STATE_RISK;
                            persisted_id = cmd.order_id;
                        });
                    readable = end == JournalEnd::CLEAN || end == JournalEnd::TORN_TAIL;
                }));
        } catch (const JournalUnreadable&) {
            readable = false;
        }
        if (!readable || !ends_with_persist || !journal_moved_to(persisted_id)) {
            return std::nullopt;
        }
        return persisted_id;
    };
    const auto in_chain = [&chain](std::int64_t base) {
        return std::ranges::find(chain, base) != chain.end();
    };

    // Any base the journal can have moved to has its shard halves stored or a journal.
    std::vector<std::int64_t> candidates =
        storage_->snapshot_ids(SnapshotModule::RISK_ENGINE, risk_.front().engine->shard().shard_id);
    const std::vector<std::int64_t> journaled = storage_->journal_base_ids();
    candidates.insert(candidates.end(), journaled.begin(), journaled.end());
    std::ranges::sort(candidates);
    const auto [repeated, candidates_end] = std::ranges::unique(candidates);
    candidates.erase(repeated, candidates_end);
    for (const std::int64_t id : candidates) {
        if (in_chain(id) || !journal_moved_to(id)) {
            continue;
        }
        try {
            // No journal, nothing to orphan; one set aside is not listed.
            if (storage_->journal_partitions(id).empty()) {
                continue;
            }
        } catch (const JournalUnreadable&) {
            return true;
        }
        // One before the chain leads into it; ids are never reused, so a looping walk is not one.
        std::vector<std::int64_t> walked;
        std::int64_t base = id;
        bool leads_in = false;
        while (std::ranges::find(walked, base) == walked.end()) {
            walked.push_back(base);
            const std::optional<std::int64_t> next = goes_on_in(base);
            if (!next.has_value()) {
                break;
            }
            if (in_chain(*next)) {
                leads_in = true;
                break;
            }
            base = *next;
        }
        if (!leads_in) {
            return true;
        }
    }
    return false;
}

bool PipelinedExchangeCore::journal_moved_to(std::int64_t snapshot_id) {
    if (shard_halves_stored(snapshot_id)) {
        return true;
    }
    try {
        return !storage_->journal_partitions(snapshot_id).empty();
    } catch (const JournalUnreadable&) {
        // Taken as moved, so the chain fails on the unreadable journal rather than skipping it.
        return true;
    }
}

bool PipelinedExchangeCore::snapshot_id_taken(std::int64_t snapshot_id) {
    if (storage_->exists(snapshot_id, SnapshotModule::DESCRIPTOR, 0)
        || storage_->exists(snapshot_id, SnapshotModule::SESSIONS, 0)
        || storage_->exists(snapshot_id, SnapshotModule::SESSIONS, 1)) {
        return true;
    }
    for (const RiskShard& shard : risk_) {
        if (storage_->exists(snapshot_id, SnapshotModule::RISK_ENGINE,
                             shard.engine->shard().shard_id)) {
            return true;
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (storage_->exists(snapshot_id, SnapshotModule::MATCHING_ENGINE,
                             shard.router->shard().shard_id)) {
            return true;
        }
    }
    try {
        return !storage_->journal_partitions(snapshot_id).empty();
    } catch (const JournalUnreadable&) {
        return true;
    }
}

bool PipelinedExchangeCore::shard_halves_stored(std::int64_t snapshot_id) {
    for (const RiskShard& shard : risk_) {
        if (!storage_->exists(snapshot_id, SnapshotModule::RISK_ENGINE,
                              shard.engine->shard().shard_id)) {
            return false;
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (!storage_->exists(snapshot_id, SnapshotModule::MATCHING_ENGINE,
                              shard.router->shard().shard_id)) {
            return false;
        }
    }
    return true;
}

void PipelinedExchangeCore::set_replication(ReplicationEndpoint& endpoint) {
    if (replicator_ == nullptr) {
        throw std::logic_error{"set_replication on a core without PipelineConfig::replication"};
    }
    replicator_->set_endpoint(endpoint);
}

void PipelinedExchangeCore::set_peer_key(const PeerKey& key) {
    if (replicator_ == nullptr) {
        throw std::logic_error{"set_peer_key on a core without PipelineConfig::replication"};
    }
    if (running_) {
        throw std::logic_error{"set_peer_key on a running core"};
    }
    replicator_->set_peer_key(key);
}

void PipelinedExchangeCore::set_epoch(std::uint64_t epoch) {
    if (running_) {
        throw std::logic_error{"set_epoch on a running core"};
    }
    if (replicator_ != nullptr) {
        replicator_->set_epoch(epoch);
    }
}

void PipelinedExchangeCore::set_previous_run(std::uint64_t epoch, std::int64_t last) {
    if (running_) {
        throw std::logic_error{"set_previous_run on a running core"};
    }
    previous_run_ = Replicator::PreviousRun{
        .epoch = epoch, .last = last, .hash = serialize(state_hash_stopped())};
    if (replicator_ != nullptr) {
        replicator_->set_previous_run(*previous_run_);
    }
}

bool PipelinedExchangeCore::handover(std::int64_t last) {
    return replicator_ != nullptr && replicator_->handover(last);
}

void PipelinedExchangeCore::set_lease(const std::atomic<std::int64_t>& until) {
    if (replicator_ != nullptr) {
        replicator_->set_lease(until);
    }
}

void PipelinedExchangeCore::set_progress(const std::atomic<std::int64_t>& until) {
    if (replicator_ != nullptr) {
        replicator_->set_progress(until);
    }
}

void PipelinedExchangeCore::fence(const char* why) noexcept {
    // Not left to the replicator's loop, which a slow read could hold up while orders keep
    // coming; halted first, so whoever sees the core failed is already refused.
    ring_.sequencer().halt();
    const char* none = nullptr;
    static_cast<void>(fenced_.compare_exchange_strong(none, why, std::memory_order_acq_rel));
    if (replicator_ != nullptr) {
        replicator_->fence(why);
    }
}

bool PipelinedExchangeCore::begin_run(SnapshotStorage& to, std::int64_t timestamp) {
    if (running_) {
        return false;
    }
    // The rest of the last group was never answered; clients resend it into the new run.
    settle_replayed_group();
    replayed_to_ = -1;
    // Leftover parts of a cut-short attempt would mix with the new run's.
    if (!to.drop_snapshot(0)) {
        return false;
    }
    return snapshot_stopped(to, 0, timestamp);
}

std::optional<bool> PipelinedExchangeCore::probe_replica(std::chrono::milliseconds wait) {
    switch (probe_standby(wait)) {
    case ProbeOutcome::MATCHED:
        return true;
    case ProbeOutcome::MISMATCHED:
        return false;
    case ProbeOutcome::UNMARKED:
    case ProbeOutcome::UNANSWERED:
        break;
    }
    return std::nullopt;
}

PipelinedExchangeCore::ProbeOutcome PipelinedExchangeCore::probe_standby(
    std::chrono::milliseconds wait) {
    if (replicator_ == nullptr || !running_) {
        return ProbeOutcome::UNANSWERED;
    }
    // The query's own sequence, not a member another query can overwrite meanwhile.
    std::int64_t query_sequence = -1;
    const auto sections = run_report_query({ReportType::STATE_HASH, 0}, true, &query_sequence);
    if (!sections.has_value()) {
        return ProbeOutcome::UNANSWERED;
    }
    // Answered, so the journal stage is past the query too: with no record after it for a
    // while, REACHED takes the standby's hash once the frames before the query are sent.
    replicator_->reached(query_sequence);
    StateHashReport mine;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_state_hash(payload);
        if (!partial.has_value()) {
            return ProbeOutcome::UNANSWERED;
        }
        mine.merge(*partial);
    }
    // The query began a group, so every group before it is whole at its sequence, here and on
    // the standby, which takes its hash where the MARK says, before any record past it.
    const Replicator::ProbeAnswer theirs = replicator_->probe(query_sequence, mine, wait);
    if (!theirs.answered) {
        return ProbeOutcome::UNANSWERED;
    }
    if (!theirs.standby.has_value()) {
        return ProbeOutcome::UNMARKED;
    }
    return theirs.standby->hashes == mine.hashes ? ProbeOutcome::MATCHED : ProbeOutcome::MISMATCHED;
}

bool PipelinedExchangeCore::apply_record(OrderCommand& cmd, std::int64_t sequence) {
    // A frame sent again, or written twice, applies once.
    if (sequence <= replayed_to_) {
        return true;
    }
    replayed_to_ = sequence;
    note_replayed_time(cmd.timestamp);
    applied_time_.store(cmd.timestamp, std::memory_order_relaxed);
    if (cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
        return true;
    }
    return replay_one(sequence, cmd);
}

bool PipelinedExchangeCore::apply_journal_frame(std::span<const std::byte> frame,
                                                const GroupBoundary& at_boundary,
                                                std::int64_t mark,
                                                const std::function<void()>& at_mark) {
    if (running_) {
        return false;
    }
    bool applied_all = true;
    bool boundary_due = static_cast<bool>(at_boundary);
    bool mark_due = mark >= 0 && static_cast<bool>(at_mark);
    const JournalEnd end = read_journal(frame, [&](OrderCommand cmd, std::int64_t sequence) {
        if (!applied_all) {
            return;
        }
        // The probe's query began a group on the primary, so the groups before it are whole.
        if (mark_due && sequence > mark) {
            mark_due = false;
            settle_replayed_group();
            at_mark();
        }
        // A boundary: no group held, or this record begins another; the one before settles first.
        if (boundary_due && sequence > replayed_to_
            && cmd.command != OrderCommandType::PERSIST_STATE_RISK
            && (replay_group_.empty() || cmd.events_group != replay_group_id_)) {
            boundary_due = false;
            settle_replayed_group();
            if (!at_boundary()) {
                applied_all = false;
                return;
            }
        }
        applied_all = apply_record(cmd, sequence);
    });
    return end == JournalEnd::CLEAN && applied_all;
}

namespace {

// Descriptor layout: "ECSD", a version, the sequence, the timestamp, the
// configuration's fingerprint and the state hash.
constexpr std::int32_t kDescriptorMagic = 0x45435344;
constexpr std::int32_t kDescriptorVersion = 1;

} // namespace

bool PipelinedExchangeCore::snapshot_stopped(SnapshotStorage& to,
                                             std::int64_t snapshot_id,
                                             std::int64_t timestamp) {
    if (running_ || !replay_group_.empty()) {
        return false;
    }
    const std::int64_t sequence = replayed_to_;
    for (const RiskShard& shard : risk_) {
        BytesWriter body;
        shard.engine->write_snapshot(body);
        if (!to.store(snapshot_id, sequence, timestamp, SnapshotModule::RISK_ENGINE,
                      shard.engine->shard().shard_id, body.bytes())) {
            return false;
        }
    }
    for (const MatchingShard& shard : matching_) {
        BytesWriter body;
        shard.router->write_snapshot(body);
        if (!to.store(snapshot_id, sequence, timestamp, SnapshotModule::MATCHING_ENGINE,
                      shard.router->shard().shard_id, body.bytes())) {
            return false;
        }
    }
    {
        BytesWriter body;
        session_sequences_.write_snapshot(body);
        if (!to.store(snapshot_id, sequence, timestamp, SnapshotModule::SESSIONS, 0,
                      body.bytes())) {
            return false;
        }
    }
    {
        BytesWriter body;
        session_outcomes_.write_snapshot(body);
        if (!to.store(snapshot_id, sequence, timestamp, SnapshotModule::SESSIONS, 1,
                      body.bytes())) {
            return false;
        }
    }
    // Last: the descriptor is what makes the others a snapshot.
    return to.store(snapshot_id, sequence, timestamp, SnapshotModule::DESCRIPTOR, 0,
                    descriptor_bytes(sequence, timestamp, state_hash_stopped(), fingerprint_));
}

std::vector<std::byte> PipelinedExchangeCore::descriptor_bytes(std::int64_t sequence,
                                                               std::int64_t timestamp,
                                                               const StateHashReport& hash,
                                                               std::uint64_t fingerprint) {
    BytesWriter body;
    body.write_i32(kDescriptorMagic);
    body.write_i32(kDescriptorVersion);
    body.write_i64(sequence);
    body.write_i64(timestamp);
    body.write_i64(static_cast<std::int64_t>(fingerprint));
    const std::vector<std::byte> bytes = serialize(hash);
    body.write_i32(static_cast<std::int32_t>(bytes.size()));
    body.write_bytes(bytes);
    const std::span<const std::byte> out = body.bytes();
    return {out.begin(), out.end()};
}

std::optional<PipelinedExchangeCore::SnapshotDescriptor> PipelinedExchangeCore::read_descriptor(
    SnapshotStorage& from,
    std::int64_t snapshot_id) {
    const std::optional<std::vector<std::byte>> body =
        from.load(snapshot_id, SnapshotModule::DESCRIPTOR, 0);
    if (!body.has_value()) {
        return std::nullopt;
    }
    BytesReader in{*body};
    const std::optional<std::int32_t> magic = in.read_i32();
    const std::optional<std::int32_t> version = in.read_i32();
    const std::optional<std::int64_t> sequence = in.read_i64();
    const std::optional<std::int64_t> timestamp = in.read_i64();
    const std::optional<std::int64_t> fingerprint = in.read_i64();
    const std::optional<std::int32_t> length = in.read_i32();
    if (magic != kDescriptorMagic || version != kDescriptorVersion || !sequence.has_value()
        || !timestamp.has_value() || !fingerprint.has_value() || !length.has_value() || *length < 0
        || static_cast<std::size_t>(*length) != in.remaining()) {
        return std::nullopt;
    }
    std::optional<StateHashReport> hash = deserialize_state_hash(in.rest());
    if (!hash.has_value()) {
        return std::nullopt;
    }
    return SnapshotDescriptor{.sequence = *sequence,
                              .timestamp = *timestamp,
                              .hash = std::move(*hash),
                              .fingerprint = static_cast<std::uint64_t>(*fingerprint)};
}

std::optional<PipelinedExchangeCore::SnapshotDescriptor> PipelinedExchangeCore::recover_stopped(
    SnapshotStorage& from,
    std::int64_t snapshot_id) {
    if (running_) {
        return std::nullopt;
    }
    std::optional<SnapshotDescriptor> descriptor = read_descriptor(from, snapshot_id);
    if (!descriptor.has_value() || descriptor->fingerprint != fingerprint_
        || !load_state(from, snapshot_id)) {
        return std::nullopt;
    }
    replay_group_.clear();
    replayed_to_ = descriptor->sequence;
    note_replayed_time(descriptor->timestamp);
    return descriptor;
}

bool PipelinedExchangeCore::replay_journal_after(SnapshotStorage& from, std::int64_t base) {
    if (running_) {
        return false;
    }
    try {
        const std::int64_t after = replayed_to_;
        bool first = true;
        // A journal that still has partition 1 holds everything since it began; otherwise a first
        // record past `after + 1` is a gap.
        const std::vector<std::int32_t> partitions = from.journal_partitions(base);
        const bool from_its_start = !partitions.empty() && partitions.front() == 1;
        // A hole between partitions is refused: past it the store would replay short and diverge.
        // Partition numbers are checked, not sequences, which skip unjournaled commands.
        for (std::size_t i = 1; i < partitions.size(); ++i) {
            if (partitions[i] - partitions[i - 1] != 1) {
                return false;
            }
        }
        for (const std::int32_t partition : partitions) {
            const std::optional<std::vector<std::byte>> bytes =
                from.read_journal_partition(base, partition);
            if (!bytes.has_value()) {
                return false; // listed, then gone: not a journal to trust
            }
            bool applied_all = true;
            bool gap = false;
            const JournalEnd end =
                read_journal(*bytes, [&](OrderCommand cmd, std::int64_t sequence) {
                    if (first) {
                        first = false;
                        gap = after >= 0 && !from_its_start && sequence > after + 1;
                    }
                    if (applied_all && !gap) {
                        applied_all = apply_record(cmd, sequence);
                    }
                });
            if (gap || !applied_all || (end != JournalEnd::CLEAN && end != JournalEnd::TORN_TAIL)) {
                return false;
            }
        }
        return true;
    } catch (const JournalUnreadable&) {
        return false;
    }
}

StateHashReport PipelinedExchangeCore::state_hash_stopped() const {
    StateHashReport merged;
    const ReportQuery query{ReportType::STATE_HASH, 0};
    const auto add = [&merged](const std::optional<std::vector<std::byte>>& payload) {
        if (payload.has_value()) {
            if (const std::optional<StateHashReport> partial = deserialize_state_hash(*payload)) {
                merged.merge(*partial);
            }
        }
    };
    for (const RiskShard& shard : risk_) {
        add(shard.engine->process_report(query));
    }
    for (const MatchingShard& shard : matching_) {
        add(shard.router->process_report(query));
    }
    return merged;
}

std::optional<SingleUserReport> PipelinedExchangeCore::single_user_report_stopped(
    std::int64_t uid) const {
    const ReportQuery query{ReportType::SINGLE_USER_REPORT, uid};
    SingleUserReport merged;
    merged.uid = uid;
    // A shard the query does not concern answers nothing; an unreadable answer fails the report.
    const auto add = [&merged](const std::optional<std::vector<std::byte>>& payload) {
        if (!payload.has_value()) {
            return true;
        }
        const std::optional<SingleUserReport> partial = deserialize_single_user(*payload);
        if (partial.has_value()) {
            merged.merge(*partial);
        }
        return partial.has_value();
    };
    for (const RiskShard& shard : risk_) {
        if (!add(shard.engine->process_report(query))) {
            return std::nullopt;
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (!add(shard.router->process_report(query))) {
            return std::nullopt;
        }
    }
    return merged;
}

bool PipelinedExchangeCore::replay_one(std::int64_t sequence, OrderCommand& cmd) {
    // Settled per journaled group, as live: settling each command at once would accept orders
    // live refused, as a cancel's release is invisible within its group.
    if (!replay_group_.empty() && cmd.events_group != replay_group_id_) {
        settle_replayed_group();
    }
    replay_group_id_ = cmd.events_group;

    // As the grouping stage does live: a duplicate is not run.
    const bool identified = cmd.client_seq >= 1 && is_journaled(cmd.command);
    if (cmd.command == OrderCommandType::RESET) {
        session_sequences_.clear();
        session_outcomes_.clear();
    } else if (identified && !session_sequences_.admit(cmd.session_id, cmd.client_seq)) {
        return true;
    }

    cmd.result_code = CommandResultCode::NEW;
    cmd.matcher_event = kNoEvent;
    cmd.market_data = nullptr;

    for (RiskShard& shard : risk_) {
        static_cast<void>(shard.engine->pre_process(sequence, cmd));
    }
    if (cmd.command == OrderCommandType::MOVE_SYMBOL && matching_.size() > 1
        && SymbolShards::check_move(cmd.symbol, cmd.size, config_.matching_shards - 1)
               == CommandResultCode::SUCCESS) {
        // One thread runs every shard, so the old owner hands the book over first.
        const auto from = static_cast<std::size_t>(route_symbols_.owner(cmd.symbol));
        matching_[from].router->process(sequence, cmd);
        for (std::size_t i = 0; i < matching_.size(); ++i) {
            if (i != from) {
                matching_[i].router->process(sequence, cmd);
            }
        }
    } else {
        for (MatchingShard& shard : matching_) {
            shard.router->process(sequence, cmd);
        }
    }
    // Counted as the grouping stage routes it, before the command moves anything.
    if (MatchingEngineRouter::routes_by_symbol(cmd.command)
        && config_.matching_shards - 1 < stages::Route::kEveryShard) {
        const std::int32_t owner = route_symbols_.owner(cmd.symbol);
        MatchingEngineRouter& router = *matching_[static_cast<std::size_t>(owner)].router;
        router.count_routed();
        cmd.matching_shard = static_cast<std::int8_t>(owner);
        cmd.set_shard_sequence(router.routed());
    }
    route_symbols_.apply(cmd.command, cmd.symbol, cmd.size);

    if (identified) {
        session_outcomes_.record(cmd.session_id, cmd.client_seq, cmd.result_code);
    }

    replay_group_.push_back(cmd);
    return true;
}

void PipelinedExchangeCore::settle_replayed_group() {
    // The book's own L2 buffer suffices only because R2 writes the cached prices without
    // reading them.
    const EventPoolView view{std::span<MatcherEventPool* const>{pools_}};
    for (OrderCommand& cmd : replay_group_) {
        for (RiskShard& shard : risk_) {
            shard.engine->post_process(cmd, view);
        }
        if (replayed_) {
            replayed_(cmd, view);
        }
        split_chain_by_pool(std::span<MatcherEventPool* const>{pools_}, cmd.matcher_event,
                            [](MatcherEventPool& pool, EventRef run) { pool.release_chain(run); });
        cmd.matcher_event = kNoEvent;
    }
    replay_group_.clear();
}

CommandResultCode PipelinedExchangeCore::snapshot(std::int64_t snapshot_id,
                                                  std::int64_t timestamp) {
    // Adjacent in one group, so both halves describe the same instant.
    OrderCommand matching{};
    matching.command = OrderCommandType::PERSIST_STATE_MATCHING;
    matching.order_id = snapshot_id;
    matching.symbol = -1;
    matching.timestamp = timestamp;

    OrderCommand risk{};
    risk.command = OrderCommandType::PERSIST_STATE_RISK;
    risk.order_id = snapshot_id;
    risk.symbol = -1;
    risk.timestamp = timestamp;

    const std::lock_guard lock{snapshot_mutex_};
    const auto began = std::chrono::steady_clock::now();
    const auto nanos_since = [](std::chrono::steady_clock::time_point from) {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                              std::chrono::steady_clock::now() - from)
                                              .count());
    };
    std::uint64_t pause_nanos = 0;
    SnapshotWriter::Outcome written;
    const auto finish = [&](CommandResultCode code, std::int64_t sequence) {
        const auto ended = std::chrono::steady_clock::now();
        std::optional<std::uint64_t> bytes;
        if (code == CommandResultCode::SUCCESS && storage_ != nullptr) {
            bytes = storage_->snapshot_bytes(snapshot_id);
        }
        const std::lock_guard stats{snapshot_stats_mutex_};
        if (code != CommandResultCode::SUCCESS) {
            ++snapshot_stats_.failed;
            return code;
        }
        ++snapshot_stats_.taken;
        snapshot_stats_.last_id = snapshot_id;
        snapshot_stats_.last_sequence = sequence;
        snapshot_stats_.last_nanos = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(ended - began).count());
        snapshot_stats_.last_pause_nanos = pause_nanos;
        snapshot_stats_.last_capture_nanos = written.capture_nanos;
        snapshot_stats_.last_write_nanos = written.write_nanos;
        snapshot_stats_.last_bytes = bytes;
        snapshot_stats_.last_end = ended;
        return code;
    };

    // A stopped core would run the pair, unasked, at the next start; see `snapshot_stopped`.
    if (!running_) {
        return finish(CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED, -1);
    }
    // Refused before publishing: the store would refuse parts only after the journal moved, and
    // a base already journaled would then hold two stretches of commands.
    if (snapshot_id_taken(snapshot_id)) {
        return finish(CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED, -1);
    }
    snapshot_writer_.begin(snapshot_id);

    // One claim for both, so no other producer can put a command between them.
    MultiProducerSequencer& sequencer = ring_.sequencer();
    const std::int64_t second = sequencer.next(2);
    if (second == MultiProducerSequencer::kHalted) {
        snapshot_writer_.abandon();
        return finish(CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED, second);
    }
    const std::int64_t first = second - 1;
    fill_slot(first, matching);
    fill_slot(second, risk);
    // Stamped as `publish_all` stamps: a sampled half's latency is the pause it took.
    if (latency_->on()) {
        latency_->stamp(first, second, platform::ticks());
    }
    sequencer.publish(first, second);
    const auto published = std::chrono::steady_clock::now();

    if (!await(second)) {
        snapshot_writer_.abandon();
        return finish(CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED, second);
    }
    pause_nanos = nanos_since(published);

    // Not read from the ring: another producer may have reused both slots by now.
    const CommandResultCode captured =
        merge_to_first_failed({answers_.persist_matching, answers_.persist_risk});

    // Stored even after a failed capture: the journal may have moved to this base.
    const std::size_t expected = risk_.size() + matching_.size() + 2; // and both session tables
    written = snapshot_writer_.write(*storage_, expected);
    if (captured != CommandResultCode::SUCCESS) {
        return finish(captured, second);
    }
    if (!written.whole) {
        return finish(written.refused == SnapshotModule::MATCHING_ENGINE
                          ? CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED
                          : CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED,
                      second);
    }
    return finish(CommandResultCode::SUCCESS, second);
}

PipelinedExchangeCore::SnapshotStats PipelinedExchangeCore::snapshot_stats() const {
    const std::lock_guard lock{snapshot_stats_mutex_};
    return snapshot_stats_;
}

bool PipelinedExchangeCore::failed() const noexcept {
    if (fenced_.load(std::memory_order_acquire) != nullptr) {
        return true;
    }
    if (flusher_ != nullptr && flusher_->failed()) {
        return true;
    }
    if (replicator_ != nullptr && replicator_->failed()) {
        return true;
    }
    if (grouping_->failed() || results_stage_->failed()
        || (journal_stage_ != nullptr && journal_stage_->failed())) {
        return true;
    }
    for (const RiskShard& shard : risk_) {
        if (shard.master->failed() || shard.slave->failed()) {
            return true;
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (shard.stage->failed()) {
            return true;
        }
    }
    return false;
}

StageFailure PipelinedExchangeCore::failure() const {
    if (const char* why = fenced_.load(std::memory_order_acquire)) {
        // First: a fenced core stays down, whatever else failed as it went.
        return StageFailure{.failed = true, .sequence = 0, .what = why};
    }
    if (flusher_ != nullptr && flusher_->failed()) {
        // Written before the flusher's flag, so the acquire in `failed()` makes it visible.
        std::string what = "journal flush failed";
        if (storage_ != nullptr) {
            if (const std::error_code why = storage_->journal_error()) {
                what += ": " + why.message();
            }
        }
        return StageFailure{.failed = true, .sequence = 0, .what = std::move(what)};
    }
    if (replicator_ != nullptr && replicator_->failed()) {
        return StageFailure{.failed = true, .sequence = 0, .what = replicator_->failure()};
    }
    // A failure record is safe to read only once its acquiring `failed()` answered true.
    if (grouping_->failed()) {
        return grouping_->failure();
    }
    if (journal_stage_ != nullptr && journal_stage_->failed()) {
        return journal_stage_->failure();
    }
    for (const RiskShard& shard : risk_) {
        if (shard.master->failed()) {
            return shard.master->failure();
        }
        if (shard.slave->failed()) {
            return shard.slave->failure();
        }
    }
    for (const MatchingShard& shard : matching_) {
        if (shard.stage->failed()) {
            return shard.stage->failure();
        }
    }
    if (results_stage_->failed()) {
        return results_stage_->failure();
    }
    return StageFailure{};
}

namespace stages {

bool Journal::wait_for(const std::vector<const Sequence*>& stages, std::int64_t sequence) const {
    while (!all_reached(stages, sequence)) {
        if (ring->sequencer().halted()) {
            return false;
        }
        std::this_thread::yield();
    }
    return true;
}

bool Journal::persisted(std::int64_t sequence, std::int64_t snapshot_id) const {
    if (*matching_half < 0 || *matching_half_id != snapshot_id || !*matching_half_ok) {
        return false;
    }
    // This slot, not the matching half's: this stage has not passed it, so it is not reused.
    return wait_for(*risk_done, sequence) && is_success_like((*ring)[sequence].result_code);
}

void Journal::start_base(std::int64_t snapshot_id) const {
    // What the flusher holds is written and synced to the old base first.
    if (flusher != nullptr && !flusher->drain()) {
        throw_journal_failure(**storage, "journal write failed");
    }
    if (!(*storage)->start_journal(snapshot_id)) {
        throw_journal_failure(**storage, "could not start a journal for the new snapshot");
    }
}

void Deliver::note_reset_or_persist(std::int64_t sequence, CoreCommand& cmd) const {
    if (cmd.command == OrderCommandType::RESET) {
        outcomes->clear();
        return;
    }
    // A part failing here leaves no descriptor, so recovery replays from the snapshot before.
    if (persist_outcomes != nullptr && *persist_outcomes) {
        cas_result(cmd, (*persist_outcomes)(sequence, cmd), CommandResultCode::SUCCESS,
                   CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED);
    }
    const bool whole = is_success_like(cmd.result_code)
                       && answers->persist_matching_id == cmd.order_id
                       && is_success_like(answers->persist_matching);
    if (whole && persist_descriptor != nullptr && *persist_descriptor) {
        cas_result(cmd, (*persist_descriptor)(sequence, cmd), CommandResultCode::SUCCESS,
                   CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED);
    }
}

void Deliver::answer_query(const EventPoolView& view, const CoreCommand& cmd) const {
    answers->query_code = cmd.result_code;
    if (cmd.result_code == CommandResultCode::SUCCESS) {
        auto sections = collect_report_sections(view, cmd.matcher_event);
        if (sections.has_value()) {
            answers->query_sections = std::move(*sections);
        } else {
            answers->query_code = CommandResultCode::BINARY_COMMAND_FAILED;
        }
    }
}

} // namespace stages

} // namespace oeme::core
