// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/clock_key.hpp"
#include "oeme/core/pipeline/event_return_queue.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/journal_flusher.hpp"
#include "oeme/core/persistence/snapshot_writer.hpp"
#include "oeme/core/replication/replicator.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipeline_stages.hpp"
#include "oeme/core/pipeline/core_counters.hpp"
#include "oeme/core/common/tick_rate.hpp"
#include "oeme/core/disruptor/ring_buffer.hpp"
#include "oeme/core/model/shard.hpp"

#include <array>
#include <cassert>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "oeme/core/common/platform.hpp"

namespace oeme::core {

struct PipelineConfig {
    std::size_t ring_buffer_size = 0;

    /// The journal holds a slot until synced, so its ring must cover a whole sync round.
    static constexpr std::size_t kDefaultRingSize = 16'384;
    static constexpr std::size_t kJournalingRingSize = 65'536;
    [[nodiscard]] static constexpr std::size_t default_ring_size(bool journaling) noexcept {
        return journaling ? kJournalingRingSize : kDefaultRingSize;
    }

    CoreWaitStrategy wait_strategy = CoreWaitStrategy::BLOCKING;

    /// Both powers of two; at most 64 risk shards and fewer than 256 shards in all.
    std::int32_t matching_shards = 1;
    std::int32_t risk_shards = 1;

    /// With journaling on, nothing is answered before it is durable.
    bool journaling_enabled = false;

    bool group_commit = true;

    int flush_cpu = -1;
    int sync_cpu = -1;

    std::size_t journal_compressors = 3;

    std::vector<int> compress_cpus{};

    std::chrono::nanoseconds journal_linger{std::chrono::microseconds{50}};

    /// Answers wait for a standby to hold a command instead of the local disk; needs group commit.
    bool replication = false;
    int replica_cpu = -1;
    std::size_t replica_retained_bytes = Replicator::Config{}.retained_bytes;
    Replicator::Config::OnLoss replica_on_loss = Replicator::Config::OnLoss::DEGRADE;
    std::chrono::milliseconds replica_loss_timeout = Replicator::Config{}.loss_timeout;
    /// A standby refuses another epoch; a primary told of a newer one halts.
    std::uint64_t replica_epoch = 0;
    const ReplicationClock* replica_clock = nullptr;

    /// In `start`'s order: grouping, journal if on, each risk shard, each matching shard, results.
    std::vector<int> pinned_cpus{};

    std::int64_t msgs_in_group_limit = 0;
    static constexpr std::int64_t kDefaultGroupLimit = 4096;
    std::chrono::nanoseconds max_group_duration{std::chrono::microseconds{10}};
    std::chrono::nanoseconds l2_refresh_interval{std::chrono::milliseconds{10}};

    /// R1 answers before R2 settles, re-checking a refusal after; answers equal settling first.
    bool risk_ahead = true;

    bool measure_stage_busy = false;

    int latency_sample_shift = 6;

    std::function<void(const std::string&)> before_stage_thread{};
};

// Handlers are named types: a member cannot have a lambda's type; `std::function` is indirect.
namespace stages {

/// In ring mode a node is reused once its command is a lap behind: nothing is handed back.
struct Recycle {
    void operator()(CoreCommand& cmd) const noexcept { cmd.matcher_event = kNoEvent; }
};

/// One byte per slot naming its matching shard, written before grouping publishes the slot
/// and read after an R1 master's publication of it, so it is always the current lap's.
struct Route {
    std::uint8_t* routes;
    std::size_t mask;
    std::int32_t shard_mask;

    std::uint8_t* risk_notes = nullptr;
    std::int64_t risk_mask = 0;

    SymbolShards* symbols = nullptr;

    static constexpr std::uint8_t kEveryRisk = 0x7F;
    static constexpr std::uint8_t kNoRisk = 0x7E;
    static constexpr std::uint8_t kGroupStarts = stages_note::kGroupStarts;
    static constexpr std::uint8_t kWhoMask = 0x7F;

    [[nodiscard]] std::uint8_t risk_note(const CoreCommand& cmd) const noexcept {
        std::uint8_t note = kEveryRisk;
        if (RiskEngine::holds_nothing(cmd.command)) {
            note = kNoRisk;
        } else if (cmd.command == OrderCommandType::PLACE_ORDER
                   || RiskEngine::counts_open(cmd.command)) {
            note = static_cast<std::uint8_t>(cmd.uid & risk_mask);
        }
        return cmd.group_starts() ? static_cast<std::uint8_t>(note | kGroupStarts) : note;
    }

    /// Every shard: for a command not routed by symbol, or for any command with 256 shards or more.
    static constexpr std::uint8_t kEveryShard = 0xFF;

    void operator()(std::int64_t sequence, const CoreCommand& cmd) const {
        const bool one_shard =
            MatchingEngineRouter::routes_by_symbol(cmd.command) && shard_mask < kEveryShard;
        const std::int32_t owner =
            symbols != nullptr ? symbols->owner(cmd.symbol) : cmd.symbol & shard_mask;
        routes[static_cast<std::size_t>(sequence) & mask] =
            one_shard ? static_cast<std::uint8_t>(owner) : kEveryShard;
        if (symbols != nullptr
            && (cmd.command == OrderCommandType::MOVE_SYMBOL
                || cmd.command == OrderCommandType::RESET)) {
            symbols->apply(cmd.command, cmd.symbol, cmd.size);
        }
        if (risk_notes != nullptr) {
            risk_notes[static_cast<std::size_t>(sequence) & mask] = risk_note(cmd);
        }
    }
};

[[noreturn]] inline void throw_journal_failure(const SnapshotStorage& storage, const char* what) {
    if (const std::error_code why = storage.journal_error()) {
        throw std::system_error{why, what};
    }
    throw std::runtime_error{what};
}

struct Journal {
    JournalWriter* writer;

    /// The core's own pointer, since the store can be set after the stages are built.
    SnapshotStorage* const* storage;

    RingBuffer<CoreCommand>* ring;
    std::vector<const Sequence*>* risk_done;
    std::vector<const Sequence*>* matching_done;

    /// Read while the stage still holds the slot, which a producer may reuse once past it.
    std::int64_t* matching_half;
    std::int64_t* matching_half_id;
    bool* matching_half_ok;

    std::int64_t* group;

    JournalFlusher* flusher = nullptr;

    /// Without a flusher: the last sequence written; results answer nothing past it.
    std::atomic<std::int64_t>* written_to = nullptr;

    static bool all_reached(const std::vector<const Sequence*>& stages, std::int64_t sequence) {
        for (const Sequence* stage : stages) {
            if (stage->get() < sequence) {
                return false;
            }
        }
        return true;
    }

    /// Cannot deadlock: nothing waited on depends on this stage, and a dying pipeline halts the
    /// sequencer, which ends the wait.
    bool wait_for(const std::vector<const Sequence*>& stages, std::int64_t sequence) const;

    bool persisted(std::int64_t sequence, std::int64_t snapshot_id) const;

    void operator()(std::int64_t sequence, CoreCommand& cmd, bool end_of_batch) const {
        if (cmd.command == OrderCommandType::PERSIST_STATE_MATCHING) {
            *matching_half = sequence;
            *matching_half_id = cmd.order_id;
            *matching_half_ok = wait_for(*matching_done, sequence)
                                && is_success_like((*ring)[sequence].result_code);
        }
        if (cmd.group_starts()) {
            *group = cmd.events_group();
        }
        writer->append(cmd, sequence, *group);

        // A persist is a boundary: what follows belongs to a different base, and a
        // recovery reading both would replay commands the snapshot contains.
        const bool boundary = cmd.command == OrderCommandType::PERSIST_STATE_RISK
                              || cmd.command == OrderCommandType::RESET;
        if (!end_of_batch && !boundary && !writer->should_flush()
            && cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
            return;
        }

        // Decided before the block is handed over: once the block is durable the
        // results stage may write this slot's result, racing a later read.
        const bool new_base = cmd.command == OrderCommandType::PERSIST_STATE_RISK
                              && persisted(sequence, cmd.order_id);

        if (flusher != nullptr && flusher->compresses()) {
            // Handed over even when empty: its sequence says how far the journal is complete.
            const bool handed = flusher->submit_records(writer->records(), sequence);
            writer->discard_records();
            if (!handed) {
                throw_journal_failure(**storage, "journal write failed");
            }
        } else if (flusher != nullptr) {
            const std::span<const std::byte> block = writer->take_block();
            if (!flusher->submit(block, sequence)) {
                throw_journal_failure(**storage, "journal write failed");
            }
        } else if (const std::span<const std::byte> block = writer->take_block();
                   !block.empty() && !(*storage)->append_journal(block)) {
            throw_journal_failure(**storage, "journal write failed");
        } else if (written_to != nullptr) {
            written_to->store(sequence, std::memory_order_release);
        }
        // Only after both halves are captured (a failed capture keeps the last loadable base), not
        // after they are stored, which answers would wait for.
        if (new_base) {
            start_base(cmd.order_id);
        }
    }

    void start_base(std::int64_t snapshot_id) const;
};

struct RiskHold {
    RiskEngine* risk;

    const std::uint8_t* notes = nullptr;
    std::size_t note_mask = 0;
    std::uint8_t shard = 0;

    [[nodiscard]] bool picks() const noexcept { return notes != nullptr; }
    [[nodiscard]] std::uint8_t note(std::int64_t sequence) const noexcept {
        return notes[static_cast<std::size_t>(sequence) & note_mask];
    }
    [[nodiscard]] bool passes(std::uint8_t note) const noexcept {
        const auto who = static_cast<std::uint8_t>(note & Route::kWhoMask);
        return who != Route::kEveryRisk && who != shard;
    }

    std::size_t select(std::int64_t from,
                       std::int64_t to,
                       std::span<std::int64_t> out) const noexcept {
        std::size_t count = 0;
        std::int64_t sequence = from;
        if constexpr (platform::kVectorBytes16) {
            while (to - sequence >= 15) {
                const std::size_t at = static_cast<std::size_t>(sequence) & note_mask;
                if (at + 16 > note_mask + 1) {
                    break;
                }
                auto bits =
                    platform::bytes_low7_either_or_top16(notes + at, shard, Route::kEveryRisk);
                while (bits != 0) {
                    out[count++] = sequence + std::countr_zero(bits);
                    bits &= bits - 1;
                }
                sequence += 16;
            }
        }
        for (; sequence <= to; ++sequence) {
            const std::uint8_t at = note(sequence);
            out[count] = sequence;
            count += ((at & Route::kGroupStarts) != 0 || !passes(at)) ? 1U : 0U;
        }
        return count;
    }

    bool runs_ahead = false;

    bool operator()(std::int64_t sequence, CoreCommand& cmd, bool) const {
        risk->report_pool().begin_command(sequence);
        return runs_ahead ? risk->pre_process_ahead(sequence, cmd)
                          : risk->pre_process(sequence, cmd);
    }

    [[nodiscard]] bool ahead() const noexcept { return runs_ahead; }
    [[nodiscard]] bool settled_first(const CoreCommand& cmd) const noexcept {
        return !RiskEngine::answered_ahead(cmd.command);
    }
    [[nodiscard]] bool decide_again(const CoreCommand& cmd) const noexcept {
        return risk->decide_again(cmd);
    }
    bool again(std::int64_t sequence, CoreCommand& cmd) const {
        return risk->pre_process(sequence, cmd);
    }

    void prefetch_far(const CoreCommand& cmd) const noexcept {
        static_cast<void>(risk->prefetch_far(cmd));
    }
    void prefetch_near(const CoreCommand& cmd) const noexcept {
        static_cast<void>(risk->prefetch_near(cmd));
    }
};

struct Match {
    MatchingEngineRouter* matching;
    MatcherEventPool* pool;

    const std::uint8_t* routes;
    std::size_t route_mask;
    std::uint8_t shard;

    /// False with one shard, where picking commands out costs more than it saves.
    bool shared = true;

    TradeCounts* trades = nullptr;

    /// Loaded atomically: another shard may push a section onto a shared command, which trades
    /// nowhere, so stopping at another pool's first event loses no trade.
    void count_trades(CoreCommand& cmd) const noexcept {
        std::uint64_t made = 0;
        std::uint64_t traded = 0;
        const EventRef head =
            std::atomic_ref<EventRef>{cmd.matcher_event}.load(std::memory_order_relaxed);
        for (EventRef ref = head; pool->owns(ref);) {
            const MatcherTradeEvent& event = (*static_cast<const MatcherEventPool*>(pool))[ref];
            if (event.event_type == MatcherEventType::TRADE) {
                ++made;
                traded += static_cast<std::uint64_t>(event.size);
            }
            ref = event.next;
        }
        if (made != 0) {
            counters_detail::add(trades->trades, made);
            counters_detail::add(trades->size, traded);
        }
    }

    [[nodiscard]] bool selective() const noexcept { return shared; }

    [[nodiscard]] bool mine(std::int64_t sequence) const noexcept {
        const std::uint8_t route = routes[static_cast<std::size_t>(sequence) & route_mask];
        return route == shard || route == Route::kEveryShard;
    }

    static constexpr bool kReleaseWithinBatch = true;

    std::size_t select(std::int64_t from,
                       std::int64_t to,
                       std::span<std::int64_t> out) const noexcept {
        std::size_t count = 0;
        std::int64_t sequence = from;
        if constexpr (platform::kVectorBytes16) {
            while (to - sequence >= 15) {
                const std::size_t at = static_cast<std::size_t>(sequence) & route_mask;
                if (at + 16 > route_mask + 1) {
                    break;
                }
                auto bits = platform::bytes_equal_either16(routes + at, shard, Route::kEveryShard);
                while (bits != 0) {
                    out[count++] = sequence + std::countr_zero(bits);
                    bits &= bits - 1;
                }
                sequence += 16;
            }
        }
        for (; sequence <= to; ++sequence) {
            out[count] = sequence;
            count += mine(sequence) ? 1U : 0U;
        }
        return count;
    }

    void passing(std::int64_t, std::int64_t) const noexcept {}

    void operator()([[maybe_unused]] std::int64_t sequence, CoreCommand& cmd, bool) const {
        assert(mine(sequence));
        pool->begin_command(sequence);
        if (routes[static_cast<std::size_t>(sequence) & route_mask] == shard) {
            matching->count_routed();
        }
        matching->process(sequence, cmd);
        if (trades != nullptr) {
            count_trades(cmd);
        }
    }

    void prefetch_far([[maybe_unused]] std::int64_t sequence,
                      const CoreCommand& cmd) const noexcept {
        assert(mine(sequence));
        static_cast<void>(matching->prefetch_far(cmd));
    }
    void prefetch_near([[maybe_unused]] std::int64_t sequence,
                       const CoreCommand& cmd) const noexcept {
        assert(mine(sequence));
        static_cast<void>(matching->prefetch_near(cmd));
    }
    void prefetch_close([[maybe_unused]] std::int64_t sequence,
                        const CoreCommand& cmd) const noexcept {
        assert(mine(sequence));
        static_cast<void>(matching->prefetch_close(cmd));
    }
    void prefetch_closest([[maybe_unused]] std::int64_t sequence,
                          const CoreCommand& cmd) const noexcept {
        assert(mine(sequence));
        static_cast<void>(matching->prefetch_closest(cmd));
    }
};

/// Runs inline on its R1 thread.
struct RiskRelease {
    RiskEngine* risk;
    EventPoolView pools;

    void operator()(std::int64_t, CoreCommand& cmd, bool) const { risk->post_process(cmd, pools); }
};

/// Read after `await` passed them, never from the ring, whose slots may hold a later command.
struct Answers {
    CommandResultCode persist_matching = CommandResultCode::NEW;
    CommandResultCode persist_risk = CommandResultCode::NEW;
    std::int64_t persist_matching_id = -1;

    /// Set before the frame is published, so the results stage cannot reach it first.
    std::atomic<std::int64_t> query_sequence = -1;
    CommandResultCode query_code = CommandResultCode::NEW;
    std::map<std::int32_t, std::vector<std::byte>> query_sections;
};

struct Deliver {
    ExchangeCore::ResultsHandler* handler;
    std::vector<MatcherEventPool*>* pools;
    Answers* answers;

    std::int64_t* group;

    const std::uint8_t* routes;
    std::size_t route_mask;
    std::vector<std::int64_t>* shard_counts;

    SessionOutcomes* outcomes = nullptr;
    const SessionPersist* persist_outcomes = nullptr;
    const SessionPersist* persist_descriptor = nullptr;

    const std::atomic<std::int64_t>* written_to = nullptr;

    /// Nothing from it on is answered: other stages may decide on a command that never ran.
    const std::atomic<std::int64_t>* first_failed = nullptr;

    AnswerCounts* answer_counts = nullptr;
    AnswerLatency* latency = nullptr;

    [[nodiscard]] bool note_session(std::int64_t sequence, CoreCommand& cmd) const {
        if (cmd.command == OrderCommandType::RESET
            || cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
            note_reset_or_persist(sequence, cmd);
            return false;
        }
        if ((cmd.flags_now() & CoreCommand::kHasCookie) == 0) {
            return false;
        }
        if (cmd.is_duplicate()) {
            return true;
        }
        const std::int64_t seq = cmd.client_seq();
        if (seq >= 1 && is_journaled(cmd.command)) {
            outcomes->record(cmd.session_id(), seq, cmd.result_code);
        }
        return false;
    }

    void note_reset_or_persist(std::int64_t sequence, CoreCommand& cmd) const;

    void answer_query(const EventPoolView& view, const CoreCommand& cmd) const;

    static constexpr bool kReleaseWithinBatch = true;

    void operator()(std::int64_t sequence, CoreCommand& cmd, bool) const {
        if (written_to != nullptr && sequence > written_to->load(std::memory_order_acquire))
            [[unlikely]] {
            return; // its block was not written: the journal stage failed on it
        }
        // Written by the failing stage before it publishes, so this stage sees it.
        if (first_failed != nullptr && sequence >= first_failed->load(std::memory_order_relaxed))
            [[unlikely]] {
            return;
        }
        // Before the handler, so the handler's own time is not counted.
        if (latency != nullptr && latency->on() && latency->sampled(sequence)) {
            latency->answered(sequence, platform::ticks());
        }
        if (answer_counts != nullptr) {
            answer_counts->count(cmd.command, cmd.result_code);
        }
        const EventPoolView view{std::span<MatcherEventPool* const>{*pools}};
        const bool duplicate = outcomes != nullptr && note_session(sequence, cmd);
        if (cmd.command == OrderCommandType::PERSIST_STATE_MATCHING) {
            answers->persist_matching = cmd.result_code;
            answers->persist_matching_id = cmd.order_id;
        } else if (cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
            answers->persist_risk = cmd.result_code;
        } else if (sequence == answers->query_sequence.load(std::memory_order_acquire)) {
            answer_query(view, cmd);
        }
        if (*handler) {
            OrderCommand full{};
            store_command(cmd, full, *group);
            if (duplicate) {
                // A duplicate is a NOP answered with what the original came to.
                full.result_code =
                    outcomes->find(cmd.session_id(), cmd.client_seq())
                        .value_or(CommandResultCode::SESSION_DUPLICATE_OUTCOME_UNKNOWN);
            }
            *group = full.events_group;
            full.l2_buffer = full.market_data;
            const std::uint8_t route = routes[static_cast<std::size_t>(sequence) & route_mask];
            if (route != Route::kEveryShard) {
                full.matching_shard = static_cast<std::int8_t>(route);
                full.set_shard_sequence(++(*shard_counts)[route]);
            }
            (*handler)(full, view);
        } else {
            if (cmd.group_starts()) {
                *group = cmd.events_group();
            }
            const std::uint8_t route = routes[static_cast<std::size_t>(sequence) & route_mask];
            if (route != Route::kEveryShard) {
                ++(*shard_counts)[route];
            }
        }
    }
};

} // namespace stages

enum class JournalDamage {
    REFUSE,
    /// Safe only if nothing after the damage was acknowledged, as with a RECEIVED-mode standby.
    TRUNCATE_LAST_PARTITION,
};

class PipelinedExchangeCore {
public:
    using ResultsHandler = ExchangeCore::ResultsHandler;

    using TickResult = std::int64_t;

    static constexpr bool kConcurrentProducers = true;

    explicit PipelinedExchangeCore(ExchangeCoreConfig core_config = {},
                                   PipelineConfig pipeline_config = {});

    PipelinedExchangeCore(const PipelinedExchangeCore&) = delete;
    PipelinedExchangeCore& operator=(const PipelinedExchangeCore&) = delete;

    ~PipelinedExchangeCore();

    /// Called on the results thread; set before `start`.
    void set_results_handler(ResultsHandler handler) { results_ = std::move(handler); }

    /// Called on the replaying thread once a command's group settles.
    void set_replay_handler(ResultsHandler handler) { replayed_ = std::move(handler); }

    [[nodiscard]] std::int64_t groups_formed() const noexcept { return grouping_->group_counter(); }

    void set_storage(SnapshotStorage& storage);

    /// The pipeline pauses only for the in-memory capture; parts are stored here, descriptor last.
    [[nodiscard]] CommandResultCode snapshot(std::int64_t snapshot_id, std::int64_t timestamp);

    struct SnapshotStats {
        std::uint64_t taken = 0;
        std::uint64_t failed = 0;
        std::int64_t last_id = -1;
        std::int64_t last_sequence = -1;
        std::uint64_t last_nanos = 0;
        std::uint64_t last_pause_nanos = 0;
        std::uint64_t last_capture_nanos = 0;
        std::uint64_t last_write_nanos = 0;
        std::optional<std::uint64_t> last_bytes;
        std::optional<std::chrono::steady_clock::time_point> last_end;
    };
    [[nodiscard]] SnapshotStats snapshot_stats() const;

    [[nodiscard]] bool recover(std::int64_t snapshot_id,
                               bool replay_journal = true,
                               JournalDamage damage = JournalDamage::REFUSE);

    /// The journal moves after the capture, before the store, so a crash can leave a base's
    /// journal without a whole snapshot; recovery replays it from the snapshot before.
    [[nodiscard]] bool journal_moved_to(std::int64_t snapshot_id);
    /// A journal base outside `chain` that can only have followed it: a cut would orphan it.
    [[nodiscard]] bool journal_went_on_elsewhere(const std::vector<std::int64_t>& chain);

    [[nodiscard]] CommandResultCode add_symbol(const CoreSymbolSpecification& spec);

    /// A throwing start has joined what it started: the core can be destroyed or restarted.
    void start();

    [[nodiscard]] static std::size_t stage_thread_count(const PipelineConfig& config) noexcept;

    [[nodiscard]] const PipelineConfig& pipeline_config() const noexcept { return config_; }

    [[nodiscard]] const ExchangeCoreConfig& core_config() const noexcept { return core_config_; }
    [[nodiscard]] std::uint64_t fingerprint() const noexcept { return fingerprint_; }
    void accept_rules_of(std::uint64_t old) noexcept { accepted_fingerprint_ = old; }

    [[nodiscard]] std::size_t thread_count() const noexcept { return threads_.size(); }

    /// Under WAIT, a missing or lagging standby now fails the core, so the stop can finish.
    void will_stop() noexcept {
        if (replicator_ != nullptr) {
            replicator_->will_stop();
        }
    }

    void stop();

    [[nodiscard]] bool running() const noexcept { return running_; }

    static constexpr std::int64_t kRefused = -1;

    static constexpr std::int64_t kNotPermitted = -2;

    /// Stopped, the command waits in the ring for the next `start`; a full lap blocks.
    std::int64_t submit_client(const OrderCommand& cmd);

    std::int64_t submit_service(const OrderCommand& cmd);

    std::int64_t submit_client(std::span<const OrderCommand> cmds);

    std::int64_t submit_service(std::span<const OrderCommand> cmds);

    struct TracedStage {
        std::string name;
        bool on_path = true;
        std::vector<std::unique_ptr<StageTrace>> shards;
    };

    /// Call with nothing in flight; replaced traces live on, as R2 may still write to them.
    void trace_stages(std::int64_t lo, std::int64_t hi);
    void stop_tracing() noexcept;
    [[nodiscard]] const std::vector<TracedStage>& stage_traces() const noexcept { return traced_; }
    [[nodiscard]] std::int64_t claimed() const noexcept;
    [[nodiscard]] std::int64_t answered() const noexcept;

    /// Each is a value the stage had, not one instant.
    struct StagePositions {
        std::int64_t claimed = 0;
        std::int64_t grouping = 0;
        std::int64_t journal = -2;
        std::int64_t durable = -2;
        std::int64_t replicated = -2;
        std::int64_t results = 0;
        std::vector<std::int64_t> risk;
        std::vector<std::int64_t> settle;
        std::vector<std::int64_t> matching;
        bool held_by_standby = false;
    };
    [[nodiscard]] StagePositions stage_positions() const;

    struct StageActivity {
        std::string stage;
        std::int32_t shard = 0;
        std::uint64_t batches = 0;
        std::uint64_t commands = 0;
        std::uint64_t busy_ticks = 0;
    };
    [[nodiscard]] std::vector<StageActivity> stage_activity() const;
    [[nodiscard]] bool measures_stage_busy() const noexcept { return config_.measure_stage_busy; }

    [[nodiscard]] const AnswerCounts& answer_counts() const noexcept { return *answer_counts_; }
    [[nodiscard]] const TradeCounts& trade_counts(std::size_t shard) const noexcept {
        return *matching_[shard].trades;
    }
    [[nodiscard]] const AnswerLatency& answer_latency() const noexcept { return *latency_; }
    [[nodiscard]] double ticks_per_second() const noexcept { return tick_rate_.ticks_per_second(); }

    static constexpr std::size_t kMostClaimedAtOnce = 64;

    /// Refused while stopped, so a running clock cannot fill an unread ring.
    std::int64_t submit_tick(ClockKey key, std::int32_t symbol, std::int64_t time);

    [[nodiscard]] bool await(std::int64_t sequence);
    [[nodiscard]] bool await_for(std::int64_t sequence, std::chrono::nanoseconds limit);

    [[nodiscard]] std::int32_t risk_shard_count() const noexcept { return config_.risk_shards; }
    [[nodiscard]] std::int32_t matching_shard_count() const noexcept {
        return config_.matching_shards;
    }

    [[nodiscard]] const UserProfile* profile(std::int64_t uid) const;

    [[nodiscard]] const OrderBook* book(std::int32_t symbol) const;

    [[nodiscard]] std::vector<const OrderBook*> books() const;

    [[nodiscard]] std::map<std::int32_t, std::int64_t> merged_fees() const;

    [[nodiscard]] std::size_t total_profiles() const;
    [[nodiscard]] std::size_t total_books() const;

    [[nodiscard]] std::size_t events_in_use() const;

    struct SymbolLoad {
        std::int32_t symbol = 0;
        std::int64_t commands = 0;
        double per_second = 0.0;
    };
    static constexpr std::size_t kBusiestSymbols = 8;
    struct ShardCapacity {
        std::int64_t books = 0;
        std::int64_t resting_orders = 0;
        std::int64_t events_in_use = 0;
        std::int64_t events_allocated = 0;
        std::int64_t profiles = 0;
        bool fresh = false;
        std::vector<SymbolLoad> busiest;
        double interval_seconds = 0.0;
    };
    struct Capacity {
        std::vector<ShardCapacity> matching;
        std::vector<ShardCapacity> risk;
    };
    [[nodiscard]] Capacity capacity(std::chrono::nanoseconds wait = std::chrono::milliseconds{
                                        20}) const;

    /// A count lower than before is a book made again and is taken whole.
    [[nodiscard]] static std::vector<SymbolLoad> busiest_symbols(
        std::span<const std::pair<std::int32_t, std::uint32_t>> now,
        std::span<const std::pair<std::int32_t, std::uint32_t>> before,
        double seconds);

    void set_query_wait(std::chrono::nanoseconds limit) noexcept { query_wait_ = limit; }

    /// `query_sequence` is written under the query lock.
    [[nodiscard]] std::optional<std::map<std::int32_t, std::vector<std::byte>>> run_report_query(
        const ReportQuery& query,
        bool mark_for_replica = false,
        std::int64_t* query_sequence = nullptr);

    [[nodiscard]] std::optional<TotalCurrencyBalanceReport> total_balance_report();
    [[nodiscard]] std::optional<SingleUserReport> single_user_report(std::int64_t uid);
    [[nodiscard]] std::optional<StateHashReport> state_hash_report();
    [[nodiscard]] std::optional<FuturesRiskReport> futures_risk_report();

    [[nodiscard]] bool validate_internal_state() const;

    /// Only while stopped: the stages write these tables unsynchronised.
    [[nodiscard]] const SessionSequences& session_sequences() const noexcept {
        return session_sequences_;
    }
    [[nodiscard]] const SessionOutcomes& session_outcomes() const noexcept {
        return session_outcomes_;
    }

    [[nodiscard]] std::uint64_t journal_syncs() const noexcept {
        return flusher_ ? flusher_->syncs() : 0;
    }
    [[nodiscard]] std::uint64_t journal_blocks() const noexcept {
        return flusher_ ? flusher_->blocks() : 0;
    }
    [[nodiscard]] std::uint64_t journal_write_nanos() const noexcept {
        return flusher_ ? flusher_->write_nanos() : 0;
    }
    [[nodiscard]] std::uint64_t journal_sync_nanos() const noexcept {
        return flusher_ ? flusher_->sync_nanos() : 0;
    }
    [[nodiscard]] std::uint64_t journal_bytes() const noexcept {
        return flusher_ ? flusher_->bytes() : 0;
    }
    [[nodiscard]] const LiveHistogram* journal_sync_histogram() const noexcept {
        return flusher_ ? &flusher_->sync_histogram() : nullptr;
    }

    [[nodiscard]] bool failed() const noexcept;

    [[nodiscard]] StageFailure failure() const;

    void set_replication(ReplicationEndpoint& endpoint);
    void set_peer_key(const PeerKey& key);
    [[nodiscard]] const Replicator* replicator() const noexcept { return replicator_.get(); }

    void set_epoch(std::uint64_t epoch);
    void set_previous_run(std::uint64_t epoch, std::int64_t last);
    [[nodiscard]] std::optional<Replicator::PreviousRun> previous_run() const {
        return previous_run_;
    }
    [[nodiscard]] bool handover(std::int64_t last);
    void set_lease(const std::atomic<std::int64_t>& until);
    void set_progress(const std::atomic<std::int64_t>& until);
    /// From any thread: the sequencer halts at once, even if the replicator's loop is held up.
    void fence(const char* why) noexcept;
    [[nodiscard]] bool replica_connected() const noexcept {
        return replicator_ != nullptr && replicator_->connected();
    }

    enum class ProbeOutcome {
        MATCHED,
        MISMATCHED,
        UNMARKED,
        UNANSWERED,
    };
    [[nodiscard]] ProbeOutcome probe_standby(std::chrono::milliseconds wait);
    [[nodiscard]] std::optional<bool> probe_replica(std::chrono::milliseconds wait);

    using GroupBoundary = std::function<bool()>;
    [[nodiscard]] bool apply_journal_frame(std::span<const std::byte> frame,
                                           const GroupBoundary& at_boundary = {},
                                           std::int64_t mark = -1,
                                           const std::function<void()>& at_mark = {});
    void settle_replay() { settle_replayed_group(); }
    [[nodiscard]] StateHashReport state_hash_stopped() const;

    [[nodiscard]] std::int64_t replayed() const noexcept { return replayed_to_; }

    [[nodiscard]] std::int64_t replayed_time() const noexcept {
        return replayed_time_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::int64_t applied_time() const noexcept {
        return applied_time_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] bool replay_journal_record(OrderCommand cmd, std::int64_t sequence);
    [[nodiscard]] std::optional<SingleUserReport> single_user_report_stopped(
        std::int64_t uid) const;

    /// A snapshot's last part; a snapshot without one is not whole.
    struct SnapshotDescriptor {
        std::int64_t sequence = -1;
        std::int64_t timestamp = 0;
        /// Empty for a live snapshot, whose shards have moved on by the time it is written.
        StateHashReport hash;
        std::uint64_t fingerprint = 0;
    };

    [[nodiscard]] bool snapshot_stopped(SnapshotStorage& to,
                                        std::int64_t snapshot_id,
                                        std::int64_t timestamp);

    [[nodiscard]] static std::optional<SnapshotDescriptor> read_descriptor(
        SnapshotStorage& from,
        std::int64_t snapshot_id);
    [[nodiscard]] static std::optional<SeedSnapshot> newest_seed(SnapshotStorage& store);

    [[nodiscard]] std::optional<SnapshotDescriptor> recover_stopped(SnapshotStorage& from,
                                                                    std::int64_t snapshot_id);

    /// A torn tail ends only its partition.
    [[nodiscard]] bool replay_journal_after(SnapshotStorage& from, std::int64_t base);

    [[nodiscard]] bool begin_run(SnapshotStorage& to, std::int64_t timestamp);

private:
    void launch();
    void abandon_start() noexcept;
    [[nodiscard]] bool pass_launch_gate() noexcept;
    std::int64_t publish(const OrderCommand& cmd);

    void fill_slot(std::int64_t sequence, const OrderCommand& cmd);

    stages::Answers answers_;

    /// One snapshot and one report query at a time: each has a single record in `answers_`.
    std::mutex snapshot_mutex_;
    /// Guards `snapshot_stats_` alone, so reading it never waits for a snapshot.
    mutable std::mutex snapshot_stats_mutex_;
    SnapshotStats snapshot_stats_;
    mutable std::mutex capacity_mutex_;
    mutable Capacity capacity_;
    struct SymbolCounts {
        std::vector<std::pair<std::int32_t, std::uint32_t>> read;
        std::vector<std::pair<std::int32_t, std::uint32_t>> before;
        std::chrono::steady_clock::time_point at = std::chrono::steady_clock::now();
    };
    mutable std::vector<SymbolCounts> symbol_counts_;
    std::mutex query_mutex_;
    std::chrono::nanoseconds query_wait_ = std::chrono::nanoseconds::max();

    [[nodiscard]] bool failed_at_or_before(std::int64_t sequence) const;

    using GroupingStage = GroupingProcessor<stages::Recycle, stages::Route>;
    using JournalStage = BatchProcessor<stages::Journal>;
    using MatchingStage = BatchProcessor<stages::Match>;
    using ResultsStage = BatchProcessor<stages::Deliver>;
    using RiskSlaveStage = TwoStepSlaveProcessor<stages::RiskRelease>;
    using RiskMasterStage = TwoStepMasterProcessor<stages::RiskHold, RiskSlaveStage>;

    struct RiskShard {
        std::unique_ptr<SymbolSpecificationProvider> symbols;
        std::unique_ptr<UserProfileService> users;
        std::unique_ptr<RiskEngine> engine;
        std::unique_ptr<RiskSlaveStage> slave;
        std::unique_ptr<RiskMasterStage> master;
    };

    struct MatchingShard {
        std::unique_ptr<MatcherEventPool> pool;
        std::unique_ptr<MatchingEngineRouter> router;
        std::unique_ptr<MatchingStage> stage;
        std::unique_ptr<TradeCounts> trades;
    };

    void build_shards();
    void wire_dependencies();

    std::int64_t publish_all(std::span<const OrderCommand> cmds);
    [[nodiscard]] bool replay_one(std::int64_t sequence, OrderCommand& cmd);

    void settle_replayed_group();

    std::vector<OrderCommand> replay_group_;
    std::int64_t replay_group_id_ = 0;
    std::int64_t replayed_to_ = -1;
    /// `replayed_time()`: written by the one thread that replays, so a load and a store suffice.
    std::atomic<std::int64_t> replayed_time_{0};
    std::atomic<std::int64_t> applied_time_{0};
    void note_replayed_time(std::int64_t timestamp) noexcept {
        if (timestamp > replayed_time_.load(std::memory_order_relaxed)) {
            replayed_time_.store(timestamp, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] bool load_state(SnapshotStorage& from, std::int64_t snapshot_id);
    void rebuild_move_restrictions(MoveRestrictions& restrictions) const;

    struct JournalCut {
        std::int64_t base = 0;
        std::int32_t partition = 0;
        std::size_t bytes = 0;
    };
    [[nodiscard]] std::optional<std::vector<std::int64_t>> read_journal_chain(
        std::int64_t snapshot_id,
        bool strict,
        JournalDamage damage,
        std::optional<JournalCut>& cut);
    [[nodiscard]] bool shard_halves_stored(std::int64_t snapshot_id);
    [[nodiscard]] bool snapshot_id_taken(std::int64_t snapshot_id);
    [[nodiscard]] static std::vector<std::byte> descriptor_bytes(std::int64_t sequence,
                                                                 std::int64_t timestamp,
                                                                 const StateHashReport& hash,
                                                                 std::uint64_t fingerprint);

    [[nodiscard]] bool apply_record(OrderCommand& cmd, std::int64_t sequence);

    std::vector<const Sequence*> risk_done_;
    std::vector<const Sequence*> matching_done_;
    std::int64_t persist_matching_half_ = -1;
    std::int64_t persist_matching_half_id_ = 0;
    bool persist_matching_half_ok_ = false;
    std::atomic<std::int64_t> first_failed_{std::numeric_limits<std::int64_t>::max()};

    PipelineConfig config_;
    ExchangeCoreConfig core_config_;
    std::uint64_t fingerprint_ = 0;
    std::optional<std::uint64_t> accepted_fingerprint_;
    ResultsHandler results_;

    RingBuffer<CoreCommand> ring_;
    CommandArena arena_;
    std::int64_t journal_group_ = 0;
    std::int64_t results_group_ = 0;
    std::vector<std::int64_t> shard_counts_;
    ResultsHandler replayed_;

    std::vector<std::uint8_t> routes_;
    std::vector<std::uint8_t> risk_notes_;

    /// One L2 buffer per ring slot, reserved for the refresh depth so a refresh never allocates.
    std::vector<L2MarketData> l2_buffers_;

    std::vector<RiskShard> risk_;
    std::vector<MatchingShard> matching_;

    std::vector<MatcherEventPool*> pools_;

    SymbolShards route_symbols_;
    std::unique_ptr<BookHandover> handover_;

    SessionSequences session_sequences_;
    SessionOutcomes session_outcomes_;
    SessionPersist persist_outcomes_;
    SessionPersist persist_descriptor_;
    std::optional<Replicator::PreviousRun> previous_run_;

    std::unique_ptr<GroupingStage> grouping_;
    // Declared before the stage that points at it.
    std::unique_ptr<JournalFlusher> flusher_;
    // Declared after the flusher it follows, so it is destroyed first.
    std::unique_ptr<Replicator> replicator_;
    /// Why the core was fenced, once it was; set after the sequencer halted.
    std::atomic<const char*> fenced_{nullptr};
    std::unique_ptr<JournalStage> journal_stage_;
    std::unique_ptr<ResultsStage> results_stage_;
    std::atomic<std::int64_t> journal_written_to_{-1};

    JournalWriter journal_writer_;
    SnapshotWriter snapshot_writer_;
    SnapshotStorage* storage_ = nullptr;
    NullSnapshotStorage no_storage_;

    std::vector<std::thread> threads_;
    enum class LaunchGate : int { SHUT, OPEN, ABANDONED };
    std::atomic<LaunchGate> launch_gate_{LaunchGate::SHUT};
    std::int32_t next_query_transfer_id_ = 1;

    std::vector<TracedStage> traced_;
    /// Traces replaced while a stage may still hold them.
    std::vector<std::vector<TracedStage>> retired_traces_;

    // Declared before the stages that point at them.
    std::unique_ptr<AnswerCounts> answer_counts_ = std::make_unique<AnswerCounts>();
    std::unique_ptr<AnswerLatency> latency_;
    TickRate tick_rate_;

    /// Atomic for `submit_tick`, which a clock calls from its own thread.
    std::atomic<bool> running_ = false;
};

} // namespace oeme::core
