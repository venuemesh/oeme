// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/pipeline/client_sessions.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/core_command.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/common/platform.hpp"
#include "oeme/core/disruptor/ring_buffer.hpp"
#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/disruptor/sequence_barrier.hpp"
#include "oeme/core/pipeline/stage_trace.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <concepts>
#include <exception>
#include <functional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::core {

/// The top bit of the grouping stage's risk note: a group starts here.
namespace stages_note {
inline constexpr std::uint8_t kGroupStarts = 0x80;
} // namespace stages_note

struct StageFailure {
    bool failed = false;
    std::int64_t sequence = 0;
    std::string what;
};

/// Written by its thread alone, read by anyone.
struct alignas(64) StageStats {
    std::atomic<std::uint64_t> batches{0};
    std::atomic<std::uint64_t> commands{0};
    std::atomic<std::uint64_t> busy_ticks{0};
    std::uint64_t mark = 0;

    // One writer: a relaxed load and store suffice.
    static void add(std::atomic<std::uint64_t>& counter, std::uint64_t by) noexcept {
        counter.store(counter.load(std::memory_order_relaxed) + by, std::memory_order_relaxed);
    }
};

struct StageProbe {
    void (*run)(void* context) = nullptr;
    void* context = nullptr;
    std::atomic<bool> done{false};
};

class StageBase {
public:
    StageBase(RingBuffer<CoreCommand>& ring, std::vector<const Sequence*> dependents, WaitSpec spec)
        : ring_{&ring}, barrier_{ring.sequencer(), std::move(dependents), spec} {}

    StageBase(const StageBase&) = delete;
    StageBase& operator=(const StageBase&) = delete;

    [[nodiscard]] Sequence& sequence() noexcept { return sequence_; }
    [[nodiscard]] const Sequence& sequence() const noexcept { return sequence_; }

    [[nodiscard]] SequenceBarrier& barrier() noexcept { return barrier_; }

    /// Set with nothing in flight: the producers' publication orders it before the commands.
    void set_trace(StageTrace* trace) noexcept { trace_.store(trace, std::memory_order_release); }

    [[nodiscard]] const StageStats& stats() const noexcept { return stats_; }

    void measure_busy(bool on) noexcept { measure_busy_ = on; }

    void share_failures(std::atomic<std::int64_t>* first_failed) noexcept {
        first_failed_ = first_failed;
    }

    bool offer_probe(StageProbe& probe) noexcept {
        probe.done.store(false, std::memory_order_relaxed);
        StageProbe* none = nullptr;
        return probe_.compare_exchange_strong(none, &probe, std::memory_order_release,
                                              std::memory_order_relaxed);
    }

    bool withdraw_probe(StageProbe& probe) noexcept {
        StageProbe* mine = &probe;
        if (probe_.compare_exchange_strong(mine, nullptr, std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
            return true;
        }
        while (!probe.done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        return false;
    }

    [[nodiscard]] bool running() const noexcept { return running_.load(std::memory_order_acquire); }

    void halt() noexcept { barrier_.alert(); }

    /// Acquire: whoever sees true also sees the whole failure record.
    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }

    [[nodiscard]] StageFailure failure() const {
        if (!failed()) {
            return StageFailure{};
        }
        return StageFailure{.failed = true, .sequence = failure_sequence_, .what = failure_what_};
    }

protected:
    /// A stage's own `set` does not signal, so advancing without this leaves downstream parked.
    void publish(std::int64_t upTo) noexcept {
        advance(upTo);
        ring_->sequencer().signal_all_when_blocking();
    }

    /// Traced before the sequence is set, so whoever sees the sequence sees the mark.
    void advance(std::int64_t upTo) noexcept {
        if (StageTrace* trace = trace_.load(std::memory_order_relaxed); trace != nullptr)
            [[unlikely]] {
            trace->release(upTo);
        }
        if (measure_busy_) [[unlikely]] {
            const std::uint64_t now = platform::ticks();
            StageStats::add(stats_.busy_ticks, now - stats_.mark);
            stats_.mark = now;
        }
        sequence_.set(upTo);
        if (probe_.load(std::memory_order_relaxed) != nullptr) [[unlikely]] {
            take_probe();
        }
    }

    [[gnu::cold, gnu::noinline]] void take_probe() noexcept {
        if (StageProbe* probe = probe_.exchange(nullptr, std::memory_order_acquire);
            probe != nullptr) {
            probe->run(probe->context);
            probe->done.store(true, std::memory_order_release);
        }
    }

    void picked_up(std::int64_t from, std::int64_t to) noexcept {
        if (StageTrace* trace = trace_.load(std::memory_order_relaxed); trace != nullptr)
            [[unlikely]] {
            trace->pickup(from, to);
        }
        StageStats::add(stats_.batches, 1);
        StageStats::add(stats_.commands, static_cast<std::uint64_t>(to - from + 1));
        if (measure_busy_) [[unlikely]] {
            stats_.mark = platform::ticks();
        }
    }

    /// Halts the sequencer (a dead stage frees no slot) before raising the flag with release.
    void record_failure(std::int64_t sequence, const std::exception& error) {
        failure_sequence_ = sequence;
        failure_what_ = error.what();
        note_first_failed(sequence);
        ring_->sequencer().halt();
        failed_.store(true, std::memory_order_release);
    }

    void record_failure(std::int64_t sequence) {
        failure_sequence_ = sequence;
        failure_what_ = "unknown exception";
        note_first_failed(sequence);
        ring_->sequencer().halt();
        failed_.store(true, std::memory_order_release);
    }

    void mark_running(bool value) noexcept { running_.store(value, std::memory_order_release); }

    /// Before the failing stage publishes: whoever passes the sequence after sees it.
    void note_first_failed(std::int64_t sequence) noexcept {
        if (first_failed_ == nullptr) {
            return;
        }
        std::int64_t seen = first_failed_->load(std::memory_order_relaxed);
        while (
            sequence < seen
            && !first_failed_->compare_exchange_weak(seen, sequence, std::memory_order_relaxed)) {
        }
    }

    RingBuffer<CoreCommand>* ring_;
    SequenceBarrier barrier_;
    Sequence sequence_;
    std::atomic<bool> running_{false};

    std::atomic<bool> failed_{false};
    std::int64_t failure_sequence_ = 0;
    std::atomic<std::int64_t>* first_failed_ = nullptr;
    std::string failure_what_;
    std::atomic<StageTrace*> trace_{nullptr};
    std::atomic<StageProbe*> probe_{nullptr};
    bool measure_busy_ = false;
    StageStats stats_;
};

template <typename Handler>
class BatchProcessor : public StageBase {
public:
    BatchProcessor(RingBuffer<CoreCommand>& ring,
                   std::vector<const Sequence*> dependents,
                   WaitSpec spec,
                   Handler handler)
        : StageBase{ring, std::move(dependents), spec}, handler_{std::move(handler)} {}

    void run() {
        mark_running(true);
        std::int64_t next = sequence_.get() + 1;

        while (true) {
            const std::int64_t available = barrier_.wait_for(next);
            if (available == SequenceBarrier::kAlerted) {
                break;
            }
            if (next > available) {
                continue;
            }
            picked_up(next, available);

            try {
                if constexpr (kSelects) {
                    if (handler_.selective()) {
                        run_selected(next, available);
                    }
                }
                while (next <= available) {
                    if constexpr (requires(const CoreCommand& ahead) {
                                      handler_.prefetch_far(next, ahead);
                                      handler_.prefetch_near(next, ahead);
                                  }) {
                        if (next + kPrefetchFar <= available) {
                            handler_.prefetch_far(next + kPrefetchFar,
                                                  (*ring_)[next + kPrefetchFar]);
                        }
                        if (next + kPrefetchNear <= available) {
                            handler_.prefetch_near(next + kPrefetchNear,
                                                   (*ring_)[next + kPrefetchNear]);
                        }
                        if constexpr (kLooksClose) {
                            if (next + kPrefetchClose <= available) {
                                handler_.prefetch_close(next + kPrefetchClose,
                                                        (*ring_)[next + kPrefetchClose]);
                            }
                            if (next + kPrefetchClosest <= available) {
                                handler_.prefetch_closest(next + kPrefetchClosest,
                                                          (*ring_)[next + kPrefetchClosest]);
                            }
                        }
                    } else if constexpr (requires(const CoreCommand& ahead) {
                                             handler_.prefetch_far(ahead);
                                             handler_.prefetch_near(ahead);
                                         }) {
                        if (next + kPrefetchFar <= available) {
                            handler_.prefetch_far((*ring_)[next + kPrefetchFar]);
                        }
                        if (next + kPrefetchNear <= available) {
                            handler_.prefetch_near((*ring_)[next + kPrefetchNear]);
                        }
                    }
                    if constexpr (kSelects) {
                        handler_.passing(next, next);
                    }
                    handler_(next, (*ring_)[next], next == available);
                    ++next;
                    // Not signalled: a parked stage behind wakes at the batch-end publish.
                    if constexpr (kReleasesWithinBatch) {
                        if ((next & (kReleaseEvery - 1)) == 0) {
                            advance(next - 1);
                        }
                    }
                }
            } catch (const std::exception& error) {
                record_failure(next, error);
                // Past the failing message, so a shutdown behind it can still drain.
                publish(next);
                barrier_.alert();
                break;
            } catch (...) {
                record_failure(next);
                publish(next);
                barrier_.alert();
                break;
            }

            publish(available);
        }

        mark_running(false);
    }

    /// Each look goes one dependent read further, so it is shown a nearer command.
    static constexpr bool kLooksClose =
        requires(const Handler& handler, std::int64_t sequence, const CoreCommand& ahead) {
            handler.prefetch_close(sequence, ahead);
            handler.prefetch_closest(sequence, ahead);
        };

    /// Looks are two commands apart: one command takes less time than a miss to memory.
    static constexpr std::int64_t kPrefetchFar = kLooksClose ? 8 : 4;
    static constexpr std::int64_t kPrefetchNear = kLooksClose ? 6 : 2;
    static constexpr std::int64_t kPrefetchClose = 4;
    static constexpr std::int64_t kPrefetchClosest = 2;

    static constexpr bool kSelects =
        requires(Handler& handler, std::int64_t sequence, std::span<std::int64_t> out) {
            { handler.select(sequence, sequence, out) } -> std::convertible_to<std::size_t>;
            handler.passing(sequence, sequence);
            { handler.selective() } -> std::convertible_to<bool>;
        };

    static constexpr std::int64_t kSelectWindow = 64;

    /// Not the journal, which writes at batch end.
    static constexpr bool kReleasesWithinBatch = [] {
        if constexpr (requires { Handler::kReleaseWithinBatch; }) {
            return Handler::kReleaseWithinBatch;
        } else {
            return false;
        }
    }();

    static constexpr std::int64_t kReleaseEvery = 16;
    static_assert((kReleaseEvery & (kReleaseEvery - 1)) == 0);

private:
    void run_selected(std::int64_t& next, std::int64_t available) {
        // Left uninitialised: every element is read only after `select` wrote it.
        std::array<std::int64_t, 2 * kSelectWindow> own;
        std::size_t head = 0;
        std::size_t count = 0;
        std::int64_t scanned = next - 1;
        for (;;) {
            while (count - head <= kSlotInList && scanned < available) {
                if (count + kSelectWindow > own.size()) {
                    std::copy(own.begin() + static_cast<std::ptrdiff_t>(head),
                              own.begin() + static_cast<std::ptrdiff_t>(count), own.begin());
                    count -= head;
                    head = 0;
                }
                const std::int64_t from = scanned + 1;
                const std::int64_t to = std::min(available, from + kSelectWindow - 1);
                count += handler_.select(
                    from, to, std::span<std::int64_t>{own.data() + count, kSelectWindow});
                scanned = to;
                if (head == count) {
                    // Nothing of its own waits, so what was looked over can go now.
                    handler_.passing(next, scanned);
                    const std::int64_t before = next;
                    next = scanned + 1;
                    release_crossing(before, next);
                }
            }
            if (head == count) {
                break;
            }
            const std::int64_t at = own[head];
            handler_.passing(next, at);
            if constexpr (kLooksClose) {
                // The slot's own line, fetched before the farthest look reads it.
                if (head + kSlotInList < count) {
                    platform::prefetch_read(&(*ring_)[own[head + kSlotInList]]);
                }
            }
            if constexpr (requires(const CoreCommand& ahead) {
                              handler_.prefetch_far(at, ahead);
                              handler_.prefetch_near(at, ahead);
                          }) {
                if (head + kFarInList < count) {
                    handler_.prefetch_far(own[head + kFarInList], (*ring_)[own[head + kFarInList]]);
                }
                if (head + kNearInList < count) {
                    handler_.prefetch_near(own[head + kNearInList],
                                           (*ring_)[own[head + kNearInList]]);
                }
            }
            if constexpr (kLooksClose) {
                if (head + kCloseInList < count) {
                    handler_.prefetch_close(own[head + kCloseInList],
                                            (*ring_)[own[head + kCloseInList]]);
                }
                if (head + kClosestInList < count) {
                    handler_.prefetch_closest(own[head + kClosestInList],
                                              (*ring_)[own[head + kClosestInList]]);
                }
            }
            const std::int64_t before = next;
            next = at;
            handler_(at, (*ring_)[at], at == available);
            next = at + 1;
            release_crossing(before, next);
            ++head;
        }
        if (next <= available) {
            handler_.passing(next, available);
            const std::int64_t before = next;
            next = available + 1;
            release_crossing(before, next);
        }
    }

    void release_crossing(std::int64_t before, std::int64_t after) noexcept {
        if constexpr (kReleasesWithinBatch) {
            if ((before / kReleaseEvery) != (after / kReleaseEvery)) {
                advance(after - 1);
            }
        }
    }

    static constexpr std::size_t kFarInList = static_cast<std::size_t>(kPrefetchFar);
    static constexpr std::size_t kSlotInList = 2 * kFarInList;
    static constexpr std::size_t kNearInList = static_cast<std::size_t>(kPrefetchNear);
    static constexpr std::size_t kCloseInList = static_cast<std::size_t>(kPrefetchClose);
    static constexpr std::size_t kClosestInList = static_cast<std::size_t>(kPrefetchClosest);

    Handler handler_;
};

struct NoRoute {
    void operator()(std::int64_t, const CoreCommand&) const noexcept {}
};

using SessionPersist =
    std::function<bool(std::int64_t sequence, const CoreCommand& persist_command)>;

template <typename Recycle, typename Route = NoRoute>
class GroupingProcessor : public StageBase {
public:
    struct Config {
        /// At most a quarter of the ring.
        std::int64_t msgs_in_group_limit = 256;
        std::chrono::nanoseconds max_group_duration{std::chrono::microseconds{10}};
        /// Taken on the first idle moment after it expires.
        std::chrono::nanoseconds l2_refresh_interval{std::chrono::milliseconds{10}};
    };

    GroupingProcessor(RingBuffer<CoreCommand>& ring,
                      std::vector<const Sequence*> dependents,
                      WaitSpec spec,
                      Config config,
                      Recycle recycle,
                      Route route = Route{})
        : StageBase{ring, std::move(dependents), spec},
          config_{config},
          recycle_{std::move(recycle)},
          route_{std::move(route)} {}

    void run() {
        mark_running(true);
        std::int64_t next = sequence_.get() + 1;

        auto group_deadline = std::chrono::steady_clock::now() + config_.max_group_duration;
        auto l2_deadline = std::chrono::steady_clock::now() + config_.l2_refresh_interval;

        while (true) {
            const std::int64_t available = barrier_.wait_for(next);
            if (available == SequenceBarrier::kAlerted) {
                break;
            }

            if (next <= available) {
                picked_up(next, available);
                try {
                    while (next <= available) {
                        CoreCommand& cmd = (*ring_)[next];
                        sequence_now_ = next;
                        assign(cmd);
                        route_(next, cmd);
                        ++next;
                    }
                } catch (const std::exception& error) {
                    record_failure(next, error);
                    publish(next);
                    barrier_.alert();
                    break;
                } catch (...) {
                    record_failure(next);
                    publish(next);
                    barrier_.alert();
                    break;
                }
                publish(available);
                group_deadline = std::chrono::steady_clock::now() + config_.max_group_duration;
                continue;
            }

            // The idle path: both timers live here, so the barrier must answer "nothing yet".
            const auto now = std::chrono::steady_clock::now();
            if (msgs_in_group_ > 0 && now > group_deadline) {
                next_group();
                msgs_in_group_ = 0;
            }
            if (now > l2_deadline) {
                l2_deadline = now + config_.l2_refresh_interval;
                trigger_l2_ = true;
            }
        }

        mark_running(false);
    }

    void mark(CoreCommand& cmd, bool l2) {
        cmd.set_flags(static_cast<std::uint8_t>(
            (cmd.flags_now()
             & (CoreCommand::kHasOrderExtras | CoreCommand::kHasCookie | CoreCommand::kStpBits))
            | (l2 ? CoreCommand::kL2Requested : 0)));
        if (group_counter_ != last_group_) {
            cmd.start_group(group_counter_);
            last_group_ = group_counter_;
        }
    }

    void set_sessions(SessionSequences* sequences, SessionPersist persist) {
        sessions_ = sequences;
        persist_sessions_ = std::move(persist);
    }

    /// Only journaled commands count, so a replay builds the same table.
    void sessions_step(CoreCommand& cmd) {
        if (cmd.command == OrderCommandType::RESET) {
            sessions_->clear();
            return;
        }
        if (cmd.command == OrderCommandType::PERSIST_STATE_RISK) {
            // The persist pair is adjacent, so this is the instant both halves describe.
            if (persist_sessions_) {
                cas_result(cmd, persist_sessions_(sequence_now_, cmd), CommandResultCode::SUCCESS,
                           CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED);
            }
            return;
        }
        if ((cmd.flags_now() & CoreCommand::kHasCookie) == 0) {
            return;
        }
        const std::int64_t seq = cmd.client_seq();
        if (seq < 1 || !is_journaled(cmd.command)) {
            return;
        }
        if (!sessions_->admit(cmd.session_id(), seq)) {
            cmd.mark_duplicate();
        }
    }

    void assign(CoreCommand& cmd) {
        if (sessions_ != nullptr) {
            sessions_step(cmd);
        }
        if (cmd.command == OrderCommandType::GROUPING_CONTROL) {
            grouping_enabled_ = cmd.order_id == 1;
            cmd.result_code = CommandResultCode::SUCCESS;
        }

        if (!grouping_enabled_) {
            recycle_(cmd);

            // Without a new group R1 never settles, and the core hangs once the ring fills.
            next_group();
            msgs_in_group_ = 0;
            mark(cmd, false);
            return;
        }

        if (cmd.command == OrderCommandType::RESET
            || cmd.command == OrderCommandType::PERSIST_STATE_MATCHING
            || cmd.command == OrderCommandType::GROUPING_CONTROL) {
            next_group();
            msgs_in_group_ = 0;
        }

        if ((cmd.command == OrderCommandType::BINARY_DATA_COMMAND
             || cmd.command == OrderCommandType::BINARY_DATA_QUERY)
            && cmd.symbol == -1) {
            next_group();
            msgs_in_group_ = 0;
        }

        mark(cmd, trigger_l2_);
        trigger_l2_ = false;

        // The slot is reused: the previous lap's event chain must not be delivered again.
        recycle_(cmd);

        ++msgs_in_group_;
        if (msgs_in_group_ >= config_.msgs_in_group_limit
            && cmd.command != OrderCommandType::PERSIST_STATE_RISK) {
            next_group();
            msgs_in_group_ = 0;
        }

        // A boundary after an unjournaled shutdown signal, or a restart's commands would join a
        // group that replay settles differently.
        if (cmd.command == OrderCommandType::SHUTDOWN_SIGNAL) {
            next_group();
            msgs_in_group_ = 0;
        }
    }

    /// Written by the stage's thread alone, relaxed, so another thread may read it.
    [[nodiscard]] std::int64_t group_counter() const noexcept {
        return __atomic_load_n(&group_counter_, __ATOMIC_RELAXED);
    }
    void next_group() noexcept {
        __atomic_store_n(&group_counter_, group_counter_ + 1, __ATOMIC_RELAXED);
    }
    [[nodiscard]] bool grouping_enabled() const noexcept { return grouping_enabled_; }

    void request_l2_refresh() noexcept { trigger_l2_ = true; }

private:
    Config config_;
    Recycle recycle_;
    Route route_;

    SessionSequences* sessions_ = nullptr;
    SessionPersist persist_sessions_;
    std::int64_t sequence_now_ = 0;

    std::int64_t group_counter_ = 0;
    /// 0, as in the R1 masters and the results stage, so group 0's first command opens none.
    std::int64_t last_group_ = 0;
    std::int64_t msgs_in_group_ = 0;
    bool grouping_enabled_ = true;
    bool trigger_l2_ = false;
};

/// Runs on the R1 master's thread.
template <typename Handler>
class TwoStepSlaveProcessor : public StageBase {
public:
    TwoStepSlaveProcessor(RingBuffer<CoreCommand>& ring,
                          std::vector<const Sequence*> dependents,
                          Handler handler)
        : StageBase{ring, std::move(dependents), WaitSpec::slave()}, handler_{std::move(handler)} {}

    /// The master must not begin before this, or its first `handling_cycle` races with it.
    void start() noexcept {
        next_ = sequence_.get() + 1;
        mark_running(true);
    }

    void stop() noexcept { mark_running(false); }

    void handling_cycle(std::int64_t up_to) {
        std::int64_t next = next_;
        if (next >= up_to) {
            return;
        }
        CoreCommand* const slots = ring_->slots();
        const std::size_t mask = ring_->mask();
        while (true) {
            const std::int64_t available = barrier_.wait_for(next);
            if (available == SequenceBarrier::kAlerted) {
                return;
            }
            if (available < next) {
                // Yield: on an unpinned host a spin could take the core a matching shard needs.
                std::this_thread::yield();
                continue;
            }

            const std::int64_t stop = std::min(available + 1, up_to);
            picked_up(next, stop - 1);
            try {
                for (; next < stop; ++next) {
                    handler_(next, slots[static_cast<std::size_t>(next) & mask], next + 1 == up_to);
                }
            } catch (const std::exception& error) {
                record_failure(next, error);
                publish(next);
                barrier_.alert();
                return;
            } catch (...) {
                record_failure(next);
                publish(next);
                barrier_.alert();
                return;
            }

            if (next == up_to) {
                next_ = next;
                publish(up_to - 1);
                return;
            }
        }
    }

    bool settle_some(std::int64_t limit, std::int64_t budget) {
        std::int64_t next = next_;
        if (next >= limit || failed()) {
            return false;
        }
        const std::int64_t finished = barrier_.cursor();
        const std::int64_t stop = std::min({finished + 1, limit, next + budget});
        if (stop <= next) {
            return false;
        }
        picked_up(next, stop - 1);
        CoreCommand* const slots = ring_->slots();
        const std::size_t mask = ring_->mask();
        try {
            for (; next < stop; ++next) {
                handler_(next, slots[static_cast<std::size_t>(next) & mask], next + 1 == limit);
            }
        } catch (const std::exception& error) {
            record_failure(next, error);
            publish(next);
            barrier_.alert();
            return false;
        } catch (...) {
            record_failure(next);
            publish(next);
            barrier_.alert();
            return false;
        }
        next_ = next;
        publish(next - 1);
        return true;
    }

    [[nodiscard]] bool behind(std::int64_t limit) const noexcept { return next_ < limit; }

private:
    Handler handler_;
    std::int64_t next_ = 0;
};

/// A group settles before the next group's holds are evaluated, without the results stage waiting.
template <typename Handler, typename Slave>
class TwoStepMasterProcessor : public StageBase {
public:
    TwoStepMasterProcessor(RingBuffer<CoreCommand>& ring,
                           std::vector<const Sequence*> dependents,
                           WaitSpec spec,
                           Slave& slave,
                           Handler handler)
        : StageBase{ring, std::move(dependents), spec},
          slave_{&slave},
          handler_{std::move(handler)} {}

    void run() {
        while (!slave_->running()) {
            if (barrier_.alerted()) {
                return;
            }
            std::this_thread::yield();
        }

        mark_running(true);
        std::int64_t next = sequence_.get() + 1;
        // Running ahead, the slave may settle below the start of R1's current group.
        limit_ = next;

        while (true) {
            // Nothing new to hold: settle a little of what is behind.
            if (ahead() && slave_->behind(limit_) && barrier_.cursor() < next
                && slave_->settle_some(limit_, kIdleSettle)) {
                continue;
            }
            const std::int64_t available = barrier_.wait_for(next);
            if (available == SequenceBarrier::kAlerted) {
                break;
            }
            if (next > available) {
                continue;
            }
            picked_up(next, available);
            const std::int64_t first = next;

            bool stop = false;
            try {
                bool picked = false;
                if constexpr (kPicks) {
                    if (handler_.picks()) {
                        stop = run_picked(next, available);
                        picked = true;
                    }
                }
                if (!picked) {
                    while (next <= available) {
                        if ((*ring_)[next].group_starts()) {
                            group_starts_at(next);
                        }
                        if constexpr (kLooksAhead) {
                            if (next + kPrefetchFar <= available) {
                                handler_.prefetch_far((*ring_)[next + kPrefetchFar]);
                            }
                            if (next + kPrefetchNear <= available) {
                                handler_.prefetch_near((*ring_)[next + kPrefetchNear]);
                            }
                        }
                        if (take(next, available)) {
                            stop = true;
                            break;
                        }
                    }
                }
            } catch (const std::exception& error) {
                record_failure(next, error);
                publish(next);
                barrier_.alert();
                break;
            } catch (...) {
                record_failure(next);
                publish(next);
                barrier_.alert();
                break;
            }

            if (stop) {
                break;
            }
            publish(available);
            // As much settled as was held, so R2 keeps up when R1 is never idle.
            if (ahead()) {
                static_cast<void>(
                    slave_->settle_some(limit_, std::max(available - first + 1, kIdleSettle)));
            }
        }

        mark_running(false);
    }

    /// The most a newly arriving command waits behind an idle settle.
    static constexpr std::int64_t kIdleSettle = 64;

    static constexpr std::int64_t kPrefetchNear = 2;
    static constexpr std::int64_t kPrefetchFar = 4;

    /// Short, since matching cannot start on a group's last chunk before it is released.
    static constexpr std::int64_t kPublishEvery = 16;
    static_assert((kPublishEvery & (kPublishEvery - 1)) == 0);

private:
    static constexpr bool kPicks =
        requires(const Handler& handler, std::int64_t sequence, std::uint8_t note) {
            { handler.picks() } -> std::convertible_to<bool>;
            { handler.note(sequence) } -> std::convertible_to<std::uint8_t>;
            { handler.passes(note) } -> std::convertible_to<bool>;
        };

    static constexpr bool kAhead =
        requires(Handler& handler, CoreCommand& cmd, std::int64_t sequence) {
            { handler.ahead() } -> std::convertible_to<bool>;
            { handler.settled_first(cmd) } -> std::convertible_to<bool>;
            { handler.decide_again(cmd) } -> std::convertible_to<bool>;
            { handler.again(sequence, cmd) } -> std::convertible_to<bool>;
        };

    [[nodiscard]] bool ahead() const noexcept {
        if constexpr (kAhead) {
            return handler_.ahead();
        } else {
            return false;
        }
    }

    void group_starts_at(std::int64_t next) {
        if (ahead()) {
            limit_ = next;
            return;
        }
        publish(next - 1);
        slave_->handling_cycle(next);
    }

    /// R1's holds are released first: the slave settles no further than matching has got.
    void settle_behind(std::int64_t next) {
        publish(next - 1);
        slave_->handling_cycle(limit_);
    }

    static constexpr bool kLooksAhead = requires(Handler& handler, const CoreCommand& ahead) {
        handler.prefetch_far(ahead);
        handler.prefetch_near(ahead);
    };

    bool take(std::int64_t& next, std::int64_t available) {
        CoreCommand& cmd = (*ring_)[next];

        if constexpr (kAhead) {
            if (ahead() && handler_.settled_first(cmd)) [[unlikely]] {
                settle_behind(next);
            }
        }

        bool force_publish = handler_(next, cmd, next == available);
        if constexpr (kAhead) {
            // Refused or undecided ahead of R2: settle earlier groups and ask again.
            if (ahead() && handler_.decide_again(cmd)) [[unlikely]] {
                settle_behind(next);
                force_publish = handler_.again(next, cmd) || force_publish;
            }
        }
        ++next;

        // Written but not signalled; a parked shard wakes at the end of the group or batch.
        if (force_publish) {
            publish(next - 1);
        } else if ((next & (kPublishEvery - 1)) == 0) {
            advance(next - 1);
        }

        if (cmd.command == OrderCommandType::SHUTDOWN_SIGNAL) {
            publish(next - 1);
            slave_->handling_cycle(next);
            return true;
        }
        return false;
    }

    /// `next` is left where a throw found it.
    bool run_picked(std::int64_t& next, std::int64_t available) {
        // Left uninitialised: every element is read only after `pick` wrote it.
        std::array<std::int64_t, 2 * kPickWindow> own;
        std::size_t head = 0;
        std::size_t count = 0;
        std::int64_t scanned = next - 1;
        for (;;) {
            while (count - head <= kSlotInList && scanned < available) {
                if (count + kPickWindow > own.size()) {
                    std::copy(own.begin() + static_cast<std::ptrdiff_t>(head),
                              own.begin() + static_cast<std::ptrdiff_t>(count), own.begin());
                    count -= head;
                    head = 0;
                }
                const std::int64_t from = scanned + 1;
                const std::int64_t to = std::min(available, from + kPickWindow - 1);
                count += pick(from, to, std::span<std::int64_t>{own.data() + count, kPickWindow});
                scanned = to;
                if (head == count) {
                    // Nothing picked waits, so what was looked over can go now.
                    release_crossing(next, scanned + 1);
                    next = scanned + 1;
                }
            }
            if (head == count) {
                break;
            }
            if (head + kSlotInList < count && takes(own[head + kSlotInList])) {
                platform::prefetch_write(&(*ring_)[own[head + kSlotInList]]);
            }
            if constexpr (kLooksAhead) {
                if (head + kFarInList < count && takes(own[head + kFarInList])) {
                    handler_.prefetch_far((*ring_)[own[head + kFarInList]]);
                }
                if (head + kNearInList < count && takes(own[head + kNearInList])) {
                    handler_.prefetch_near((*ring_)[own[head + kNearInList]]);
                }
            }
            const std::int64_t at = own[head++];
            release_crossing(next, at);
            next = at;
            const std::uint8_t note = handler_.note(at);
            if ((note & stages_note::kGroupStarts) != 0) {
                group_starts_at(at);
            }
            if (handler_.passes(note)) {
                // Picked only because a group starts here.
                release_crossing(at, at + 1);
                next = at + 1;
                continue;
            }
            if (take(next, available)) {
                return true;
            }
        }
        if (next <= available) {
            release_crossing(next, available + 1);
            next = available + 1;
        }
        return false;
    }

    std::size_t pick(std::int64_t from, std::int64_t to, std::span<std::int64_t> out) const {
        if constexpr (requires { handler_.select(from, to, out); }) {
            return handler_.select(from, to, out);
        } else {
            std::size_t count = 0;
            for (std::int64_t sequence = from; sequence <= to; ++sequence) {
                const std::uint8_t note = handler_.note(sequence);
                out[count] = sequence;
                count +=
                    ((note & stages_note::kGroupStarts) != 0 || !handler_.passes(note)) ? 1U : 0U;
            }
            return count;
        }
    }

    [[nodiscard]] bool takes(std::int64_t sequence) const noexcept {
        if constexpr (kPicks) {
            return !handler_.passes(handler_.note(sequence));
        } else {
            return true;
        }
    }

    void release_crossing(std::int64_t before, std::int64_t after) noexcept {
        if ((before / kPublishEvery) != (after / kPublishEvery)) {
            advance(after - 1);
        }
    }

    static constexpr std::int64_t kPickWindow = 64;
    static constexpr std::size_t kFarInList = static_cast<std::size_t>(kPrefetchFar);
    static constexpr std::size_t kNearInList = static_cast<std::size_t>(kPrefetchNear);
    static constexpr std::size_t kSlotInList = 2 * kFarInList;

    Slave* slave_;
    Handler handler_;
    std::int64_t current_group_ = 0;
    std::int64_t limit_ = 0;
};

} // namespace oeme::core
