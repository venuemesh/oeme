// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/api/reports.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace oeme::core {

class PipelinedExchangeCore;
class SnapshotStorage;

class StandbyReplica {
public:
    enum class Ack {
        RECEIVED, ///< in memory, checksums hold
        WRITTEN,
        DURABLE,
    };

    struct Config {
        Ack ack = Ack::RECEIVED;
        std::chrono::microseconds sync_every{1'000};
        std::uint64_t epoch = 0;
        /// Per queue; past it the receiver stops reading the link.
        std::size_t queue_bytes = std::size_t{1} << 30;
        std::chrono::milliseconds snapshot_every{std::chrono::minutes{5}};
        /// Zero keeps everything, so the primary releases nothing either.
        std::size_t keep_snapshots = 2;
        std::chrono::milliseconds silence{0};
        const ReplicationClock* clock = nullptr;
        PeerKey key{};
        std::chrono::milliseconds greeting_timeout{2'000};
    };

    [[nodiscard]] static std::optional<std::int64_t> restore(PipelinedExchangeCore& core,
                                                             SnapshotStorage& store,
                                                             std::int64_t base);

    StandbyReplica(PipelinedExchangeCore& core,
                   SnapshotStorage* journal,
                   const Config& config,
                   std::int64_t held = -1);
    ~StandbyReplica();
    StandbyReplica(const StandbyReplica&) = delete;
    StandbyReplica& operator=(const StandbyReplica&) = delete;

    void start(std::unique_ptr<ReplicationLink> link);

    /// A group the stream left open stays open.
    void stop();

    [[nodiscard]] bool disconnected() const noexcept {
        return disconnected_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::int64_t received() const noexcept {
        return received_.load(std::memory_order_acquire);
    }
    /// Counts across links: a stuck count means a silent primary even if its port accepts.
    [[nodiscard]] std::uint64_t heard() const noexcept {
        return heard_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::int64_t written() const noexcept {
        return written_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::int64_t applied() const noexcept {
        return applied_.load(std::memory_order_acquire);
    }

    /// Read after `stop`.
    enum class Turn {
        NONE,
        NEXT_RUN,
        SEED,
        PROMOTE,
    };
    [[nodiscard]] Turn turn() const noexcept { return turn_.load(std::memory_order_acquire); }
    [[nodiscard]] std::uint64_t next_epoch() const noexcept {
        return next_epoch_.load(std::memory_order_acquire);
    }
    [[nodiscard]] std::string turn_reason() const;

    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }
    [[nodiscard]] std::string failure() const;
    [[nodiscard]] std::uint64_t epoch() const noexcept { return config_.epoch; }
    [[nodiscard]] const PipelinedExchangeCore& core() const noexcept { return *core_; }

    struct Counters {
        std::uint64_t frames = 0;
        std::uint64_t bytes = 0;
        std::uint64_t acks = 0;
        std::uint64_t syncs = 0;
        std::uint64_t probes_matched = 0;
        std::uint64_t probes_mismatched = 0;
        std::uint64_t probes_skipped = 0;
        std::size_t queued = 0;
        std::size_t unwritten = 0;
        std::uint64_t held_back = 0;
        std::size_t queued_bytes = 0;
        std::size_t unwritten_bytes = 0;
        std::uint64_t snapshots = 0;
        std::uint64_t snapshot_nanos = 0;
        std::int64_t last_snapshot = -1;
        std::uint64_t snapshots_dropped = 0;
        std::uint64_t partitions_dropped = 0;
        std::uint64_t auth_failures = 0;
    };
    [[nodiscard]] Counters counters() const;

private:
    struct Item {
        ReplicationMessage type;
        std::int64_t sequence;
        std::vector<std::byte> payload;
    };

    void receive_run();
    void journal_run();
    void apply_run();
    void fail(std::string why);
    void let_go() noexcept;
    void turn_to(Turn turn, std::string why = {});
    std::atomic<Turn> turn_{Turn::NONE};
    std::atomic<std::uint64_t> next_epoch_{0};
    std::string turn_reason_; ///< under `failure_mutex_`
    bool send(ReplicationMessage type,
              std::int64_t sequence,
              std::span<const std::byte> payload = {});
    bool sync_now();
    bool send_fetched(std::int64_t from);
    void wake_all();

    PipelinedExchangeCore* core_;
    SnapshotStorage* journal_;
    Config config_;
    const ReplicationClock* clock_;

    std::unique_ptr<ReplicationLink> link_;
    std::mutex send_mutex_;
    /// `out` under `send_mutex_`, `in` owned by the receiver.
    PeerSession session_;
    std::vector<std::byte> sealed_;
    std::atomic<std::uint64_t> auth_failures_{0};

    mutable std::mutex queue_mutex_;
    std::condition_variable apply_ready_;
    std::condition_variable write_ready_;
    std::deque<Item> apply_queue_;
    std::deque<Item> write_queue_;
    std::size_t apply_bytes_ = 0;
    std::size_t write_bytes_ = 0;
    std::condition_variable room_;
    std::atomic<std::uint64_t> held_back_{0};

    std::atomic<std::int64_t> received_;
    std::atomic<std::uint64_t> heard_{0}; ///< written by the receiver only
    std::atomic<std::int64_t> written_;
    std::atomic<std::int64_t> applied_;
    // Owned by the journal writer.
    std::int64_t synced_;
    std::int64_t held_at_start_ = -1;
    bool unsynced_ = false;
    std::chrono::steady_clock::time_point last_sync_{};

    std::atomic<bool> stop_{false};
    std::atomic<bool> receiving_{false};
    std::atomic<bool> disconnected_{false};
    std::atomic<bool> failed_{false};
    mutable std::mutex failure_mutex_;
    std::string failure_;

    std::atomic<std::uint64_t> frames_{0};
    std::atomic<std::uint64_t> bytes_{0};
    std::atomic<std::uint64_t> acks_{0};
    std::atomic<std::uint64_t> syncs_{0};
    std::atomic<std::uint64_t> matched_{0};
    std::atomic<std::uint64_t> mismatched_{0};
    std::atomic<std::uint64_t> skipped_{0};
    /// Owned by the applier.
    static constexpr std::size_t kMarksKept = 4;
    void take_mark(std::int64_t sequence);
    std::int64_t mark_ = -1;
    std::deque<std::pair<std::int64_t, StateHashReport>> marks_;

    // Owned by the applier.
    bool take_snapshot();
    void retain();
    std::atomic<std::uint64_t> snapshots_dropped_{0};
    std::atomic<std::uint64_t> partitions_dropped_{0};
    std::chrono::steady_clock::time_point last_snapshot_at_{};
    std::atomic<std::uint64_t> snapshots_{0};
    std::atomic<std::uint64_t> snapshot_nanos_{0};
    std::atomic<std::int64_t> last_snapshot_{-1};

    std::thread receiver_;
    std::thread writer_;
    std::thread applier_;
};

} // namespace oeme::core
