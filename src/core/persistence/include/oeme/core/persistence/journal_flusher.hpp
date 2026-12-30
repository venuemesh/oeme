// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <atomic>

#include "oeme/core/common/live_histogram.hpp"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <thread>
#include <vector>

namespace oeme::core {

class MultiProducerSequencer;

class JournalFlusher {
public:
    struct Config {
        std::size_t slots = 32; ///< power of two
        std::size_t record_bytes = 256 * 1024;
        std::size_t compressors = 0;
        std::size_t compress_threshold = 2048;
        /// A slot is reused only once the follower (the replicator) passed it too.
        bool followed = false;
        std::chrono::nanoseconds linger{0};
        std::size_t linger_bytes = 16 * 1024;
    };

    static constexpr std::int64_t kMerged = std::numeric_limits<std::int64_t>::min();

    struct Block {
        std::span<const std::byte> frame;
        std::int64_t sequence = 0;
    };

    /// `*storage` may be set after construction.
    JournalFlusher(SnapshotStorage* const* storage,
                   MultiProducerSequencer& sequencer,
                   const Config& config);
    ~JournalFlusher();
    JournalFlusher(const JournalFlusher&) = delete;
    JournalFlusher& operator=(const JournalFlusher&) = delete;

    [[nodiscard]] Sequence& durable() noexcept { return durable_; }

    void start();
    void stop();
    [[nodiscard]] std::thread& thread() noexcept { return thread_; }
    [[nodiscard]] std::thread& sync_thread() noexcept { return syncer_; }
    [[nodiscard]] std::vector<std::thread>& compressor_threads() noexcept { return workers_; }
    [[nodiscard]] bool running() const noexcept { return thread_.joinable(); }

    [[nodiscard]] bool compresses() const noexcept { return compressors_ != 0; }

    [[nodiscard]] bool submit(std::span<const std::byte> block, std::int64_t sequence);

    [[nodiscard]] bool submit_records(std::span<const std::byte> records, std::int64_t sequence);

    [[nodiscard]] bool drain();

    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }

    /// Follower side, single thread.
    [[nodiscard]] std::uint64_t finished(std::uint64_t from) const noexcept;
    [[nodiscard]] Block block(std::uint64_t at) const noexcept;
    void follow_to(std::uint64_t position) noexcept {
        followed_.store(position, std::memory_order_release);
    }
    [[nodiscard]] std::uint64_t handed_over() const noexcept {
        return tail_.load(std::memory_order_acquire);
    }
    /// Given to the store, synced or not: a follower may read a block before it is durable.
    [[nodiscard]] std::int64_t written_to() const noexcept {
        return written_sequence_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::uint64_t syncs() const noexcept {
        return syncs_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t blocks() const noexcept {
        return blocks_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t write_nanos() const noexcept {
        return write_ns_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t sync_nanos() const noexcept {
        return sync_ns_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] const LiveHistogram& sync_histogram() const noexcept { return sync_histogram_; }
    [[nodiscard]] std::uint64_t bytes() const noexcept {
        return bytes_.load(std::memory_order_relaxed);
    }

private:
    struct Slot {
        std::unique_ptr<std::byte[]> data;
        std::size_t capacity = 0;
        std::size_t size = 0;
        std::unique_ptr<std::byte[]> records;
        std::size_t records_capacity = 0;
        /// Atomic, as is `handed_ns`: a compressor may read a slot the stage is refilling;
        /// its claim then fails and what it read is discarded.
        std::atomic<std::size_t> records_size{0};
        std::int64_t sequence = 0;
        std::atomic<std::int64_t> handed_ns{0};
        std::atomic<std::uint64_t> ready{0}; ///< ticket + 1 of the block whose frame is in `data`
    };

    void seal_run(std::uint64_t from,
                  std::uint64_t end,
                  BlockSealer& sealer,
                  std::vector<std::byte>& merged);

    void run();
    void sync_run();
    void compress_run();
    void fail() noexcept;
    bool wait_for_room(std::uint64_t tail);
    void publish(std::uint64_t tail, Slot& slot, std::int64_t sequence);
    static void relax() noexcept;

    SnapshotStorage* const* storage_;
    MultiProducerSequencer* sequencer_;
    std::vector<Slot> slots_;
    std::size_t mask_;
    std::size_t compressors_;
    std::size_t compress_threshold_;
    bool has_follower_;
    std::int64_t linger_ns_;
    std::size_t linger_bytes_;
    std::size_t record_bytes_;

    Sequence durable_;

    alignas(kCounterIsolation) std::atomic<std::uint64_t> tail_{0};
    alignas(kCounterIsolation) std::atomic<std::uint64_t> head_{0};
    alignas(kCounterIsolation) std::atomic<std::uint64_t> claim_{0};
    alignas(kCounterIsolation) std::atomic<std::uint64_t> followed_{0};
    alignas(kCounterIsolation) std::atomic<std::uint64_t> written_{0};
    std::atomic<std::int64_t> written_sequence_{-1};
    alignas(kCounterIsolation) std::atomic<std::uint64_t> synced_{0};
    std::atomic<bool> writer_done_{false};
    alignas(kCounterIsolation) std::atomic<bool> stopping_{false};
    std::atomic<bool> failed_{false};
    std::atomic<std::uint64_t> syncs_{0};
    LiveHistogram sync_histogram_;
    std::atomic<std::uint64_t> blocks_{0};
    std::atomic<std::uint64_t> write_ns_{0};
    std::atomic<std::uint64_t> sync_ns_{0};
    std::atomic<std::uint64_t> bytes_{0};
    std::thread thread_;
    std::thread syncer_;
    std::vector<std::thread> workers_;
};

} // namespace oeme::core
