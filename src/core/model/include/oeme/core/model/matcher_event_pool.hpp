// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/matcher_event.hpp"
#include "oeme/core/common/platform.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <vector>

namespace oeme::core {

struct OrderCommand;
struct CoreCommand;

/// Chunks never move and are published atomically, since other stages read while matching grows
/// it; only this shard's matching thread touches the free list, others return chains by queue.
class MatcherEventPool {
public:
    static constexpr std::size_t kDefaultCapacity = 1024;

    static constexpr std::uint32_t kIndexBits = 24;
    static constexpr std::uint32_t kIndexMask = (1U << kIndexBits) - 1U;
    static constexpr std::uint32_t kMaxPools = 1U << (32U - kIndexBits);
    /// Ring region included: an index must fit beside the pool tag.
    static constexpr std::size_t kMostEvents = std::size_t{1} << kIndexBits;

    [[nodiscard]] static constexpr std::size_t events_with_region(std::size_t initial_capacity,
                                                                  std::size_t region) noexcept {
        std::size_t chunks = (initial_capacity + kChunkSize - 1) / kChunkSize;
        if (chunks == 0) {
            chunks = 1;
        }
        std::size_t size = kChunkSize;
        while (size < region) {
            size *= 2;
        }
        return chunks * kChunkSize + size;
    }

    [[nodiscard]] static constexpr std::uint32_t pool_of(EventRef ref) noexcept {
        return ref >> kIndexBits;
    }

    /// `pool_id` must be unique among the pools whose chains can meet.
    explicit MatcherEventPool(std::size_t initial_capacity = kDefaultCapacity,
                              std::uint32_t pool_id = 0);

    [[nodiscard]] std::uint32_t pool_id() const noexcept { return pool_id_; }

    [[nodiscard]] bool owns(EventRef ref) const noexcept {
        return ref != kNoEvent && pool_of(ref) == pool_id_;
    }

    [[nodiscard]] EventRef acquire();

    /// Does nothing in ring mode.
    void release_chain(EventRef head) noexcept;

    // Ring mode: a node is reused once its command is `lap` sequences behind (producers cannot get
    // further ahead); overflow comes from the free list. The pipeline is idle around the switch.
    void enter_ring(std::size_t region, std::int64_t lap);
    void leave_ring() noexcept;
    [[nodiscard]] bool in_ring() const noexcept { return ring_; }

    /// Sequences only grow.
    void begin_command(std::int64_t sequence) noexcept {
        current_ = sequence;
        if (sequence >= next_block_) {
            new_block(sequence);
        }
    }

    void prefetch_for_release(EventRef head) const noexcept { platform::prefetch_write(&at(head)); }

    [[nodiscard]] MatcherTradeEvent& operator[](EventRef ref) noexcept { return at(ref); }
    [[nodiscard]] const MatcherTradeEvent& operator[](EventRef ref) const noexcept {
        return at(ref);
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return chunk_count_.load(std::memory_order_acquire) * kChunkSize;
    }
    [[nodiscard]] std::size_t in_use() const noexcept { return in_use_; }

    [[nodiscard]] bool validate_internal_state() const noexcept;

private:
    static constexpr std::size_t kChunkShift = 12;
    static constexpr std::size_t kChunkSize = std::size_t{1} << kChunkShift;
    static constexpr std::size_t kChunkMask = kChunkSize - 1;

    // Fixed, so publishing a chunk never moves the table.
    static constexpr std::size_t kMaxChunks = 4096;

    [[nodiscard]] MatcherTradeEvent& at(EventRef ref) const noexcept {
        // Pairs with the release in `add_chunk`. A reader only indexes a chunk that already held
        // the node it was given, so it never sees an unpublished pointer.
        const std::uint32_t index = ref & kIndexMask;
        return chunks_[index >> kChunkShift].load(std::memory_order_acquire)[index & kChunkMask];
    }

    void add_chunk(bool linked = true);

    void new_block(std::int64_t sequence) noexcept;
    [[nodiscard]] EventRef acquire_from_region() noexcept;
    [[nodiscard]] EventRef acquire_free();

    std::vector<std::unique_ptr<MatcherTradeEvent[]>> owned_;

    mutable std::array<std::atomic<MatcherTradeEvent*>, kMaxChunks> chunks_{};
    std::atomic<std::size_t> chunk_count_{0};

    std::uint32_t pool_id_ = 0;
    EventRef free_head_ = kNoEvent;
    std::size_t in_use_ = 0;

    bool ring_ = false;
    std::uint32_t region_base_ = 0;
    std::uint32_t region_size_ = 0;
    std::uint64_t cursor_ = 0;
    std::int64_t lap_ = 0;
    std::int64_t current_ = 0;

    // The cursor at the start of each recent block, a block being an eighth of a lap. A command a
    // lap behind is at most nine blocks back, so everything taken before that block is free.
    static constexpr std::size_t kBlocks = 16;
    std::array<std::uint64_t, kBlocks> block_starts_{};
    std::int64_t block_shift_ = 0;
    std::int64_t next_block_ = std::numeric_limits<std::int64_t>::max();
    std::int64_t first_block_ = std::numeric_limits<std::int64_t>::max();
    std::uint64_t entered_at_ = 0;

    struct Overflow {
        std::int64_t sequence;
        EventRef node;
    };
    std::vector<Overflow> overflow_;
    std::size_t overflow_head_ = 0;
};

/// A REJECT is prepended, trades are appended in matching order.
class EventChain {
public:
    void append(MatcherEventPool& pool, EventRef node) noexcept;
    void prepend(MatcherEventPool& pool, EventRef node) noexcept;

    /// `other` is left describing nodes it no longer owns.
    void splice(MatcherEventPool& pool, const EventChain& other) noexcept;

    [[nodiscard]] static EventChain adopt(const MatcherEventPool& pool, EventRef head) noexcept;

    [[nodiscard]] EventRef head() const noexcept { return head_; }

    [[nodiscard]] EventRef tail() const noexcept { return tail_; }

    [[nodiscard]] bool empty() const noexcept { return head_ == kNoEvent; }

private:
    EventRef head_ = kNoEvent;
    EventRef tail_ = kNoEvent;
};

/// Shards race to CAS onto `cmd.matcher_event`; readers regroup by section, so order is free.
void attach_section(CoreCommand& cmd, MatcherEventPool& pool, const EventChain& section) noexcept;

template <typename Sink>
void split_chain_by_pool(std::span<MatcherEventPool* const> pools, EventRef head, Sink&& sink) {
    while (head != kNoEvent) {
        MatcherEventPool& pool = *pools[static_cast<std::size_t>(MatcherEventPool::pool_of(head))];

        EventRef tail = head;
        EventRef next = pool[tail].next;
        while (next != kNoEvent && MatcherEventPool::pool_of(next) == pool.pool_id()) {
            tail = next;
            next = pool[tail].next;
        }

        pool[tail].next = kNoEvent;
        sink(pool, head);
        head = next;
    }
}

[[nodiscard]] std::size_t chain_length(const MatcherEventPool& pool, EventRef head) noexcept;

[[nodiscard]] StateHash hash_chain(const MatcherEventPool& pool, EventRef head) noexcept;

[[nodiscard]] bool validate_chain(const MatcherEventPool& pool, EventRef head) noexcept;

} // namespace oeme::core
