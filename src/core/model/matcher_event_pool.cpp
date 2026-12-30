// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/matcher_event_pool.hpp"

#include "oeme/core/model/core_command.hpp"
#include "oeme/core/model/order_command.hpp"

#include <algorithm>
#include <atomic>
#include <new>
#include <stdexcept>

namespace oeme::core {

MatcherEventPool::MatcherEventPool(std::size_t initial_capacity, std::uint32_t pool_id)
    : pool_id_{pool_id} {
    if (pool_id >= kMaxPools) {
        throw std::invalid_argument{"event pool id does not fit in the reference tag"};
    }
    while (capacity() < initial_capacity) {
        add_chunk();
    }
    if (owned_.empty()) {
        add_chunk();
    }
}

void MatcherEventPool::add_chunk(bool linked) {
    const std::size_t index = owned_.size();
    if (index >= kMaxChunks) {
        throw std::bad_alloc{};
    }

    if ((index + 1) * kChunkSize > kIndexMask + std::size_t{1}) {
        throw std::bad_alloc{}; // the index must fit beside the pool tag
    }

    owned_.push_back(std::make_unique<MatcherTradeEvent[]>(kChunkSize));
    MatcherTradeEvent* chunk = owned_.back().get();

    // Chunk before count, both release, so a reader that sees an index also sees its chunk.
    chunks_[index].store(chunk, std::memory_order_release);
    chunk_count_.store(index + 1, std::memory_order_release);
    if (!linked) {
        return;
    }

    const auto base = static_cast<EventRef>((pool_id_ << kIndexBits) | (index * kChunkSize));
    for (std::size_t i = kChunkSize; i > 0; --i) {
        const auto ref = static_cast<EventRef>(base + i - 1);
        at(ref).next = free_head_;
        free_head_ = ref;
    }
}

EventRef MatcherEventPool::acquire() {
    if (ring_) {
        const EventRef ref = acquire_from_region();
        if (ref != kNoEvent) {
            static constexpr MatcherTradeEvent kBlank{};
            at(ref) = kBlank;
            return ref;
        }
        // Nothing old enough in the region: spill to the free list until a lap behind.
        const EventRef spill = acquire_free();
        overflow_.push_back(Overflow{.sequence = current_, .node = spill});
        return spill;
    }
    return acquire_free();
}

EventRef MatcherEventPool::acquire_from_region() noexcept {
    // The oldest command in flight is a lap less one behind; its block began no later.
    const std::int64_t live = (current_ - lap_ + 1) >> block_shift_;
    const std::uint64_t oldest =
        live < first_block_ ? entered_at_
                            : block_starts_[static_cast<std::size_t>(live) & (kBlocks - 1)];
    if (cursor_ - oldest >= region_size_) {
        return kNoEvent;
    }
    const auto index = static_cast<std::uint32_t>(region_base_ + (cursor_ & (region_size_ - 1U)));
    ++cursor_;
    return (pool_id_ << kIndexBits) | index;
}

void MatcherEventPool::new_block(std::int64_t sequence) noexcept {
    const std::int64_t block = sequence >> block_shift_;
    std::int64_t from = first_block_ == std::numeric_limits<std::int64_t>::max()
                            ? block
                            : next_block_ >> block_shift_;
    from = std::max(from, block - static_cast<std::int64_t>(kBlocks) + 1);
    for (std::int64_t b = from; b <= block; ++b) {
        block_starts_[static_cast<std::size_t>(b) & (kBlocks - 1)] = cursor_;
    }
    if (first_block_ == std::numeric_limits<std::int64_t>::max()) {
        first_block_ = block;
    }
    next_block_ = (block + 1) << block_shift_;

    const std::int64_t dead = sequence - lap_;
    while (overflow_head_ < overflow_.size() && overflow_[overflow_head_].sequence <= dead) {
        const EventRef node = overflow_[overflow_head_++].node;
        at(node).next = free_head_;
        free_head_ = node;
        --in_use_;
    }
    if (overflow_head_ == overflow_.size()) {
        overflow_.clear();
        overflow_head_ = 0;
    }
}

void MatcherEventPool::enter_ring(std::size_t region, std::int64_t lap) {
    if (region_size_ == 0) {
        std::size_t size = kChunkSize;
        while (size < region) {
            size *= 2;
        }
        region_base_ = static_cast<std::uint32_t>(capacity());
        while (capacity() < region_base_ + size) {
            add_chunk(false);
        }
        region_size_ = static_cast<std::uint32_t>(size);
    }
    block_shift_ = 0;
    while ((std::int64_t{8} << block_shift_) < lap) {
        ++block_shift_;
    }
    overflow_.reserve(kChunkSize);
    lap_ = lap;
    entered_at_ = cursor_;
    first_block_ = std::numeric_limits<std::int64_t>::max();
    next_block_ = std::numeric_limits<std::int64_t>::min();
    current_ = 0;
    ring_ = true;
}

void MatcherEventPool::leave_ring() noexcept {
    for (std::size_t i = overflow_head_; i < overflow_.size(); ++i) {
        at(overflow_[i].node).next = free_head_;
        free_head_ = overflow_[i].node;
        --in_use_;
    }
    overflow_.clear();
    overflow_head_ = 0;
    next_block_ = std::numeric_limits<std::int64_t>::max();
    ring_ = false;
}

EventRef MatcherEventPool::acquire_free() {
    if (free_head_ == kNoEvent) {
        add_chunk();
    }

    const EventRef ref = free_head_;
    free_head_ = at(ref).next;

    // Not `MatcherTradeEvent{}`: that builds a stack temporary whose load cannot store-forward.
    static constexpr MatcherTradeEvent kBlank{};
    at(ref) = kBlank;
    ++in_use_;
    return ref;
}

void MatcherEventPool::release_chain(EventRef head) noexcept {
    if (ring_) {
        return;
    }
    while (head != kNoEvent) {
        const EventRef next = at(head).next;
        at(head).next = free_head_;
        free_head_ = head;
        --in_use_;
        head = next;
    }
}

bool MatcherEventPool::validate_internal_state() const noexcept {
    std::size_t free_count = 0;
    EventRef ref = free_head_;

    // Bounded, so a cycle in the free list ends the walk.
    while (ref != kNoEvent && free_count <= capacity()) {
        if (pool_of(ref) != pool_id_ || (ref & kIndexMask) >= capacity()) {
            return false;
        }
        ++free_count;
        ref = at(ref).next;
    }

    if (ref != kNoEvent) {
        return false; // cycle
    }
    return free_count + in_use_ + region_size_ == capacity();
}

void EventChain::append(MatcherEventPool& pool, EventRef node) noexcept {
    pool[node].next = kNoEvent;
    if (head_ == kNoEvent) {
        head_ = node;
    } else {
        pool[tail_].next = node;
    }
    tail_ = node;
}

void EventChain::prepend(MatcherEventPool& pool, EventRef node) noexcept {
    pool[node].next = head_;
    head_ = node;
    if (tail_ == kNoEvent) {
        tail_ = node;
    }
}

void EventChain::splice(MatcherEventPool& pool, const EventChain& other) noexcept {
    if (other.empty()) {
        return;
    }
    if (head_ == kNoEvent) {
        head_ = other.head_;
    } else {
        pool[tail_].next = other.head_;
    }
    tail_ = other.tail_;
}

EventChain EventChain::adopt(const MatcherEventPool& pool, EventRef head) noexcept {
    EventChain chain;
    chain.head_ = head;
    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        chain.tail_ = ref;
    }
    return chain;
}

void attach_section(CoreCommand& cmd, MatcherEventPool& pool, const EventChain& section) noexcept {
    if (section.empty()) {
        return;
    }

    // Treiber push of the whole section: on a lost race the tail is repointed and retried, so no
    // section is dropped or half-linked.
    std::atomic_ref<EventRef> field{cmd.matcher_event};
    EventRef current = field.load(std::memory_order_relaxed);
    do {
        pool[section.tail()].next = current;
    } while (!field.compare_exchange_weak(current, section.head(), std::memory_order_release,
                                          std::memory_order_relaxed));
}

std::size_t chain_length(const MatcherEventPool& pool, EventRef head) noexcept {
    std::size_t length = 0;
    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        ++length;
    }
    return length;
}

StateHash hash_chain(const MatcherEventPool& pool, EventRef head) noexcept {
    OrderedHash hasher;
    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        hasher.add(pool[ref].state_hash());
    }
    return hasher.finish();
}

bool validate_chain(const MatcherEventPool& pool, EventRef head) noexcept {
    bool first = true;
    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        const MatcherTradeEvent& event = pool[ref];

        if (!event.validate_internal_state()) {
            return false;
        }

        if (event.event_type == MatcherEventType::REJECT && !first) {
            // Only first in the chain or in a stop order's segment.
            return false;
        }
        if (is_stop_activation(event.event_type)) {
            first = true;
            continue;
        }
        if (is_uncross_fill(event.event_type)) {
            // Exactly one TRADE follows.
            if (event.next == kNoEvent || pool[event.next].event_type != MatcherEventType::TRADE) {
                return false;
            }
            first = false;
            continue;
        }
        if (event.event_type == MatcherEventType::STATUS_CHANGED) {
            first = false;
            continue;
        }

        if (event.event_type == MatcherEventType::REDUCE) {
            if (!first || event.next != kNoEvent) {
                return false;
            }
        }

        first = false;
    }
    return true;
}

namespace {

void cas_result_field(CommandResultCode& result,
                      bool ok,
                      CommandResultCode success,
                      CommandResultCode failure) noexcept {
    std::atomic_ref<CommandResultCode> field{result};

    if (!ok) {
        // A failure wins: two failing shards write the same code, and a later success must not
        // paper over it.
        field.store(failure, std::memory_order_release);
        return;
    }

    CommandResultCode current = field.load(std::memory_order_acquire);
    while (is_success_like(current) || current == CommandResultCode::NEW
           || current == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
        if (field.compare_exchange_weak(current, success, std::memory_order_release,
                                        std::memory_order_acquire)) {
            return;
        }
    }
    // Another shard failed; keep its code.
}

} // namespace

void cas_result(OrderCommand& cmd,
                bool ok,
                CommandResultCode success,
                CommandResultCode failure) noexcept {
    cas_result_field(cmd.result_code, ok, success, failure);
}

void cas_result(CoreCommand& cmd,
                bool ok,
                CommandResultCode success,
                CommandResultCode failure) noexcept {
    cas_result_field(cmd.result_code, ok, success, failure);
}

} // namespace oeme::core
