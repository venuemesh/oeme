// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/marketdata/feed_id_map.hpp"

#include <random>

namespace oeme::core {

std::uint64_t FeedIdMap::drawn_multiplier() {
    static const std::uint64_t drawn = [] {
        std::random_device device;
        std::uint64_t z =
            (static_cast<std::uint64_t>(device()) << 32U) ^ static_cast<std::uint64_t>(device());
        // splitmix64 finaliser: every bit of the draw reaches the high half the home comes from.
        z = (z ^ (z >> 30U)) * 0xBF58'476D'1CE4'E5B9ULL;
        z = (z ^ (z >> 27U)) * 0x94D0'49BB'1331'11EBULL;
        return (z ^ (z >> 31U)) | 1U;
    }();
    return drawn;
}

std::uint32_t FeedIdMap::find(std::int64_t key) const noexcept {
    if (slots_.empty()) {
        return kNil;
    }
    for (std::size_t at = home(key);; at = (at + 1) & mask_) {
        const Slot& slot = slots_[at];
        if (!slot.used) {
            return kNil;
        }
        if (slot.key == key) {
            return slot.value;
        }
    }
}

void FeedIdMap::insert(std::int64_t key, std::uint32_t value) {
    if ((size_ + 1) * 2 > slots_.size()) {
        grow();
    }
    std::size_t at = home(key);
    while (slots_[at].used) {
        at = (at + 1) & mask_;
    }
    slots_[at] = Slot{.key = key, .value = value, .used = true};
    ++size_;
}

void FeedIdMap::erase(std::int64_t key) noexcept {
    if (slots_.empty()) {
        return;
    }
    std::size_t at = home(key);
    while (!slots_[at].used || slots_[at].key != key) {
        if (!slots_[at].used) {
            return;
        }
        at = (at + 1) & mask_;
    }
    std::size_t hole = at;
    for (std::size_t next = (hole + 1) & mask_; slots_[next].used; next = (next + 1) & mask_) {
        const std::size_t want = home(slots_[next].key);
        // Movable into the hole when its home is not in (hole, next].
        const bool between =
            hole <= next ? (want > hole && want <= next) : (want > hole || want <= next);
        if (!between) {
            slots_[hole] = slots_[next];
            hole = next;
        }
    }
    slots_[hole] = Slot{};
    --size_;
}

void FeedIdMap::grow() {
    std::vector<Slot> old = std::move(slots_);
    slots_.assign(old.empty() ? 1'024 : old.size() * 2, Slot{});
    mask_ = slots_.size() - 1;
    size_ = 0;
    for (const Slot& slot : old) {
        if (slot.used) {
            insert(slot.key, slot.value);
        }
    }
}

} // namespace oeme::core
