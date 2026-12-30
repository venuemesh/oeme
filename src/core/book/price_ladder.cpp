// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/price_ladder.hpp"

#include <sys/mman.h>

#include <new>

namespace oeme::core {

namespace {

constexpr std::size_t kSlotBytes =
    static_cast<std::size_t>(PriceLadder::kSlots) * sizeof(std::uint32_t);

/// Anonymous memory reads as zero until written, and only written pages take room.
std::uint32_t* map_slots() {
    void* const memory = ::mmap(nullptr, kSlotBytes, PROT_READ | PROT_WRITE,
                                MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (memory == MAP_FAILED) {
        throw std::bad_alloc();
    }
    return static_cast<std::uint32_t*>(memory);
}

void unmap_slots(std::uint32_t* slots) noexcept {
    if (slots != nullptr) {
        ::munmap(slots, kSlotBytes);
    }
}

} // namespace

PriceLadder::~PriceLadder() {
    unmap_slots(slots_);
}

PriceLadder::PriceLadder(PriceLadder&& other) noexcept
    : placed_{other.placed_},
      base_{other.base_},
      in_window_{other.in_window_},
      misses_{other.misses_},
      summary_{other.summary_},
      slots_{std::exchange(other.slots_, nullptr)},
      groups_{other.groups_},
      words_{other.words_},
      tails_{std::move(other.tails_)},
      moving_{std::move(other.moving_)} {
    other.placed_ = false;
    other.base_ = 0;
    other.in_window_ = 0;
    other.misses_ = 0;
    other.summary_ = 0;
    other.groups_.fill(0);
    other.words_.fill(0);
    // The tree's move leaves its counts behind without its nodes.
    other.tails_.clear();
}

PriceLadder& PriceLadder::operator=(PriceLadder&& other) noexcept {
    if (this != &other) {
        unmap_slots(slots_);
        placed_ = std::exchange(other.placed_, false);
        base_ = std::exchange(other.base_, 0);
        in_window_ = std::exchange(other.in_window_, 0);
        misses_ = std::exchange(other.misses_, 0);
        summary_ = std::exchange(other.summary_, 0);
        slots_ = std::exchange(other.slots_, nullptr);
        groups_ = other.groups_;
        words_ = other.words_;
        other.groups_.fill(0);
        other.words_.fill(0);
        tails_ = std::move(other.tails_);
        other.tails_.clear();
        moving_ = std::move(other.moving_);
    }
    return *this;
}

std::int64_t PriceLadder::start_around(std::int64_t key) noexcept {
    constexpr std::int64_t kHalf = kSlots / 2;
    constexpr std::int64_t kMin = std::numeric_limits<std::int64_t>::min();
    constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();
    if (key < kMin + kHalf) {
        return kMin;
    }
    if (key > kMax - kHalf) {
        return kMax - kSlots + 1;
    }
    return key - kHalf;
}

bool PriceLadder::place_for(std::int64_t key) {
    if (!placed_ || in_window_ == 0) {
        move_window(start_around(key));
        return true;
    }
    if (++misses_ < kMissesBeforeMove) {
        return false;
    }
    move_window(start_around(key));
    return true;
}

void PriceLadder::clear_window() noexcept {
    // Only slots that hold a level: touching others would commit pages for nothing.
    each_set([this](std::size_t slot) {
        slots_[slot] = kEmpty;
        return true;
    });
    for (std::uint64_t gs = summary_; gs != 0; gs &= gs - 1U) {
        const std::size_t g = bottom(gs);
        for (std::uint64_t ws = groups_[g]; ws != 0; ws &= ws - 1U) {
            words_[g * 64 + bottom(ws)] = 0;
        }
        groups_[g] = 0;
    }
    summary_ = 0;
}

void PriceLadder::move_window(std::int64_t start) {
    moving_.clear();
    each_set([this](std::size_t slot) {
        moving_.emplace_back(key_of(slot), value_of(&slots_[slot]));
        return true;
    });
    clear_window();
    in_window_ = 0;
    misses_ = 0;
    if (slots_ == nullptr) {
        slots_ = map_slots();
    }
    base_ = start;
    placed_ = true;

    const std::size_t from_tree = moving_.size();
    tails_.for_each(
        [&](std::int64_t key, std::uint32_t value) {
            if (in_window(key)) {
                moving_.emplace_back(key, value);
            }
        },
        tails_.size());
    for (std::size_t i = from_tree; i < moving_.size(); ++i) {
        tails_.remove(moving_[i].first);
    }

    for (const auto& [key, value] : moving_) {
        if (in_window(key)) {
            const std::size_t slot = slot_of(key);
            slots_[slot] = ~value;
            mark(slot);
            ++in_window_;
        } else {
            tails_.put(key, value);
        }
    }
}

void PriceLadder::for_each(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                           std::size_t limit) const {
    // One reference capture, so the tree's std::function does not allocate.
    struct Walk {
        const PriceLadder& self;
        const std::function<void(std::int64_t, std::uint32_t)>& fn;
        std::size_t left;
        bool window_done = false;

        void window() {
            window_done = true;
            self.each_set([this](std::size_t slot) {
                if (left == 0) {
                    return false;
                }
                fn(self.key_of(slot), PriceLadder::value_of(&self.slots_[slot]));
                --left;
                return true;
            });
        }
    } walk{*this, fn, limit};

    tails_.for_each(
        [&walk](std::int64_t key, std::uint32_t value) {
            if (!walk.window_done && walk.self.placed_ && key > walk.self.base_) {
                walk.window();
            }
            if (walk.left > 0) {
                walk.fn(key, value);
                --walk.left;
            }
        },
        tails_.size());
    if (!walk.window_done) {
        walk.window();
    }
}

void PriceLadder::for_each_desc(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                                std::size_t limit) const {
    struct Walk {
        const PriceLadder& self;
        const std::function<void(std::int64_t, std::uint32_t)>& fn;
        std::size_t left;
        bool window_done = false;

        void window() {
            window_done = true;
            self.each_set_desc([this](std::size_t slot) {
                if (left == 0) {
                    return false;
                }
                fn(self.key_of(slot), PriceLadder::value_of(&self.slots_[slot]));
                --left;
                return true;
            });
        }
    } walk{*this, fn, limit};

    tails_.for_each_desc(
        [&walk](std::int64_t key, std::uint32_t value) {
            if (!walk.window_done && walk.self.placed_ && key < walk.self.base_) {
                walk.window();
            }
            if (walk.left > 0) {
                walk.fn(key, value);
                --walk.left;
            }
        },
        tails_.size());
    if (!walk.window_done) {
        walk.window();
    }
}

void PriceLadder::clear() {
    tails_.clear();
    if (slots_ != nullptr) {
        clear_window();
    }
    in_window_ = 0;
    misses_ = 0;
    placed_ = false;
    base_ = 0;
}

bool PriceLadder::validate_internal_state() const {
    if (!tails_.validate_internal_state()) {
        return false;
    }
    if (!placed_) {
        return in_window_ == 0 && summary_ == 0;
    }
    if (slots_ == nullptr) {
        return false;
    }
    for (std::size_t g = 0; g < 64; ++g) {
        const bool any = g < kGroups && groups_[g] != 0;
        if (((summary_ >> g) & 1U) != (any ? 1U : 0U)) {
            return false;
        }
    }
    std::size_t counted = 0;
    for (std::size_t w = 0; w < kWords; ++w) {
        if (((groups_[w / 64] >> (w % 64)) & 1U) != (words_[w] != 0 ? 1U : 0U)) {
            return false;
        }
        // Every slot, to find a level without its bit; unwritten pages read as the zero page.
        std::uint64_t present = 0;
        for (std::size_t b = 0; b < 64; ++b) {
            present |= std::uint64_t{slots_[w * 64 + b] != kEmpty} << b;
        }
        if (present != words_[w]) {
            return false;
        }
        counted += static_cast<std::size_t>(std::popcount(present));
    }
    if (counted != in_window_) {
        return false;
    }
    bool tree_clear = true;
    tails_.for_each(
        [&](std::int64_t key, std::uint32_t) {
            if (in_window(key)) {
                tree_clear = false;
            }
        },
        tails_.size());
    return tree_clear;
}

} // namespace oeme::core
