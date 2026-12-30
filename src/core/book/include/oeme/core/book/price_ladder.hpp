// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/book/art_price_index.hpp"
#include "oeme/core/common/platform.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <functional>
#include <limits>
#include <utility>
#include <vector>

namespace oeme::core {

/// A bitmap-indexed window of slots around the prices in play, a radix tree for the rest.
class alignas(64) PriceLadder {
public:
    static constexpr std::uint32_t kNoValue = ArtPriceIndex::kNoValue;
    using Probe = ArtPriceIndex::Probe;

    static constexpr std::int64_t kSlots = 65536;

    static constexpr std::uint32_t kMissesBeforeMove = 64;

    PriceLadder() = default;
    ~PriceLadder();
    PriceLadder(const PriceLadder&) = delete;
    PriceLadder& operator=(const PriceLadder&) = delete;
    PriceLadder(PriceLadder&& other) noexcept;
    PriceLadder& operator=(PriceLadder&& other) noexcept;

    [[nodiscard]] std::uint32_t get(std::int64_t key) const noexcept {
        if (in_window(key)) {
            return value_of(&slots_[slot_of(key)]);
        }
        return tails_.get(key);
    }

    [[nodiscard]] const std::uint32_t* window_slot(std::int64_t key) const noexcept {
        return in_window(key) ? &slots_[slot_of(key)] : nullptr;
    }

    /// Branch-free: outside the window, a slot that holds nothing.
    [[nodiscard]] const std::uint32_t* slot_or_empty(std::int64_t key) const noexcept {
        const std::uint64_t at =
            static_cast<std::uint64_t>(key) - static_cast<std::uint64_t>(base_);
        const bool in = placed_ & (at < static_cast<std::uint64_t>(kSlots));
        const std::uintptr_t slot =
            reinterpret_cast<std::uintptr_t>(slots_) + (at % kSlots) * sizeof(std::uint32_t);
        return platform::pick(in, reinterpret_cast<const std::uint32_t*>(slot), &kNoSlot);
    }

    [[nodiscard]] static bool in_window_slot(const std::uint32_t* slot) noexcept {
        return slot != &kNoSlot;
    }

    /// Slots hold values inverted, so an unwritten (zero) slot is empty.
    [[nodiscard]] static std::uint32_t value_of(const std::uint32_t* slot) noexcept {
        return ~*slot;
    }

    /// `value` is never `kNoValue`.
    void put(std::int64_t key, std::uint32_t value) {
        if (!in_window(key)) {
            if (!place_for(key)) {
                tails_.put(key, value);
                return;
            }
        }
        misses_ = 0;
        const std::size_t slot = slot_of(key);
        if (slots_[slot] == kEmpty) {
            mark(slot);
            ++in_window_;
        }
        slots_[slot] = ~value;
    }

    bool remove(std::int64_t key) {
        if (!in_window(key)) {
            return tails_.remove(key);
        }
        const std::size_t slot = slot_of(key);
        if (slots_[slot] == kEmpty) {
            return false;
        }
        slots_[slot] = kEmpty;
        unmark(slot);
        --in_window_;
        return true;
    }

    [[nodiscard]] std::uint32_t lower_value(std::int64_t key) const noexcept {
        return nearest(key, true).neighbour;
    }

    [[nodiscard]] std::uint32_t higher_value(std::int64_t key) const noexcept {
        return nearest(key, false).neighbour;
    }

    [[nodiscard]] Probe probe(std::int64_t key, bool want_lower) const noexcept {
        if (in_window(key)) {
            const std::uint32_t value = value_of(&slots_[slot_of(key)]);
            if (value != kNoValue) {
                return Probe{.value = value};
            }
            return nearest(key, want_lower);
        }
        const Probe found = tails_.probe(key, want_lower);
        if (found.value != kNoValue) {
            return found;
        }
        return past_the_tree(key, want_lower, found);
    }

    [[nodiscard]] Probe nearest(std::int64_t key, bool want_lower) const noexcept {
        if (in_window(key)) {
            const std::size_t slot = slot_of(key);
            const std::size_t found = want_lower ? set_below(slot) : set_above(slot);
            if (found != kNone) {
                return Probe{.neighbour = value_of(&slots_[found]), .neighbour_key = key_of(found)};
            }
            // The tree's levels on that side all lie beyond the window.
            return tails_.nearest(key, want_lower);
        }
        return past_the_tree(key, want_lower, tails_.nearest(key, want_lower));
    }

    void for_each(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                  std::size_t limit) const;

    void for_each_desc(const std::function<void(std::int64_t, std::uint32_t)>& fn,
                       std::size_t limit) const;

    [[nodiscard]] std::size_t size(std::size_t limit) const noexcept {
        return std::min(size(), limit);
    }
    [[nodiscard]] std::size_t size() const noexcept { return in_window_ + tails_.size(); }
    [[nodiscard]] bool empty() const noexcept { return size() == 0; }

    void clear();

    [[nodiscard]] bool validate_internal_state() const;

    [[nodiscard]] std::int64_t window_start() const noexcept { return base_; }
    [[nodiscard]] std::size_t outside_window() const noexcept { return tails_.size(); }

private:
    static constexpr std::size_t kWords = static_cast<std::size_t>(kSlots) / 64;
    static constexpr std::size_t kGroups = kWords / 64;
    static_assert(kGroups * 64 * 64 == static_cast<std::size_t>(kSlots),
                  "whole groups of whole words");
    static_assert(kGroups <= 64, "the summary is one word");
    static constexpr std::size_t kNone = std::numeric_limits<std::size_t>::max();
    static constexpr std::uint32_t kEmpty = ~kNoValue;
    static_assert(kEmpty == 0);
    static constexpr std::uint32_t kNoSlot = kEmpty;

    [[nodiscard]] bool in_window(std::int64_t key) const noexcept {
        // Unsigned: a key below wraps to a large distance. The window never straddles the ends
        // of the range.
        return placed_
               && static_cast<std::uint64_t>(key) - static_cast<std::uint64_t>(base_)
                      < static_cast<std::uint64_t>(kSlots);
    }
    [[nodiscard]] std::size_t slot_of(std::int64_t key) const noexcept {
        static_assert(sizeof(std::size_t) == sizeof(std::uint64_t));
        return static_cast<std::uint64_t>(key) - static_cast<std::uint64_t>(base_);
    }
    [[nodiscard]] std::int64_t key_of(std::size_t slot) const noexcept {
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(base_) + slot);
    }

    [[nodiscard]] static std::uint64_t bit(std::size_t i) noexcept {
        return std::uint64_t{1} << (i % 64);
    }
    [[nodiscard]] static std::uint64_t below(std::size_t i) noexcept { return bit(i) - 1U; }
    [[nodiscard]] static std::uint64_t above(std::size_t i) noexcept {
        return ~std::uint64_t{1} << (i % 64);
    }
    [[nodiscard]] static std::size_t top(std::uint64_t bits) noexcept {
        return 63 - static_cast<std::size_t>(std::countl_zero(bits));
    }
    [[nodiscard]] static std::size_t bottom(std::uint64_t bits) noexcept {
        return static_cast<std::size_t>(std::countr_zero(bits));
    }

    void mark(std::size_t slot) noexcept {
        const std::size_t word = slot / 64;
        words_[word] |= bit(slot);
        groups_[word / 64] |= bit(word);
        summary_ |= bit(word / 64);
    }
    void unmark(std::size_t slot) noexcept {
        const std::size_t word = slot / 64;
        words_[word] &= ~bit(slot);
        if (words_[word] == 0) {
            const std::size_t group = word / 64;
            groups_[group] &= ~bit(word);
            if (groups_[group] == 0) {
                summary_ &= ~bit(group);
            }
        }
    }

    [[nodiscard]] std::size_t word_below(std::size_t word) const noexcept {
        const std::size_t group = word / 64;
        const std::uint64_t here = groups_[group] & below(word);
        if (here != 0) {
            return group * 64 + top(here);
        }
        const std::uint64_t groups = summary_ & below(group);
        if (groups == 0) {
            return kNone;
        }
        const std::size_t g = top(groups);
        return g * 64 + top(groups_[g]);
    }

    [[nodiscard]] std::size_t word_above(std::size_t word) const noexcept {
        const std::size_t group = word / 64;
        const std::uint64_t here = groups_[group] & above(word);
        if (here != 0) {
            return group * 64 + bottom(here);
        }
        const std::uint64_t groups = summary_ & above(group);
        if (groups == 0) {
            return kNone;
        }
        const std::size_t g = bottom(groups);
        return g * 64 + bottom(groups_[g]);
    }

    [[nodiscard]] std::size_t set_below(std::size_t slot) const noexcept {
        const std::size_t word = slot / 64;
        const std::uint64_t here = words_[word] & below(slot);
        if (here != 0) {
            return word * 64 + top(here);
        }
        const std::size_t w = word_below(word);
        return w == kNone ? kNone : w * 64 + top(words_[w]);
    }

    [[nodiscard]] std::size_t set_above(std::size_t slot) const noexcept {
        const std::size_t word = slot / 64;
        const std::uint64_t here = words_[word] & above(slot);
        if (here != 0) {
            return word * 64 + bottom(here);
        }
        const std::size_t w = word_above(word);
        return w == kNone ? kNone : w * 64 + bottom(words_[w]);
    }

    template <typename Fn>
    void each_set(Fn&& fn) const {
        for (std::uint64_t gs = summary_; gs != 0; gs &= gs - 1U) {
            const std::size_t g = bottom(gs);
            for (std::uint64_t ws = groups_[g]; ws != 0; ws &= ws - 1U) {
                const std::size_t w = g * 64 + bottom(ws);
                for (std::uint64_t bits = words_[w]; bits != 0; bits &= bits - 1U) {
                    if (!fn(w * 64 + bottom(bits))) {
                        return;
                    }
                }
            }
        }
    }

    template <typename Fn>
    void each_set_desc(Fn&& fn) const {
        for (std::uint64_t gs = summary_; gs != 0; gs &= ~(std::uint64_t{1} << top(gs))) {
            const std::size_t g = top(gs);
            for (std::uint64_t ws = groups_[g]; ws != 0; ws &= ~(std::uint64_t{1} << top(ws))) {
                const std::size_t w = g * 64 + top(ws);
                for (std::uint64_t bits = words_[w]; bits != 0;
                     bits &= ~(std::uint64_t{1} << top(bits))) {
                    if (!fn(w * 64 + top(bits))) {
                        return;
                    }
                }
            }
        }
    }

    [[nodiscard]] Probe past_the_tree(std::int64_t key,
                                      bool want_lower,
                                      const Probe& found) const noexcept {
        if (in_window_ == 0) {
            return found;
        }
        const bool below = key < base_;
        if (below == want_lower) {
            return found;
        }
        // The tree holds nothing inside the window.
        if (found.neighbour != kNoValue
            && (below ? found.neighbour_key < base_ : found.neighbour_key > base_)) {
            return found;
        }
        const std::size_t slot = below ? lowest() : highest();
        return Probe{.neighbour = value_of(&slots_[slot]), .neighbour_key = key_of(slot)};
    }

    [[nodiscard]] std::size_t lowest() const noexcept {
        const std::size_t g = bottom(summary_);
        const std::size_t w = g * 64 + bottom(groups_[g]);
        return w * 64 + bottom(words_[w]);
    }
    [[nodiscard]] std::size_t highest() const noexcept {
        const std::size_t g = top(summary_);
        const std::size_t w = g * 64 + top(groups_[g]);
        return w * 64 + top(words_[w]);
    }

    bool place_for(std::int64_t key);

    void move_window(std::int64_t start);

    [[nodiscard]] static std::int64_t start_around(std::int64_t key) noexcept;

    /// The count is the caller's to clear.
    void clear_window() noexcept;

    // What a probe reads besides the bitmap sits in the first cache line.
    bool placed_ = false;
    std::int64_t base_ = 0;
    std::size_t in_window_ = 0;
    std::uint32_t misses_ = 0;
    std::uint64_t summary_ = 0;
    /// Mapped on first placement; pages are touched only where a level has been.
    std::uint32_t* slots_ = nullptr;
    std::array<std::uint64_t, kGroups> groups_{};
    std::array<std::uint64_t, kWords> words_{};
    ArtPriceIndex tails_;
    std::vector<std::pair<std::int64_t, std::uint32_t>> moving_;
};

static_assert(alignof(PriceLadder) == 64);

} // namespace oeme::core
