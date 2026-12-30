// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bit>
#include <cassert>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

#include "oeme/core/common/platform.hpp"

namespace oeme::core {

/// Open addressing, linear probing, backward-shift deletion; `Empty` is the free-slot key.
template <std::integral Key,
          typename Value,
          Key Empty = std::numeric_limits<Key>::min(),
          bool Remember = false>
class FlatMap {
public:
    static constexpr Key kEmptyKey = Empty;

    FlatMap() = default;

    explicit FlatMap(std::size_t expected_entries) { reserve(expected_entries); }

    void reserve(std::size_t entries) {
        // Load factor at most 0.7.
        const std::size_t wanted = (entries * 10 + 6) / 7;
        std::size_t capacity = 8;
        while (capacity < wanted) {
            capacity *= 2;
        }
        if (capacity > slots_.size()) {
            rehash(capacity);
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] std::size_t capacity() const noexcept { return slots_.size(); }

    [[nodiscard]] [[gnu::always_inline]] Value* find(Key key) noexcept {
        const std::size_t at = locate(key);
        return at == kNotFound ? nullptr : &slots_[at].value;
    }

    [[nodiscard]] [[gnu::always_inline]] const Value* find(Key key) const noexcept {
        const std::size_t at = locate(key);
        return at == kNotFound ? nullptr : &slots_[at].value;
    }

    [[nodiscard]] bool contains(Key key) const noexcept { return locate(key) != kNotFound; }

    const Key* prefetch(Key key) const noexcept {
        if (slots_.empty()) {
            return nullptr;
        }
        const std::size_t at = start(key);
        platform::prefetch_read(&slots_[at]);
        return &slots_[at].key;
    }

    /// The returned pointer is valid until the next growing insert or any erase.
    template <typename... Args>
    [[gnu::always_inline]] Value* insert_or_assign(Key key, Args&&... args) {
        assert(key != kEmptyKey && "the empty sentinel cannot be used as a key");
        forget();
        // An empty first slot means the key is absent: a present key ends a run with no gap.
        if (!slots_.empty() && (size_ + 1) * 10 <= slots_.size() * 7) {
            Slot& first = slots_[start(key)];
            if (first.key == kEmptyKey) {
                first.key = key;
                first.value = Value(std::forward<Args>(args)...);
                ++size_;
                return &first.value;
            }
        }
        return insert_or_assign_probing(key, std::forward<Args>(args)...);
    }

    template <typename... Args>
    Value* insert_or_assign_probing(Key key, Args&&... args) {
        if (slots_.empty() || (size_ + 1) * 10 > slots_.size() * 7) {
            rehash(slots_.empty() ? 8 : slots_.size() * 2);
        }

        std::size_t at = start(key);
        while (slots_[at].key != kEmptyKey) {
            if (slots_[at].key == key) {
                slots_[at].value = Value(std::forward<Args>(args)...);
                return &slots_[at].value;
            }
            at = next(at);
        }

        slots_[at].key = key;
        slots_[at].value = Value(std::forward<Args>(args)...);
        ++size_;
        return &slots_[at].value;
    }

    Value& operator[](Key key) {
        if (Value* found = find(key)) {
            return *found;
        }
        return *insert_or_assign(key);
    }

    [[gnu::always_inline]] bool erase(Key key) {
        const std::size_t at = locate(key);
        if (at == kNotFound) {
            return false;
        }
        forget();
        if (slots_[next(at)].key == kEmptyKey) {
            slots_[at].key = kEmptyKey;
            slots_[at].value = Value{};
            --size_;
            return true;
        }
        erase_moving_back(at);
        return true;
    }

    void erase_moving_back(std::size_t at) {
        // Algorithm R (Knuth): move an entry into the hole if its run began at or before it.
        std::size_t hole = at;
        std::size_t scan = next(hole);
        while (slots_[scan].key != kEmptyKey) {
            const std::size_t ideal = start(slots_[scan].key);
            const bool wraps = scan < hole;
            const bool movable =
                wraps ? (ideal <= hole && ideal > scan) : (ideal <= hole || ideal > scan);
            if (movable) {
                slots_[hole].key = slots_[scan].key;
                slots_[hole].value = std::move(slots_[scan].value);
                hole = scan;
            }
            scan = next(scan);
        }

        slots_[hole].key = kEmptyKey;
        slots_[hole].value = Value{};
        --size_;
    }

    void clear() noexcept {
        forget();
        for (std::size_t at = 0; at < slots_.size(); ++at) {
            slots_[at].key = kEmptyKey;
            slots_[at].value = Value{};
        }
        size_ = 0;
    }

    /// No iterators: an erase can move a slot.
    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (std::size_t at = 0; at < slots_.size(); ++at) {
            if (slots_[at].key != kEmptyKey) {
                fn(slots_[at].key, slots_[at].value);
            }
        }
    }

    template <typename Fn>
    void for_each(Fn&& fn) {
        for (std::size_t at = 0; at < slots_.size(); ++at) {
            if (slots_[at].key != kEmptyKey) {
                fn(slots_[at].key, slots_[at].value);
            }
        }
    }

private:
    static constexpr std::size_t kNotFound = static_cast<std::size_t>(-1);

    /// Fibonacci hashing keeps the high bits, the ones the multiply mixes.
    [[nodiscard]] std::size_t start(Key key) const noexcept {
        constexpr std::uint64_t kGolden = 0x9E37'79B9'7F4A'7C15ULL;
        const auto bits = static_cast<std::uint64_t>(static_cast<std::make_unsigned_t<Key>>(key));
        return (bits * kGolden) >> shift_;
    }

    [[nodiscard]] std::size_t next(std::size_t at) const noexcept {
        return (at + 1) & (~std::uint64_t{0} >> shift_);
    }

    [[nodiscard]] [[gnu::always_inline]] std::size_t locate(Key key) const noexcept {
        if constexpr (Remember) {
            if (key == memo_.key) {
                return memo_.at == static_cast<std::uint32_t>(-1) ? kNotFound : memo_.at;
            }
        }
        std::size_t found = kNotFound;
        if (!slots_.empty() && key != kEmptyKey) {
            for (std::size_t at = start(key); slots_[at].key != kEmptyKey; at = next(at)) {
                if (slots_[at].key == key) {
                    found = at;
                    break;
                }
            }
        }
        if constexpr (Remember) {
            memo_.key = key;
            memo_.at = static_cast<std::uint32_t>(found);
        }
        return found;
    }

    /// Called before anything that changes a slot.
    void forget() const noexcept {
        if constexpr (Remember) {
            memo_ = Remembered{};
        }
    }

    void rehash(std::size_t capacity) {
        forget();
        std::vector<Slot> old_slots = std::move(slots_);

        slots_.assign(capacity, Slot{});
        size_ = 0;
        shift_ = static_cast<std::uint8_t>(64 - std::countr_zero(capacity));

        for (Slot& old : old_slots) {
            if (old.key != kEmptyKey) {
                insert_or_assign(old.key, std::move(old.value));
            }
        }
    }

    struct Slot {
        Key key = kEmptyKey;
        Value value{};
    };
    std::vector<Slot> slots_;
    std::size_t size_ = 0;
    /// 64 less log2 of the capacity; an empty table's 64 is never shifted by.
    std::uint8_t shift_ = 64;

    struct Remembered {
        Key key = Empty;
        std::uint32_t at = static_cast<std::uint32_t>(-1);
    };
    struct Nothing {};
    [[no_unique_address]] mutable std::conditional_t<Remember, Remembered, Nothing> memo_{};
};

} // namespace oeme::core
