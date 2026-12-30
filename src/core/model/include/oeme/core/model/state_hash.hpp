// SPDX-License-Identifier: Apache-2.0

#pragma once

// Records and book sides hash order-dependently, maps order-independently.

#include "oeme/core/model/enums.hpp"

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <ranges>
#include <type_traits>

namespace oeme::core {

using StateHash = std::uint64_t;

/// splitmix64 finaliser.
[[nodiscard]] constexpr StateHash mix(StateHash z) noexcept {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27U)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31U);
}

/// Sign-extends, so a value hashes the same at any width.
template <typename T>
[[nodiscard]] constexpr StateHash hash_word(T value) noexcept {
    if constexpr (std::is_enum_v<T>) {
        return hash_word(to_code(value));
    } else if constexpr (std::is_same_v<T, bool>) {
        return value ? 1ULL : 0ULL;
    } else {
        static_assert(std::is_integral_v<T>, "only integral and enumeration fields are hashable");
        return static_cast<StateHash>(static_cast<std::int64_t>(value));
    }
}

class OrderedHash {
public:
    constexpr OrderedHash& add(StateHash item) noexcept {
        acc_ = mix(acc_ ^ mix(item));
        return *this;
    }

    template <typename T>
        requires(std::is_integral_v<T> || std::is_enum_v<T>)
    constexpr OrderedHash& field(T value) noexcept {
        return add(hash_word(value));
    }

    [[nodiscard]] constexpr StateHash finish() const noexcept { return acc_; }

private:
    StateHash acc_ = 0;
};

class UnorderedHash {
public:
    constexpr UnorderedHash& add(StateHash entry) noexcept {
        acc_ += mix(entry); // commutative
        ++count_;
        return *this;
    }

    template <typename K>
        requires(std::is_integral_v<K> || std::is_enum_v<K>)
    constexpr UnorderedHash& entry(K key, StateHash value_hash) noexcept {
        return add(OrderedHash{}.field(key).add(value_hash).finish());
    }

    [[nodiscard]] constexpr StateHash finish() const noexcept {
        return mix(acc_ ^ mix(static_cast<StateHash>(count_)));
    }

private:
    StateHash acc_ = 0;
    std::size_t count_ = 0;
};

template <typename T>
concept StateHashable = requires(const T& value) {
    { value.state_hash() } -> std::same_as<StateHash>;
};

template <typename... Fields>
    requires((std::is_integral_v<Fields> || std::is_enum_v<Fields>) && ...)
[[nodiscard]] constexpr StateHash hash_fields(Fields... fields) noexcept {
    OrderedHash hasher;
    (hasher.field(fields), ...);
    return hasher.finish();
}

template <std::ranges::input_range R>
    requires StateHashable<std::ranges::range_value_t<R>>
[[nodiscard]] constexpr StateHash hash_stream(R&& items) noexcept {
    OrderedHash hasher;
    for (const auto& item : items) {
        hasher.add(item.state_hash());
    }
    return hasher.finish();
}

template <std::ranges::input_range R>
    requires std::same_as<std::ranges::range_value_t<R>, StateHash>
[[nodiscard]] constexpr StateHash hash_stream_of(R&& hashes) noexcept {
    OrderedHash hasher;
    for (const StateHash h : hashes) {
        hasher.add(h);
    }
    return hasher.finish();
}

} // namespace oeme::core
