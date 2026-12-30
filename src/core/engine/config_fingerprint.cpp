// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/config_fingerprint.hpp"

#include "oeme/core/engine/exchange_core.hpp"

#include <type_traits>

namespace oeme::core {

namespace {

// Fed least significant byte first, so the hash does not depend on host byte order.
class Fnv1a {
public:
    template <typename T>
    void add(T value) noexcept {
        auto bits = static_cast<std::uint64_t>(value);
        for (std::size_t i = 0; i < sizeof(T); ++i) {
            hash_ = (hash_ ^ (bits & 0xFFU)) * kPrime;
            bits >>= 8U;
        }
    }

    template <typename E>
        requires std::is_enum_v<E>
    void add_enum(E value) noexcept {
        add(static_cast<std::underlying_type_t<E>>(value));
    }

    [[nodiscard]] std::uint64_t hash() const noexcept { return hash_; }

private:
    static constexpr std::uint64_t kOffset = 0xCBF29CE484222325ULL;
    static constexpr std::uint64_t kPrime = 0x100000001B3ULL;
    std::uint64_t hash_ = kOffset;
};

} // namespace

std::uint64_t config_fingerprint(const ExchangeCoreConfig& config) noexcept {
    Fnv1a hash;
    hash.add(kConfigFingerprintSchema);
    hash.add(static_cast<std::uint8_t>(config.risk.risk_processing_enabled));
    hash.add(static_cast<std::uint8_t>(config.risk.margin_trading_enabled));
    hash.add(static_cast<std::uint8_t>(config.matching.risk_processing_enabled));
    hash.add(static_cast<std::uint8_t>(config.matching.margin_trading_enabled));
    hash.add_enum(config.matching.self_trade_prevention);
    hash.add_enum(config.matching.size_increase);
    hash.add(static_cast<std::uint8_t>(config.matching.send_l2_for_every_command));
    hash.add(config.matching.l2_refresh_depth);
    return hash.hash();
}

} // namespace oeme::core
