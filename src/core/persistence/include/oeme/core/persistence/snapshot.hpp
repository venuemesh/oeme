// SPDX-License-Identifier: Apache-2.0

#pragma once

// Snapshot layout: big-endian integers; a map is an `int32` count then that many entries.

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/order.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/model/position_record.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/model/user_profile.hpp"

#include <cstdint>
#include <string_view>

namespace oeme::core {

inline constexpr std::int32_t kSnapshotFormatVersion = 1;
inline constexpr std::int32_t kOldestSnapshotFormatVersion = 1;

inline constexpr std::int32_t kSnapshotMagic = 0x45435331; // "ECS1"

void write_snapshot(BytesWriter& out, const SymbolPositionRecord& position);
[[nodiscard]] bool read_snapshot(BytesReader& in, SymbolPositionRecord& position);

void write_snapshot(BytesWriter& out, const CoreSymbolSpecification& spec);
[[nodiscard]] bool read_snapshot(BytesReader& in,
                                 CoreSymbolSpecification& spec,
                                 std::int32_t version = kSnapshotFormatVersion);

void write_snapshot(BytesWriter& out, const Order& order);
[[nodiscard]] bool read_snapshot(BytesReader& in, Order& order);

void write_snapshot(BytesWriter& out, const UserProfile& profile);
[[nodiscard]] bool read_snapshot(BytesReader& in, UserProfile& profile);

/// Orders go out in matching order, so restoring by plain insertion keeps FIFO priority.
void write_snapshot(BytesWriter& out, const OrderBook& book);

/// The written specification is checked, not applied.
[[nodiscard]] bool read_snapshot(BytesReader& in,
                                 OrderBook& book,
                                 std::int32_t version = kSnapshotFormatVersion);

[[nodiscard]] bool read_book_orders(BytesReader& in,
                                    OrderBook& book,
                                    std::int32_t version = kSnapshotFormatVersion);

enum class SnapshotModule : std::int8_t {
    RISK_ENGINE = 0,
    MATCHING_ENGINE = 1,
    /// Instance 0: each session's highest client number; instance 1: recent outcomes.
    SESSIONS = 2,
    /// Written last, so a snapshot without one is incomplete.
    DESCRIPTOR = 3,
};

[[nodiscard]] constexpr std::string_view file_tag(SnapshotModule module) noexcept {
    switch (module) {
    case SnapshotModule::RISK_ENGINE:
        return "RE";
    case SnapshotModule::MATCHING_ENGINE:
        return "ME";
    case SnapshotModule::SESSIONS:
        return "CS";
    case SnapshotModule::DESCRIPTOR:
        return "SD";
    }
    return "ME";
}

/// Follows the magic word in every module snapshot.
struct SnapshotHeader {
    std::int32_t version = kSnapshotFormatVersion;
    SnapshotModule module = SnapshotModule::RISK_ENGINE;
    std::int32_t shard_id = 0;
    std::int32_t shard_mask = 0;

    friend bool operator==(const SnapshotHeader&, const SnapshotHeader&) = default;
};

void write_snapshot(BytesWriter& out, const SnapshotHeader& header);

[[nodiscard]] bool read_snapshot(BytesReader& in, SnapshotHeader& header);

} // namespace oeme::core
