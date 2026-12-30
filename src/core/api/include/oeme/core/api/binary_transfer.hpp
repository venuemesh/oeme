// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

namespace oeme::core {

inline constexpr std::size_t kWordsPerFrame = 5;

using FrameWords = std::array<std::int64_t, kWordsPerFrame>;

// Big-endian 64-bit words: int32 length in word 0's high half, LZ4-HC body, zero-padded.
[[nodiscard]] std::vector<std::int64_t> pack_payload(std::span<const std::byte> payload);

// A structural check, not a checksum: an altered body may still decode to the right length.
[[nodiscard]] std::optional<std::vector<std::byte>> unpack_payload(
    std::span<const std::int64_t> words);

[[nodiscard]] std::int64_t expected_bytes(std::int64_t word0) noexcept;

class BinaryTransferAssembler {
public:
    enum class Transfers : std::uint8_t {
        MANY,
        /// One sender, so a new transfer drops an abandoned one instead of keeping it for good.
        ONE,
    };

    explicit BinaryTransferAssembler(Transfers transfers = Transfers::MANY) noexcept
        : transfers_{transfers} {}

    [[nodiscard]] std::optional<std::vector<std::byte>> accept(std::int32_t transfer_id,
                                                               const FrameWords& words,
                                                               bool last);

    [[nodiscard]] std::size_t in_flight() const noexcept { return incoming_.size(); }

    void reset() { incoming_.clear(); }

    [[nodiscard]] StateHash state_hash() const;

    void write_snapshot(BytesWriter& out) const;
    [[nodiscard]] bool read_snapshot(BytesReader& in);

private:
    std::unordered_map<std::int32_t, std::vector<std::int64_t>> incoming_;
    Transfers transfers_ = Transfers::MANY;
};

struct BinaryFrame {
    FrameWords words{};
    bool last = false;
};

[[nodiscard]] std::vector<BinaryFrame> split_into_frames(std::span<const std::int64_t> words);

} // namespace oeme::core
