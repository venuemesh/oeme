// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_transfer.hpp"

#include <algorithm>

#include "oeme/core/common/compression.hpp"

#include <limits>

#include "oeme/core/model/state_hash.hpp"

#include <cstring>

namespace oeme::core {
namespace {

constexpr std::size_t kBytesPerFrame = kWordsPerFrame * 8;

} // namespace

std::vector<std::int64_t> pack_payload(std::span<const std::byte> payload) {
    std::vector<std::byte> body;
    if (!payload.empty()) {
        body = compress_block(payload, CompressionLevel::HIGH);
        if (body.empty()) {
            // The layout has no uncompressed form to fall back to.
            return {};
        }
    }
    if (payload.size() > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max())) {
        return {};
    }

    BytesWriter writer;
    writer.write_i32(static_cast<std::int32_t>(payload.size()));
    writer.write_bytes(body);
    writer.pad_to(kBytesPerFrame);

    const std::vector<std::byte>& bytes = writer.bytes();
    std::vector<std::int64_t> words;
    words.reserve(bytes.size() / 8);

    BytesReader reader{bytes};
    while (!reader.exhausted()) {
        const std::optional<std::int64_t> word = reader.read_i64();
        if (!word.has_value()) {
            break;
        }
        words.push_back(*word);
    }
    return words;
}

std::int64_t expected_bytes(std::int64_t word0) noexcept {
    // 31 bits, so a hostile transfer cannot claim a negative size.
    return (word0 >> 32) & 0x7FFF'FFFF;
}

std::optional<std::vector<std::byte>> unpack_payload(std::span<const std::int64_t> words) {
    if (words.empty()) {
        return std::nullopt;
    }

    BytesWriter writer;
    for (const std::int64_t word : words) {
        writer.write_i64(word);
    }
    const std::vector<std::byte>& bytes = writer.bytes();

    BytesReader reader{bytes};
    const std::optional<std::int32_t> length = reader.read_i32();
    if (!length.has_value() || *length < 0) {
        return std::nullopt;
    }

    const auto wanted = static_cast<std::size_t>(*length);
    if (wanted == 0) {
        return std::vector<std::byte>{};
    }
    if (reader.remaining() == 0) {
        return std::nullopt;
    }

    // The tail is padding, so the compressed length is unknown: decode up to the original length.
    return decompress_block_prefix(reader.rest(), wanted);
}

std::vector<BinaryFrame> split_into_frames(std::span<const std::int64_t> words) {
    std::vector<BinaryFrame> frames;
    frames.reserve((words.size() + kWordsPerFrame - 1) / kWordsPerFrame);

    for (std::size_t offset = 0; offset < words.size(); offset += kWordsPerFrame) {
        BinaryFrame frame;
        for (std::size_t i = 0; i < kWordsPerFrame; ++i) {
            const std::size_t index = offset + i;
            frame.words[i] = index < words.size() ? words[index] : 0;
        }
        frame.last = offset + kWordsPerFrame >= words.size();
        frames.push_back(frame);
    }
    return frames;
}

std::optional<std::vector<std::byte>> BinaryTransferAssembler::accept(std::int32_t transfer_id,
                                                                      const FrameWords& words,
                                                                      bool last) {
    if (transfers_ == Transfers::ONE && !incoming_.contains(transfer_id)) {
        incoming_.clear();
    }
    std::vector<std::int64_t>& record = incoming_[transfer_id];
    if (record.empty()) {
        const std::int64_t claimed = expected_bytes(words[0]);
        constexpr auto bytes_per_frame = static_cast<std::int64_t>(kBytesPerFrame);
        const std::int64_t frames = (claimed + 4 + bytes_per_frame - 1) / bytes_per_frame;
        // Capped: the length is only the sender's claim.
        constexpr std::int64_t kMaxReservedFrames = 16'384;
        record.reserve(
            static_cast<std::size_t>(std::clamp<std::int64_t>(frames, 0, kMaxReservedFrames))
            * kWordsPerFrame);
    }

    record.insert(record.end(), words.begin(), words.end());

    if (!last) {
        return std::nullopt;
    }

    std::optional<std::vector<std::byte>> payload = unpack_payload(record);
    incoming_.erase(transfer_id);
    return payload;
}

StateHash BinaryTransferAssembler::state_hash() const {
    UnorderedHash hasher;
    for (const auto& [transfer_id, words] : incoming_) {
        OrderedHash content;
        for (const std::int64_t word : words) {
            content.field(word);
        }
        hasher.entry(transfer_id, content.finish());
    }
    return hasher.finish();
}

void BinaryTransferAssembler::write_snapshot(BytesWriter& out) const {
    out.write_i32(static_cast<std::int32_t>(incoming_.size()));
    for (const auto* entry : in_key_order(incoming_)) {
        const auto& [transfer_id, words] = *entry;
        out.write_i32(transfer_id);
        out.write_i32(static_cast<std::int32_t>(words.size()));
        for (const std::int64_t word : words) {
            out.write_i64(word);
        }
    }
}

bool BinaryTransferAssembler::read_snapshot(BytesReader& in) {
    incoming_.clear();

    const std::optional<std::int32_t> transfers = in.read_i32();
    if (!transfers.has_value() || *transfers < 0
        || static_cast<std::size_t>(*transfers) * 8U > in.remaining()) {
        return false;
    }

    for (std::int32_t t = 0; t < *transfers; ++t) {
        const std::optional<std::int32_t> transfer_id = in.read_i32();
        const std::optional<std::int32_t> length = in.read_i32();
        if (!transfer_id.has_value() || !length.has_value() || *length < 0
            || static_cast<std::size_t>(*length) * 8U > in.remaining()) {
            return false;
        }
        std::vector<std::int64_t> words;
        words.reserve(static_cast<std::size_t>(*length));
        for (std::int32_t i = 0; i < *length; ++i) {
            const std::optional<std::int64_t> word = in.read_i64();
            if (!word.has_value()) {
                return false;
            }
            words.push_back(*word);
        }
        incoming_.emplace(*transfer_id, std::move(words));
    }
    return true;
}

} // namespace oeme::core
