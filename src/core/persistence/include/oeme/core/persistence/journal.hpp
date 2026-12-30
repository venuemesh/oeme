// SPDX-License-Identifier: Apache-2.0

#pragma once

// Frame: "ECJ"+version | payload length | payload CRC-32 | CRC-32 of the first 12 bytes, then
// records or one compressed block; the header CRC tells a torn tail (dropped) from damage.

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/common/compression.hpp"
#include "oeme/core/common/crc32.hpp"
#include "oeme/core/model/order_command.hpp"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

struct CoreCommand;

/// No command uses this code, so the first byte tells a compressed block from a record.
inline constexpr std::int8_t kCompressedBlockMarker = -1;

/// Bounds both block lengths so a corrupt length cannot force a huge allocation.
inline constexpr std::size_t kMaxBlockBytes = 1'000'000;

/// The marker and the two lengths in front of a compressed block.
inline constexpr std::size_t kBlockHeaderBytes = 9;

/// "ECJ" in the top three bytes; the low byte is the version.
inline constexpr std::uint32_t kJournalMagic = 0x4543'4A00U;
inline constexpr std::uint32_t kJournalVersion = 1;
inline constexpr std::uint32_t kOldestJournalVersion = 1;
inline constexpr std::size_t kFrameHeaderBytes = 16;

/// A sanity bound, not a format limit: the header's checksum is what makes a length trustworthy.
inline constexpr std::size_t kMaxFrameBytes = std::size_t{1} << 28;

enum class JournalEnd {
    CLEAN,
    TORN_TAIL,
    CORRUPT,
    WRONG_VERSION,
};

[[nodiscard]] bool is_journaled(OrderCommandType type) noexcept;

/// Rides in `stop_price`, which only a placement uses, so no command struct grows for it.
[[nodiscard]] constexpr std::uint32_t command_operator(const OrderCommand& cmd) noexcept {
    if (cmd.command == OrderCommandType::PLACE_ORDER || cmd.stop_price <= 0
        || cmd.stop_price > std::int64_t{0xFFFF'FFFF}) {
        return 0;
    }
    return static_cast<std::uint32_t>(cmd.stop_price);
}
constexpr void set_command_operator(OrderCommand& cmd, std::uint32_t id) noexcept {
    if (cmd.command != OrderCommandType::PLACE_ORDER) {
        cmd.stop_price = static_cast<std::int64_t>(id);
    }
}

void write_journal_record(BytesWriter& out, const OrderCommand& cmd, std::int64_t sequence);
void write_journal_record(BytesWriter& out,
                          const CoreCommand& cmd,
                          std::int64_t sequence,
                          std::int64_t group);

/// `cmd` gets the input fields only: replay recomputes the results.
[[nodiscard]] bool read_journal_record(BytesReader& in,
                                       OrderCommand& cmd,
                                       std::int64_t& sequence,
                                       std::uint32_t version = kJournalVersion);

/// Big-endian writer whose room is checked once per record by `ensure`, not per field.
class RecordBuffer {
public:
    void reserve(std::size_t capacity) {
        if (capacity <= capacity_) {
            return;
        }
        auto grown = std::make_unique_for_overwrite<std::byte[]>(capacity);
        if (size_ > 0) {
            std::memcpy(grown.get(), data_.get(), size_);
        }
        data_ = std::move(grown);
        capacity_ = capacity;
    }

    void ensure(std::size_t bytes) {
        if (capacity_ - size_ < bytes) {
            reserve(std::max(capacity_ * 2, size_ + bytes));
        }
    }

    void write_i8(std::int8_t value) noexcept { data_[size_++] = static_cast<std::byte>(value); }
    void write_i32(std::int32_t value) noexcept { put(static_cast<std::uint32_t>(value)); }
    void write_i64(std::int64_t value) noexcept { put(static_cast<std::uint64_t>(value)); }

    [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return {data_.get(), size_}; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    void clear() noexcept { size_ = 0; }

private:
    template <typename Bits>
    void put(Bits bits) noexcept {
        if constexpr (std::endian::native == std::endian::little) {
            bits = std::byteswap(bits);
        }
        std::memcpy(data_.get() + size_, &bits, sizeof bits);
        size_ += sizeof bits;
    }

    std::unique_ptr<std::byte[]> data_;
    std::size_t size_ = 0;
    std::size_t capacity_ = 0;
};

class BlockSealer {
public:
    explicit BlockSealer(std::size_t compress_threshold = 2048) : threshold_{compress_threshold} {}

    [[nodiscard]] static std::size_t frame_capacity(std::size_t records) noexcept;

    /// `out` holds at least `frame_capacity` bytes.
    [[nodiscard]] std::size_t seal(std::span<const std::byte> records,
                                   std::byte* out,
                                   std::size_t capacity) noexcept;

private:
    std::size_t threshold_;
    FastCompressor compressor_;
};

class JournalWriter {
public:
    struct Config {
        std::size_t buffer_size = 256 * 1024;

        std::size_t compress_threshold = 2048;
    };

    // Delegating, not defaulted, so the default writer also reserves its buffers.
    JournalWriter() : JournalWriter(Config{}) {}
    explicit JournalWriter(Config config) : config_{config}, sealer_{config.compress_threshold} {
        pending_.reserve(config_.buffer_size);
        reserve_block(config_.buffer_size);
    }

    static constexpr std::size_t kMaxRecordBytes = 256;

    void append(const OrderCommand& cmd, std::int64_t sequence);
    void append(const CoreCommand& cmd, std::int64_t sequence, std::int64_t group);

    [[nodiscard]] std::span<const std::byte> take_block();

    [[nodiscard]] std::size_t max_block_bytes() const noexcept { return block_capacity_; }

    /// Borrowed until `discard_records` or `append`.
    [[nodiscard]] std::span<const std::byte> records() const noexcept { return pending_.bytes(); }
    void discard_records() noexcept { pending_.clear(); }
    [[nodiscard]] std::size_t compress_threshold() const noexcept {
        return config_.compress_threshold;
    }
    [[nodiscard]] std::size_t buffer_size() const noexcept { return config_.buffer_size; }

    [[nodiscard]] bool empty() const noexcept { return pending_.size() == 0; }
    [[nodiscard]] std::size_t pending_bytes() const noexcept { return pending_.size(); }

    [[nodiscard]] bool should_flush() const noexcept;

private:
    Config config_;

    RecordBuffer pending_;

    std::unique_ptr<std::byte[]> block_;
    std::size_t block_capacity_ = 0;
    std::size_t block_size_ = 0;

    BlockSealer sealer_;

    void reserve_block(std::size_t records);
};

template <typename Fn>
[[nodiscard]] bool read_journal_records(std::span<const std::byte> data,
                                        Fn&& on_record,
                                        std::uint32_t version = kJournalVersion) {
    BytesReader in{data};

    while (!in.exhausted()) {
        const std::optional<std::int8_t> marker = in.peek_i8();
        if (!marker.has_value()) {
            return false;
        }

        if (*marker != kCompressedBlockMarker) {
            OrderCommand cmd{};
            std::int64_t sequence = 0;
            if (!read_journal_record(in, cmd, sequence, version)) {
                return false;
            }
            on_record(cmd, sequence);
            continue;
        }

        static_cast<void>(in.read_i8());
        const std::optional<std::int32_t> compressed_length = in.read_i32();
        const std::optional<std::int32_t> original_length = in.read_i32();
        if (!compressed_length.has_value() || !original_length.has_value()) {
            return false;
        }
        if (*compressed_length < 0 || *original_length < 0
            || static_cast<std::size_t>(*compressed_length) > kMaxBlockBytes
            || static_cast<std::size_t>(*original_length) > kMaxBlockBytes
            || static_cast<std::size_t>(*compressed_length) > in.remaining()) {
            return false;
        }

        const std::span<const std::byte> body =
            in.rest().first(static_cast<std::size_t>(*compressed_length));
        const std::optional<std::vector<std::byte>> plain =
            decompress_block(body, static_cast<std::size_t>(*original_length));
        if (!plain.has_value() || !in.skip(static_cast<std::size_t>(*compressed_length))) {
            return false;
        }

        BytesReader inner{*plain};
        while (!inner.exhausted()) {
            // A block inside a block is corruption; allowing it would permit unbounded recursion.
            const std::optional<std::int8_t> inner_marker = inner.peek_i8();
            if (!inner_marker.has_value() || *inner_marker == kCompressedBlockMarker) {
                return false;
            }
            OrderCommand cmd{};
            std::int64_t sequence = 0;
            if (!read_journal_record(inner, cmd, sequence, version)) {
                return false;
            }
            on_record(cmd, sequence);
        }
    }

    return true;
}

/// A frame's records are delivered only after its checksum holds.
template <typename Fn>
[[nodiscard]] JournalEnd read_journal(std::span<const std::byte> data,
                                      Fn&& on_record,
                                      std::size_t* stopped_at = nullptr) {
    BytesReader in{data};
    std::size_t frame_at = 0;
    const auto stop = [&](JournalEnd end) {
        if (stopped_at != nullptr) {
            *stopped_at = frame_at;
        }
        return end;
    };

    while (!in.exhausted()) {
        const std::span<const std::byte> frame = in.rest();
        frame_at = data.size() - frame.size();
        if (frame.size() < kFrameHeaderBytes) {
            return stop(JournalEnd::TORN_TAIL);
        }

        const auto tag = static_cast<std::uint32_t>(*in.read_i32());
        const std::int32_t length = *in.read_i32();
        const auto payload_crc = static_cast<std::uint32_t>(*in.read_i32());
        const auto header_crc = static_cast<std::uint32_t>(*in.read_i32());

        if (crc32(frame.first(kFrameHeaderBytes - 4)) != header_crc) {
            // Only zeros to the end is space a crash left unwritten; anything else is damage.
            for (const std::byte byte : frame) {
                if (byte != std::byte{0}) {
                    return stop(JournalEnd::CORRUPT);
                }
            }
            return stop(JournalEnd::TORN_TAIL);
        }
        if ((tag & 0xFFFF'FF00U) != kJournalMagic) {
            return stop(JournalEnd::CORRUPT);
        }
        const std::uint32_t version = tag & 0xFFU;
        if (version < kOldestJournalVersion || version > kJournalVersion) {
            return stop(JournalEnd::WRONG_VERSION);
        }
        if (length <= 0 || static_cast<std::size_t>(length) > kMaxFrameBytes) {
            return stop(JournalEnd::CORRUPT);
        }

        const auto size = static_cast<std::size_t>(length);
        if (size > in.remaining()) {
            return stop(JournalEnd::TORN_TAIL);
        }

        const std::span<const std::byte> payload = in.rest().first(size);
        const bool last = size == in.remaining();
        if (crc32(payload) != payload_crc) {
            // A bad last frame is a crash after the file grew but before its data landed;
            // anywhere else acknowledged frames follow, so it is damage.
            return stop(last ? JournalEnd::TORN_TAIL : JournalEnd::CORRUPT);
        }

        static_cast<void>(in.skip(size));
        if (!read_journal_records(payload, on_record, version)) {
            return stop(JournalEnd::CORRUPT);
        }
    }

    frame_at = data.size();
    return stop(JournalEnd::CLEAN);
}

} // namespace oeme::core
