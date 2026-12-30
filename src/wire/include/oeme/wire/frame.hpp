// SPDX-License-Identifier: Apache-2.0
#pragma once

/// Frame: u32 length (header included), u16 type, u16 flags, then the type's struct copied.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <type_traits>

namespace oeme::wire {

static_assert(std::endian::native == std::endian::little,
              "the frames are little-endian, and a body is copied as its struct");

inline constexpr std::uint16_t kVersion = 1;

/// Each session is answered in its client's version; capabilities need no version bump.
inline constexpr std::uint16_t kOldestVersion = 1;
static_assert(kOldestVersion <= kVersion);

inline constexpr std::size_t kMaxFrame = 64 * 1024;

/// Flag bit 0: a message sent again, after a RESEND or a login.
inline constexpr std::uint16_t kSentAgain = 1;

/// Flag bit 1: a feed batch continues in the next frame, which carries the same numbers.
inline constexpr std::uint16_t kMore = 2;

struct Header {
    std::uint32_t length = 0; ///< includes the header
    std::uint16_t type = 0;
    std::uint16_t flags = 0;
};
static_assert(sizeof(Header) == 8);

template <class M>
inline constexpr std::size_t kBodySize = std::is_empty_v<M> ? 0 : sizeof(M);

template <class M>
inline constexpr std::uint32_t kFrameLength =
    static_cast<std::uint32_t>(sizeof(Header) + kBodySize<M>);

template <class M>
std::size_t put(std::byte* out, const M& message, std::uint16_t flags = 0) noexcept {
    static_assert(std::is_trivially_copyable_v<M>);
    const Header header{
        .length = kFrameLength<M>, .type = static_cast<std::uint16_t>(M::kType), .flags = flags};
    std::memcpy(out, &header, sizeof(header));
    if constexpr (!std::is_empty_v<M>) {
        std::memcpy(out + sizeof(header), &message, sizeof(M));
    }
    return kFrameLength<M>;
}

[[nodiscard]] inline Header header_of(const std::byte* frame) noexcept {
    Header header;
    std::memcpy(&header, frame, sizeof(header));
    return header;
}

template <class M>
[[nodiscard]] M body_of(const std::byte* frame) noexcept {
    static_assert(std::is_trivially_copyable_v<M>);
    M message{};
    if constexpr (!std::is_empty_v<M>) {
        std::memcpy(&message, frame + sizeof(Header), sizeof(M));
    }
    return message;
}

struct Next {
    enum class Kind : std::uint8_t {
        FRAME,
        MORE,
        MALFORMED,
    };
    Kind kind = Kind::MORE;
    std::uint32_t length = 0;
};

/// A length below a header's or above `kMaxFrame` is malformed: nothing after it can be framed.
[[nodiscard]] inline Next next_frame(std::span<const std::byte> bytes) noexcept {
    if (bytes.size() < sizeof(Header)) {
        return {};
    }
    const Header header = header_of(bytes.data());
    if (header.length < sizeof(Header) || header.length > kMaxFrame) {
        return {.kind = Next::Kind::MALFORMED, .length = header.length};
    }
    if (bytes.size() < header.length) {
        return {.kind = Next::Kind::MORE, .length = header.length};
    }
    return {.kind = Next::Kind::FRAME, .length = header.length};
}

template <class M>
[[nodiscard]] std::optional<M> as(std::span<const std::byte> frame) noexcept {
    if (frame.size() != kFrameLength<M>) {
        return std::nullopt;
    }
    const Header header = header_of(frame.data());
    if (header.type != static_cast<std::uint16_t>(M::kType) || header.length != kFrameLength<M>) {
        return std::nullopt;
    }
    return body_of<M>(frame.data());
}

} // namespace oeme::wire
