// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/frame.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <span>
#include <vector>

namespace oeme::fuzz {

[[noreturn]] inline void broken(const char* target, const char* what) {
    std::fprintf(stderr, "%s: %s\n", target, what);
    std::abort();
}

class Input {
public:
    explicit Input(std::span<const std::byte> bytes) : bytes_{bytes} {}

    std::uint64_t take(std::size_t n) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < n; ++i) {
            value = (value << 8U)
                    | (at_ < bytes_.size() ? static_cast<std::uint64_t>(bytes_[at_++]) : 0U);
        }
        return value;
    }

    std::span<const std::byte> bytes(std::size_t n) {
        const std::size_t count = std::min(n, bytes_.size() - at_);
        const std::span<const std::byte> out = bytes_.subspan(at_, count);
        at_ += count;
        return out;
    }

    [[nodiscard]] bool done() const noexcept { return at_ >= bytes_.size(); }
    [[nodiscard]] std::size_t left() const noexcept { return bytes_.size() - at_; }

private:
    std::span<const std::byte> bytes_;
    std::size_t at_ = 0;
};

template <class M>
bool round_trip(const char* target, std::span<const std::byte> frame) {
    const std::optional<M> message = wire::as<M>(frame);
    if (!message.has_value()) {
        return false;
    }
    std::array<std::byte, wire::kFrameLength<M>> again{};
    const std::size_t wrote =
        wire::put(again.data(), *message, wire::header_of(frame.data()).flags);
    if (wrote != frame.size() || !std::equal(again.begin(), again.end(), frame.begin())) {
        broken(target, "a frame that decoded does not encode back to its bytes");
    }
    return true;
}

/// The writers of variable-length frames leave the header's flags (bytes 6 and 7) 0.
inline bool same_but_flags(std::span<const std::byte> written, std::span<const std::byte> frame) {
    constexpr std::size_t kFlagsAt = 6;
    if (written.size() != frame.size() || written.size() < sizeof(wire::Header)) {
        return false;
    }
    return std::ranges::equal(written.first(kFlagsAt), frame.first(kFlagsAt))
           && std::ranges::equal(written.subspan(sizeof(wire::Header)),
                                 frame.subspan(sizeof(wire::Header)));
}

template <class... Ms>
void round_trip_any(const char* target, std::span<const std::byte> frame) {
    const int took = (static_cast<int>(round_trip<Ms>(target, frame)) + ... + 0);
    if (took > 1) {
        broken(target, "one frame decoded as two messages");
    }
}

struct Framed {
    std::vector<std::vector<std::byte>> frames;
    bool malformed = false;
};

inline Framed frames_of(std::span<const std::byte> stream) {
    Framed out;
    while (!stream.empty()) {
        const wire::Next next = wire::next_frame(stream);
        if (next.kind == wire::Next::Kind::MALFORMED) {
            out.malformed = true;
            break;
        }
        if (next.kind == wire::Next::Kind::MORE) {
            break;
        }
        out.frames.emplace_back(stream.begin(),
                                stream.begin() + static_cast<std::ptrdiff_t>(next.length));
        stream = stream.subspan(next.length);
    }
    return out;
}

inline void same_in_pieces(const char* target, std::span<const std::byte> stream, Input& cuts) {
    const Framed whole = frames_of(stream);
    std::vector<std::byte> buffer;
    Framed pieces;
    std::size_t fed = 0;
    while (fed < stream.size() && !pieces.malformed) {
        const std::size_t piece = std::min<std::size_t>(stream.size() - fed, 1 + cuts.take(1) % 61);
        buffer.insert(buffer.end(), stream.begin() + static_cast<std::ptrdiff_t>(fed),
                      stream.begin() + static_cast<std::ptrdiff_t>(fed + piece));
        fed += piece;
        std::span<const std::byte> held{buffer};
        std::size_t used = 0;
        for (;;) {
            const wire::Next next = wire::next_frame(held);
            if (next.kind == wire::Next::Kind::MALFORMED) {
                pieces.malformed = true;
                break;
            }
            if (next.kind == wire::Next::Kind::MORE) {
                break;
            }
            pieces.frames.emplace_back(held.begin(),
                                       held.begin() + static_cast<std::ptrdiff_t>(next.length));
            held = held.subspan(next.length);
            used += next.length;
        }
        buffer.erase(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(used));
    }
    if (pieces.frames != whole.frames || pieces.malformed != whole.malformed) {
        broken(target, "a stream cut into pieces framed otherwise than whole");
    }
}

} // namespace oeme::fuzz
