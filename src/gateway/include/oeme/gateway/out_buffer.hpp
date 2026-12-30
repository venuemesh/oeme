// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstring>
#include <span>
#include <vector>

namespace oeme::gateway {

/// The sent front is compacted at half the buffer, so memory stays under twice the unsent bytes.
class OutBuffer {
public:
    /// Below this, compacting would cost more than it frees.
    static constexpr std::size_t kCompactBytes = 64 * 1024;
    static constexpr std::size_t kKeepBytes = 1024 * 1024;

    void append(const void* bytes, std::size_t n) {
        const auto* first = static_cast<const std::byte*>(bytes);
        bytes_.insert(bytes_.end(), first, first + n);
    }

    [[nodiscard]] std::span<const std::byte> unsent() const noexcept {
        return std::span<const std::byte>{bytes_}.subspan(sent_);
    }
    [[nodiscard]] std::size_t unsent_bytes() const noexcept { return bytes_.size() - sent_; }
    [[nodiscard]] bool empty() const noexcept { return sent_ == bytes_.size(); }
    [[nodiscard]] std::size_t held_bytes() const noexcept { return bytes_.capacity(); }

    void sent(std::size_t n) noexcept {
        sent_ += n;
        if (sent_ == bytes_.size()) {
            if (bytes_.capacity() > kKeepBytes) {
                std::vector<std::byte>{}.swap(bytes_);
            } else {
                bytes_.clear();
            }
            sent_ = 0;
        } else if (sent_ >= kCompactBytes && sent_ * 2 >= bytes_.size()) {
            const std::size_t rest = bytes_.size() - sent_;
            std::memmove(bytes_.data(), bytes_.data() + sent_, rest);
            bytes_.resize(rest);
            sent_ = 0;
        }
    }

private:
    std::vector<std::byte> bytes_;
    std::size_t sent_ = 0;
};

} // namespace oeme::gateway
