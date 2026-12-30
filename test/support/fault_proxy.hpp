// SPDX-License-Identifier: Apache-2.0

#pragma once

/// It cannot reorder, duplicate or lose packets: TCP hides those as delay.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace oeme::test {

class FaultProxy {
public:
    enum class Way : std::uint8_t { TO_TARGET = 1, TO_CLIENT = 2, BOTH = 3 };
    enum class Cut : std::uint8_t { RESET, CLOSE };

    struct Options {
        /// Small buffers make a stall push back within kilobytes rather than megabytes.
        int socket_buffer = 0;
    };

    FaultProxy(std::string host, std::uint16_t port);
    FaultProxy(std::string host, std::uint16_t port, Options options);
    ~FaultProxy();
    FaultProxy(const FaultProxy&) = delete;
    FaultProxy& operator=(const FaultProxy&) = delete;

    [[nodiscard]] std::uint16_t port() const noexcept;
    void retarget(std::string host, std::uint16_t port);

    void delay(std::chrono::microseconds by, Way way = Way::BOTH);
    void stall(Way way = Way::BOTH);
    void drip(std::size_t bytes, std::chrono::microseconds every, Way way = Way::BOTH);
    void black_hole(Way way);
    void resume(Way way = Way::BOTH);

    void cut(Cut how = Cut::RESET);
    void cut_after(std::uint64_t bytes, Way way, Cut how = Cut::RESET);
    void half_close(Way way);
    void refuse(bool on);

    [[nodiscard]] std::size_t accepted() const noexcept;
    [[nodiscard]] std::size_t open_connections() const noexcept;
    [[nodiscard]] std::uint64_t forwarded(Way way) const noexcept;
    [[nodiscard]] std::uint64_t dropped(Way way) const noexcept;

    [[nodiscard]] bool await_accepted(std::size_t count, std::chrono::milliseconds wait) const;
    [[nodiscard]] bool await_open(std::size_t count, std::chrono::milliseconds wait) const;
    [[nodiscard]] bool await_forwarded(Way way,
                                       std::uint64_t bytes,
                                       std::chrono::milliseconds wait) const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace oeme::test
