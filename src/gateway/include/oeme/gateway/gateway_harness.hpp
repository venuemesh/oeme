// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/gateway/gateway.hpp"

#include "oeme/core/model/order_command.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <span>
#include <vector>

namespace oeme::gateway {

/// Single-threaded; not for use beside a started gateway.
class GatewayHarness {
public:
    explicit GatewayHarness(GatewayConfig config, std::uint64_t epoch = 1);
    ~GatewayHarness();
    GatewayHarness(const GatewayHarness&) = delete;
    GatewayHarness& operator=(const GatewayHarness&) = delete;

    /// `peer` is IPv4 in network order.
    int connect(std::uint32_t peer = 0x0100'007FU);
    void send(int connection, std::span<const std::byte> bytes);
    void socket_room(int connection, std::size_t bytes);
    void hang_up(int connection);
    void turn();
    void advance(std::int64_t ns);

    [[nodiscard]] std::vector<std::byte> received(int connection);
    [[nodiscard]] bool closed(int connection) const;
    [[nodiscard]] std::size_t unread(int connection) const;
    [[nodiscard]] bool held(int connection) const;

    [[nodiscard]] const std::deque<core::OrderCommand>& submitted() const;
    void answer(std::size_t count,
                const std::function<void(core::OrderCommand&)>& decide = nullptr);
    void set_ring(std::int64_t slots);
    void set_refusing(bool refusing);
    [[nodiscard]] std::size_t waiting() const;

    [[nodiscard]] Gateway& gateway() noexcept;
    [[nodiscard]] GatewayCounters counters() const;

private:
    struct State;
    std::unique_ptr<State> state_;
};

} // namespace oeme::gateway
