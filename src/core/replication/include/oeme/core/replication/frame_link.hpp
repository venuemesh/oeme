// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/replication/replication.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>

namespace oeme::core {

/// Frames may be lost, repeated or reordered; not thread-safe.
class FramePort {
public:
    virtual ~FramePort();

    [[nodiscard]] virtual std::size_t frame_bytes() const noexcept = 0;

    [[nodiscard]] virtual bool send(std::span<const std::byte> frame) = 0;

    virtual void flush() = 0;

    [[nodiscard]] virtual std::span<const std::byte> next() = 0;
};

struct FrameFaults {
    double drop = 0.0;
    double repeat = 0.0;
    double reorder = 0.0;
    std::uint64_t seed = 1;
};

[[nodiscard]] std::pair<std::unique_ptr<FramePort>, std::unique_ptr<FramePort>> memory_frame_ports(
    FrameFaults faults = {},
    std::size_t frame_bytes = 1500);

/// Reliable ordered streams over one `FramePort` (go-back-N); closing drops unacknowledged bytes.
class FrameHub {
public:
    struct Config {
        std::size_t segment_bytes = 1024;
        std::size_t send_bytes = std::size_t{4} << 20;
        std::size_t receive_bytes = std::size_t{4} << 20;
        /// The retransmission timeout follows the round trip (RFC 6298) within these bounds.
        std::chrono::microseconds retransmit_after{1'000};
        std::chrono::milliseconds retransmit_most{200};
        std::size_t burst_segments = 64;
        std::chrono::milliseconds syn_every{10};
    };

    struct Counters {
        std::uint64_t frames_sent = 0;
        std::uint64_t frames_received = 0;
        std::uint64_t bytes_sent = 0;
        std::uint64_t segments_resent = 0;
        std::uint64_t go_backs = 0;
        std::uint64_t bare_acks = 0;
        std::uint64_t refused = 0;
        std::uint64_t resets_sent = 0;
        std::uint64_t resets_received = 0;
        std::uint64_t foreign = 0;
    };

    explicit FrameHub(std::unique_ptr<FramePort> port, Config config);
    explicit FrameHub(std::unique_ptr<FramePort> port);
    ~FrameHub();
    FrameHub(const FrameHub&) = delete;
    FrameHub& operator=(const FrameHub&) = delete;

    [[nodiscard]] std::unique_ptr<ReplicationEndpoint> listen();

    [[nodiscard]] std::unique_ptr<ReplicationLink> connect(std::chrono::milliseconds timeout);

    [[nodiscard]] Counters counters() const;

    struct State;

private:
    std::shared_ptr<State> state_;
};

} // namespace oeme::core
