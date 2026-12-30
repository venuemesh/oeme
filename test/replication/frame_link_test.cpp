// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <random>
#include <span>
#include <stdexcept>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

std::vector<std::byte> pattern(std::size_t size, std::uint64_t seed) {
    std::vector<std::byte> bytes(size);
    std::mt19937_64 random{seed};
    for (auto& b : bytes) {
        b = static_cast<std::byte>(random());
    }
    return bytes;
}

bool pour(ReplicationLink& link, std::span<const std::byte> data, std::uint64_t seed) {
    std::mt19937_64 random{seed};
    while (!data.empty()) {
        const std::size_t n = std::min<std::size_t>(data.size(), 1 + random() % 70'000);
        if (!link.send(data.first(n))) {
            return false;
        }
        data = data.subspan(n);
    }
    return true;
}

std::vector<std::byte> drink(ReplicationLink& link,
                             std::size_t size,
                             std::chrono::milliseconds limit = 20s) {
    std::vector<std::byte> got;
    std::vector<std::byte> buffer(64 << 10);
    const auto until = Clock::now() + limit;
    while (got.size() < size && Clock::now() < until) {
        const std::ptrdiff_t n = link.receive(buffer);
        if (n < 0) {
            break;
        }
        got.insert(got.end(), buffer.begin(), buffer.begin() + n);
    }
    return got;
}

struct TapState {
    std::atomic<int> drop_at{-1};
    std::atomic<int> drop_next{0};
    std::atomic<bool> mute{false};
    std::atomic<int> refuse_period{0};
    std::atomic<int> refuse_next{0};
    std::atomic<int> sent{0};
    std::atomic<int> muted{0};
    std::atomic<int> since_flush{0};
    std::atomic<int> most_between_flushes{0};
};

class Tap final : public FramePort {
public:
    Tap(std::shared_ptr<FramePort> port, std::shared_ptr<TapState> state)
        : port_{std::move(port)}, state_{std::move(state)} {}
    [[nodiscard]] std::size_t frame_bytes() const noexcept override { return port_->frame_bytes(); }
    [[nodiscard]] bool send(std::span<const std::byte> frame) override {
        const int index = state_->sent.fetch_add(1);
        const int between = state_->since_flush.fetch_add(1) + 1;
        if (between > state_->most_between_flushes.load()) {
            state_->most_between_flushes.store(between);
        }
        if (const int period = state_->refuse_period.load(); period > 0 && index % period < 2) {
            return false;
        }
        if (state_->refuse_next.load() > 0) {
            state_->refuse_next.fetch_sub(1);
            return false;
        }
        if (state_->mute.load()) {
            state_->muted.fetch_add(1);
            return true;
        }
        if (index == state_->drop_at.load()) {
            return true;
        }
        if (state_->drop_next.load() > 0) {
            state_->drop_next.fetch_sub(1);
            return true;
        }
        return port_->send(frame);
    }
    void flush() override {
        state_->since_flush.store(0);
        port_->flush();
    }
    [[nodiscard]] std::span<const std::byte> next() override { return port_->next(); }

private:
    std::shared_ptr<FramePort> port_;
    std::shared_ptr<TapState> state_;
};

struct Pair {
    explicit Pair(FrameFaults faults = {},
                  FrameHub::Config config = {},
                  std::function<void(Pair&)> before = {}) {
        auto [a, b] = memory_frame_ports(faults);
        if (before) {
            before(*this);
        }
        near_hub =
            std::make_unique<FrameHub>(std::make_unique<Tap>(std::move(a), near_tap), config);
        far_hub = std::make_unique<FrameHub>(std::make_unique<Tap>(std::move(b), far_tap), config);
        endpoint = far_hub->listen();
        // A hub moves only when called, so the far one accepts on a thread while the near connects.
        std::thread accepting{[this] { far = endpoint->accept(2s); }};
        near = near_hub->connect(2s);
        accepting.join();
    }
    std::shared_ptr<TapState> near_tap = std::make_shared<TapState>();
    std::shared_ptr<TapState> far_tap = std::make_shared<TapState>();
    std::unique_ptr<FrameHub> near_hub;
    std::unique_ptr<FrameHub> far_hub;
    std::unique_ptr<ReplicationEndpoint> endpoint;
    std::unique_ptr<ReplicationLink> near;
    std::unique_ptr<ReplicationLink> far;
};

void both_ways(Pair& pair, std::size_t size) {
    const auto there = pattern(size, 1);
    const auto back = pattern(size, 2);
    std::vector<std::byte> got_there;
    std::vector<std::byte> got_back;
    bool sent_there = false;
    bool sent_back = false;
    std::atomic<int> read{0};
    auto keep_moving = [&](ReplicationLink& link) {
        while (read.load() < 2) {
            static_cast<void>(link.writable());
        }
    };
    std::thread a{[&] {
        sent_there = pour(*pair.near, there, 3);
        keep_moving(*pair.near);
    }};
    std::thread b{[&] {
        sent_back = pour(*pair.far, back, 4);
        keep_moving(*pair.far);
    }};
    std::thread c{[&] {
        got_there = drink(*pair.far, size);
        read.fetch_add(1);
    }};
    std::thread d{[&] {
        got_back = drink(*pair.near, size);
        read.fetch_add(1);
    }};
    a.join();
    b.join();
    c.join();
    d.join();
    EXPECT_TRUE(sent_there);
    EXPECT_TRUE(sent_back);
    EXPECT_EQ(got_there.size(), size);
    EXPECT_EQ(got_back.size(), size);
    EXPECT_TRUE(got_there == there);
    EXPECT_TRUE(got_back == back);
}

TEST(FrameLink, CarriesAStreamBothWaysInOrder) {
    Pair pair;
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    both_ways(pair, std::size_t{3} << 20);
    // Go-backs are not asserted: a thread descheduled for a millisecond makes one harmlessly.
    EXPECT_EQ(pair.near_hub->counters().foreign + pair.far_hub->counters().foreign, 0U);
}

TEST(FrameLink, CarriesItThroughLossesRepeatsAndReordering) {
    FrameHub::Config config;
    config.send_bytes = 256 << 10;
    config.receive_bytes = 256 << 10;
    Pair pair{FrameFaults{.drop = 0.03, .repeat = 0.03, .reorder = 0.03, .seed = 11}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    both_ways(pair, std::size_t{2} << 20);
    const FrameHub::Counters near = pair.near_hub->counters();
    const FrameHub::Counters far = pair.far_hub->counters();
    EXPECT_GT(near.go_backs + far.go_backs, 0U);
    EXPECT_GT(near.segments_resent + far.segments_resent, 0U);
}

TEST(FrameLink, ASmallWindowShutAndOpenedAgainLosesNothing) {
    FrameHub::Config config;
    config.receive_bytes = 16 << 10;
    config.retransmit_after = 200us;
    Pair pair{FrameFaults{.drop = 0.05, .seed = 5}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{512} << 10, 7);
    bool sent = false;
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        sent = pour(*pair.near, data, 8);
        while (!read_all.load()) {
            static_cast<void>(pair.near->receive(std::span<std::byte>{}));
        }
    }};
    std::vector<std::byte> got;
    std::vector<std::byte> buffer(3'000);
    const auto until = Clock::now() + 20s;
    while (got.size() < data.size() && Clock::now() < until) {
        const std::ptrdiff_t n = pair.far->receive(buffer);
        ASSERT_GE(n, 0);
        got.insert(got.end(), buffer.begin(), buffer.begin() + n);
        std::this_thread::sleep_for(20us);
    }
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(sent);
    EXPECT_TRUE(got == data);
}

TEST(FrameLink, AReaderThatMakesRoomSaysSoWithoutWaitingToBeAsked) {
    // With the probe at 50 ms, 512 kB through a 16 kB window in under a second means room was told.
    FrameHub::Config config;
    config.receive_bytes = 16 << 10;
    config.retransmit_after = 50ms;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{512} << 10, 12);
    const auto started = Clock::now();
    bool sent = false;
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        sent = pour(*pair.near, data, 13);
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    const std::vector<std::byte> got = drink(*pair.far, data.size(), 5s);
    const auto took = Clock::now() - started;
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(sent);
    EXPECT_TRUE(got == data);
    EXPECT_LT(took, 1s);
}

std::vector<std::byte> stream(Pair& pair,
                              const std::vector<std::byte>& data,
                              std::chrono::milliseconds limit = 5s) {
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, data, 21));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    std::vector<std::byte> got = drink(*pair.far, data.size(), limit);
    read_all.store(true);
    writer.join();
    return got;
}

TEST(FrameLink, OneLostFrameIsSentAgainOnTheDuplicatesNotTheTimer) {
    // The timer is a second: only duplicate acknowledgements bring the 21st of 32 back in time.
    FrameHub::Config config;
    config.retransmit_after = 1s;
    config.retransmit_most = 2s;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    pair.near_tap->drop_at.store(pair.near_tap->sent.load() + 20);
    const auto data = pattern(std::size_t{32} << 10, 22);
    const auto started = Clock::now();
    EXPECT_TRUE(stream(pair, data) == data);
    EXPECT_LT(Clock::now() - started, 500ms);
    EXPECT_GE(pair.near_hub->counters().go_backs, 1U);
}

TEST(FrameLink, ATimersCeilingBelowItsFloorIsRaisedToIt) {
    // A floor of a second over the default 200 ms ceiling: a lone lost frame waits for the timer.
    FrameHub::Config config;
    config.retransmit_after = 1s;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(10'000, 32);
    EXPECT_TRUE(stream(pair, data) == data);
    pair.near_tap->drop_next.store(1);
    const auto lone = pattern(100, 33);
    const auto started = Clock::now();
    EXPECT_TRUE(stream(pair, lone) == lone);
    EXPECT_GE(Clock::now() - started, 900ms);
}

TEST(FrameLink, AWindowIsNeverOverrun) {
    FrameHub::Config config;
    config.receive_bytes = 16 << 10;
    config.retransmit_after = 100ms;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{256} << 10, 23);
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, data, 24));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    std::vector<std::byte> got;
    std::vector<std::byte> buffer(4'000);
    const auto until = Clock::now() + 10s;
    while (got.size() < data.size() && Clock::now() < until) {
        const std::ptrdiff_t n = pair.far->receive(buffer);
        ASSERT_GE(n, 0);
        got.insert(got.end(), buffer.begin(), buffer.begin() + n);
        std::this_thread::sleep_for(100us);
    }
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(got == data);
    EXPECT_EQ(pair.near_hub->counters().segments_resent, 0U);
}

TEST(FrameLink, AReaderThatEmptiesAShutWindowSaysSo) {
    FrameHub::Config config;
    config.receive_bytes = 16 << 10;
    config.retransmit_after = 50ms;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{512} << 10, 25);
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, data, 26));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    std::vector<std::byte> got;
    std::vector<std::byte> buffer(64 << 10);
    const auto started = Clock::now();
    while (got.size() < data.size() && Clock::now() - started < 10s) {
        std::this_thread::sleep_for(3ms);
        const std::ptrdiff_t n = pair.far->receive(buffer);
        ASSERT_GE(n, 0);
        got.insert(got.end(), buffer.begin(), buffer.begin() + n);
    }
    const auto took = Clock::now() - started;
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(got == data);
    EXPECT_LT(took, 1s); // 32 windows, each waiting on the 50 ms probe, would take longer
}

TEST(FrameLink, AShutWindowWhoseOpeningIsLostIsAskedAgain) {
    FrameHub::Config config;
    config.receive_bytes = 16 << 10;
    config.retransmit_after = 20ms;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{64} << 10, 27);
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, data, 28));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    std::this_thread::sleep_for(100ms);
    static_cast<void>(pair.far->receive(std::span<std::byte>{}));
    pair.far_tap->drop_next.store(1);
    const std::vector<std::byte> got = drink(*pair.far, data.size(), 3s);
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(got == data);
}

TEST(FrameLink, AFarEndGoneForAWhileIsNotFloodedAndTheStreamGoesOn) {
    Pair pair;
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{256} << 10, 29);
    const std::uint64_t go_backs_before = pair.near_hub->counters().go_backs;
    pair.near_tap->mute.store(true);
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, data, 30));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    std::this_thread::sleep_for(300ms);
    const int lost = pair.near_tap->muted.load();
    const std::uint64_t go_backs = pair.near_hub->counters().go_backs - go_backs_before;
    pair.near_tap->mute.store(false);
    const std::vector<std::byte> got = drink(*pair.far, data.size(), 5s);
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(got == data);
    EXPECT_LT(go_backs, 20U) << "the timer doubles: 1, 2, 4 ... ms";
    EXPECT_LT(lost, 600) << "256 segments once, then a few after each timeout";
}

TEST(FrameLink, NoMoreThanABurstGoesEachTimeTheHubMoves) {
    Pair pair;
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(std::size_t{1} << 20, 31);
    std::atomic<bool> read_all{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pair.near->send(data));
        while (!read_all.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    const std::vector<std::byte> got = drink(*pair.far, data.size(), 5s);
    read_all.store(true);
    writer.join();
    EXPECT_TRUE(got == data);
    EXPECT_LE(pair.near_tap->most_between_flushes.load(), 64 + 8);
}

TEST(FrameLink, WhatAFullPortRefusesGoesTheNextTimeAndIsNotLost) {
    FrameHub::Config config;
    config.retransmit_after = 200ms; // no timeout while a debug build is slow
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    pair.near_tap->refuse_period.store(50);
    const auto data = pattern(std::size_t{1} << 20, 34);
    EXPECT_TRUE(stream(pair, data) == data);
    const FrameHub::Counters c = pair.near_hub->counters();
    EXPECT_GT(c.refused, 10U);
    EXPECT_EQ(c.segments_resent, 0U);
    EXPECT_EQ(c.go_backs, 0U);
}

TEST(FrameLink, AnAcknowledgementAFullPortRefusedGoesTheNextTime) {
    FrameHub::Config config;
    config.retransmit_after = 200ms;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto first = pattern(10'000, 35);
    EXPECT_TRUE(stream(pair, first) == first);
    pair.far_tap->refuse_next.store(2);
    const auto lone = pattern(100, 36);
    std::atomic<bool> done{false};
    std::thread writer{[&] {
        EXPECT_TRUE(pour(*pair.near, lone, 37));
        while (!done.load()) {
            static_cast<void>(pair.near->writable());
        }
    }};
    EXPECT_TRUE(drink(*pair.far, lone.size(), 2s) == lone);
    const auto until = Clock::now() + 400ms;
    while (Clock::now() < until) {
        static_cast<void>(pair.far->receive(std::span<std::byte>{}));
    }
    done.store(true);
    writer.join();
    EXPECT_GE(pair.far_hub->counters().refused, 1U);
    EXPECT_EQ(pair.near_hub->counters().go_backs, 0U);
}

TEST(FrameLink, AConnectionWhoseAnswerIsLostOpensOnTheNextAsking) {
    auto [a, b] = memory_frame_ports();
    auto far_tap = std::make_shared<TapState>();
    far_tap->drop_at.store(0);
    FrameHub near_hub{std::move(a)};
    FrameHub far_hub{std::make_unique<Tap>(std::move(b), far_tap)};
    auto endpoint = far_hub.listen();
    std::unique_ptr<ReplicationLink> far;
    std::atomic<bool> opened{false};
    std::thread accepting{[&] {
        far = endpoint->accept(2s);
        while (!opened.load()) {
            static_cast<void>(far->writable());
        }
    }};
    std::unique_ptr<ReplicationLink> near = near_hub.connect(1s);
    opened.store(true);
    accepting.join();
    EXPECT_NE(near, nullptr);
    EXPECT_NE(far, nullptr);
}

TEST(FrameLink, AClosedLinkIsReadToItsEndThenEnds) {
    Pair pair;
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    const auto data = pattern(10'000, 9);
    ASSERT_TRUE(pair.near->send(data));
    pair.near->close();
    EXPECT_FALSE(pair.near->send(data));
    EXPECT_TRUE(drink(*pair.far, data.size()) == data);
    std::array<std::byte, 16> more{};
    const auto until = Clock::now() + 2s;
    std::ptrdiff_t n = 0;
    while ((n = pair.far->receive(more)) == 0 && Clock::now() < until) {
    }
    EXPECT_EQ(n, -1);
    EXPECT_FALSE(pair.far->send(data));
}

TEST(FrameLink, AHubStartedAgainEndsItsPredecessorsConnectionOnItsFirstFrame) {
    auto [a, b] = memory_frame_ports();
    std::shared_ptr<FramePort> far_port = std::move(b);
    auto tap = std::make_shared<TapState>();
    FrameHub near_hub{std::move(a)};
    auto first = std::make_unique<FrameHub>(std::make_unique<Tap>(far_port, tap));
    auto endpoint = first->listen();
    std::unique_ptr<ReplicationLink> far;
    std::thread accepting{[&] { far = endpoint->accept(2s); }};
    std::unique_ptr<ReplicationLink> near = near_hub.connect(2s);
    accepting.join();
    ASSERT_NE(near, nullptr);
    ASSERT_NE(far, nullptr);
    ASSERT_TRUE(near->send(pattern(100, 1)));
    EXPECT_EQ(drink(*far, 100).size(), 100U);

    tap->mute.store(true);
    far.reset();
    endpoint.reset();
    first.reset();
    tap->mute.store(false);
    FrameHub second{std::make_unique<Tap>(far_port, tap)};
    auto second_endpoint = second.listen();
    std::atomic<bool> stop{false};
    std::thread second_moves{[&] {
        while (!stop.load()) {
            static_cast<void>(second_endpoint->accept(1ms));
        }
    }};

    const auto started = Clock::now();
    ASSERT_TRUE(near->send(pattern(100, 2)));
    std::array<std::byte, 16> buffer{};
    std::ptrdiff_t n = 0;
    while ((n = near->receive(buffer)) == 0 && Clock::now() - started < 2s) {
    }
    const auto took = Clock::now() - started;
    stop.store(true);
    second_moves.join();
    EXPECT_EQ(n, -1);
    EXPECT_LT(took, 500ms);
    EXPECT_GE(near_hub.counters().resets_received, 1U);
    EXPECT_GE(second.counters().resets_sent, 1U);
}

TEST(FrameLink, ASendTheFarEndDoesNotReadGivesUpInItsTime) {
    FrameHub::Config config;
    config.send_bytes = 256 << 10;
    config.receive_bytes = 256 << 10;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    pair.near->set_send_timeout(100ms);
    const auto chunk = pattern(64 << 10, 3);
    bool gave_up = false;
    std::chrono::nanoseconds longest{0};
    for (int i = 0; i < 64 && !gave_up; ++i) {
        if (i > 4) {
            static_cast<void>(pair.far->receive(std::span<std::byte>{}));
        }
        const auto started = Clock::now();
        gave_up = !pair.near->send(chunk);
        longest = std::max(longest, Clock::now() - started);
    }
    EXPECT_TRUE(gave_up);
    EXPECT_GE(longest, 80ms);
    EXPECT_LT(longest, 600ms);
    EXPECT_FALSE(pair.near->writable());
}

TEST(FrameLink, WritableWhileAThirdOfTheSendBufferIsFree) {
    FrameHub::Config config;
    config.send_bytes = 96 << 10;
    config.receive_bytes = 32 << 10;
    Pair pair{{}, config};
    ASSERT_NE(pair.near, nullptr);
    ASSERT_NE(pair.far, nullptr);
    EXPECT_TRUE(pair.near->writable());
    ASSERT_TRUE(pair.near->send(pattern(64 << 10, 4)));
    EXPECT_TRUE(pair.near->writable());
    ASSERT_TRUE(pair.near->send(pattern(16 << 10, 5)));
    EXPECT_FALSE(pair.near->writable());
    ASSERT_TRUE(pair.near->send(pattern(16 << 10, 6)));
    EXPECT_FALSE(pair.near->writable());
    std::vector<std::byte> got;
    std::atomic<bool> done{false};
    std::thread reader{[&] {
        got = drink(*pair.far, 96 << 10);
        done.store(true);
    }};
    const auto until = Clock::now() + 5s;
    while (!pair.near->writable() && Clock::now() < until) {
    }
    EXPECT_TRUE(pair.near->writable());
    while (!done.load()) {
        static_cast<void>(pair.near->writable());
    }
    reader.join();
    EXPECT_EQ(got.size(), std::size_t{96} << 10);
}

TEST(FrameLink, AConnectionToAHubThatDoesNotListenIsRefusedAtOnce) {
    auto [a, b] = memory_frame_ports();
    FrameHub near_hub{std::move(a)};
    FrameHub far_hub{std::move(b)};
    std::atomic<bool> stop{false};
    std::thread far_moves{[&] {
        while (!stop.load()) {
            static_cast<void>(far_hub.connect(1ms));
        }
    }};
    const auto started = Clock::now();
    const std::unique_ptr<ReplicationLink> link = near_hub.connect(2s);
    const auto took = Clock::now() - started;
    stop.store(true);
    far_moves.join();
    EXPECT_EQ(link, nullptr);
    EXPECT_LT(took, 1s);
    EXPECT_GE(near_hub.counters().resets_received, 1U);
}

TEST(FrameLink, AConnectionToNoOneGivesUpAtItsTimeout) {
    auto [a, b] = memory_frame_ports(FrameFaults{.drop = 1.0});
    FrameHub near_hub{std::move(a)};
    const auto started = Clock::now();
    EXPECT_EQ(near_hub.connect(150ms), nullptr);
    const auto took = Clock::now() - started;
    EXPECT_GE(took, 150ms);
    EXPECT_LT(took, 1s);
    EXPECT_GE(near_hub.counters().frames_sent, 10U);
}

TEST(FrameLink, OneEndpointAtATime) {
    auto [a, b] = memory_frame_ports();
    FrameHub hub{std::move(a)};
    auto endpoint = hub.listen();
    EXPECT_THROW(static_cast<void>(hub.listen()), std::logic_error);
    endpoint.reset();
    EXPECT_NE(hub.listen(), nullptr);
}

} // namespace
} // namespace oeme::core
