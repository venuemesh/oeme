// SPDX-License-Identifier: Apache-2.0

#include "oeme/gateway/gateway_harness.hpp"

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::gateway {
namespace {

using core::OrderCommand;
using core::OrderCommandType;
using wire::GatewayResult;

using Frame = std::vector<std::byte>;

constexpr std::int64_t kMs = 1'000'000;
constexpr std::int32_t kSuccess = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);
constexpr std::size_t kQueue = 1'000;
constexpr std::size_t kBurst = 1'199;

constexpr std::int32_t code(GatewayResult result) {
    return static_cast<std::int32_t>(result);
}

/// A gateway result's place in GatewayCounters' arrays: -7001 at 1.
constexpr std::size_t place(GatewayResult result) {
    return static_cast<std::size_t>(-7'000 - static_cast<std::int32_t>(result));
}

wire::Key key_of(std::uint32_t session) {
    wire::Key key{};
    key.fill(static_cast<std::uint8_t>(session));
    return key;
}

SessionConfig session_of(std::uint32_t id, bool cancel_on_disconnect) {
    SessionConfig session;
    session.id = id;
    session.account = 100 + static_cast<std::int64_t>(id);
    session.key = wire::stored_key(key_of(id));
    session.cancel_on_disconnect = cancel_on_disconnect;
    return session;
}

GatewayConfig config_of(std::size_t turn, bool first_cancels = false) {
    GatewayConfig config;
    for (std::uint32_t id = 1; id <= 3; ++id) {
        config.sessions.push_back(session_of(id, id == 1 && first_cancels));
    }
    config.turn = turn;
    return config;
}

template <class M>
Frame bytes_of(const M& message) {
    Frame out(wire::kFrameLength<M>);
    wire::put(out.data(), message);
    return out;
}

template <class M>
void append(std::vector<std::byte>& out, const M& message) {
    const Frame one = bytes_of(message);
    out.insert(out.end(), one.begin(), one.end());
}

std::vector<Frame> split(std::span<const std::byte> bytes) {
    std::vector<Frame> out;
    std::size_t at = 0;
    while (at < bytes.size()) {
        const wire::Next next = wire::next_frame(bytes.subspan(at));
        if (next.kind != wire::Next::Kind::FRAME) {
            ADD_FAILURE() << "the gateway wrote a frame cut short, or a length no frame has";
            break;
        }
        const std::span<const std::byte> one = bytes.subspan(at, next.length);
        out.emplace_back(one.begin(), one.end());
        at += next.length;
    }
    return out;
}

std::vector<wire::Ack> acks_of(const std::vector<Frame>& got) {
    std::vector<wire::Ack> out;
    for (const Frame& frame : got) {
        if (const auto ack = wire::as<wire::Ack>(frame)) {
            out.push_back(*ack);
        }
    }
    return out;
}

std::vector<std::int64_t> seqs_of(const std::vector<OrderCommand>& commands, std::int32_t session) {
    std::vector<std::int64_t> out;
    for (const OrderCommand& cmd : commands) {
        if (cmd.session_id == session) {
            out.push_back(cmd.client_seq);
        }
    }
    return out;
}

std::vector<std::int64_t> one_to(std::int64_t last) {
    std::vector<std::int64_t> out;
    for (std::int64_t i = 1; i <= last; ++i) {
        out.push_back(i);
    }
    return out;
}

struct Client {
    int handle = -1;
    wire::Challenge challenge{};
    std::uint64_t seq = 0;
    std::uint64_t first_out = 0;
};

class HarnessTest : public ::testing::Test {
protected:
    std::unique_ptr<GatewayHarness> h;

    void start(GatewayConfig config) { h = std::make_unique<GatewayHarness>(std::move(config)); }

    std::vector<Frame> frames(const Client& c) {
        const std::vector<std::byte> bytes = h->received(c.handle);
        return split(bytes);
    }

    Client connect() {
        Client c;
        c.handle = h->connect();
        EXPECT_GE(c.handle, 0);
        const std::vector<Frame> got = frames(c);
        std::optional<wire::Challenge> challenge;
        if (!got.empty()) {
            challenge = wire::as<wire::Challenge>(got.front());
        }
        if (!challenge) {
            ADD_FAILURE() << "a connection's first frame is not its CHALLENGE";
            return c;
        }
        c.challenge = *challenge;
        return c;
    }

    std::vector<Frame> log_in(Client& c,
                              std::uint32_t session,
                              std::uint16_t version = wire::kVersion,
                              std::uint16_t capabilities = 0,
                              std::uint64_t last_seen = 0,
                              std::uint32_t key = 0) {
        const wire::Key proving = key_of(key != 0 ? key : session);
        const Frame login = bytes_of(
            wire::Login{.version = version,
                        .capabilities = capabilities,
                        .session = session,
                        .proof = wire::login_proof(proving, c.challenge, session, last_seen),
                        .last_seen = last_seen});
        h->send(c.handle, login);
        h->turn();
        return frames(c);
    }

    Client logged_in(std::uint32_t session) {
        Client c = connect();
        const std::vector<Frame> got = log_in(c, session);
        std::optional<wire::LoginAccepted> accepted;
        if (!got.empty()) {
            accepted = wire::as<wire::LoginAccepted>(got.front());
        }
        EXPECT_TRUE(accepted.has_value()) << "session " << session << " not logged in";
        if (accepted) {
            c.first_out = accepted->next_out_seq;
        }
        return c;
    }

    void cancels(Client& c, std::size_t count) {
        std::vector<std::byte> bytes;
        for (std::size_t i = 0; i < count; ++i) {
            ++c.seq;
            append(bytes, wire::Cancel{.client_seq = c.seq,
                                       .order_id = static_cast<std::int64_t>(c.seq),
                                       .symbol = 1,
                                       .reserved = 0});
        }
        h->send(c.handle, bytes);
    }

    void orders(Client& c, std::size_t count) {
        std::vector<std::byte> bytes;
        for (std::size_t i = 0; i < count; ++i) {
            ++c.seq;
            append(bytes, wire::NewOrder{.client_seq = c.seq,
                                         .cl_ord_id = static_cast<std::int64_t>(c.seq),
                                         .symbol = 1,
                                         .side = wire::kAsk,
                                         .type = wire::kGtc,
                                         .price = 100,
                                         .size = 1});
        }
        h->send(c.handle, bytes);
    }

    [[nodiscard]] std::vector<OrderCommand> in_core() const {
        const std::deque<OrderCommand>& held = h->submitted();
        return std::vector<OrderCommand>(held.begin(), held.end());
    }

    std::vector<OrderCommand> drain(const std::vector<int>& handles) {
        std::vector<OrderCommand> seen;
        for (int pass = 0; pass < 1'000; ++pass) {
            h->turn();
            const std::vector<OrderCommand> now = in_core();
            seen.insert(seen.end(), now.begin(), now.end());
            h->answer(now.size());
            bool unread = false;
            for (const int handle : handles) {
                unread = unread || h->unread(handle) > 0;
            }
            if (now.empty() && h->waiting() == 0 && !unread) {
                break;
            }
        }
        h->turn();
        return seen;
    }

    void fill_queue(Client& c) {
        h->set_ring(0);
        cancels(c, 1);
        h->turn();
        cancels(c, kBurst);
        h->turn();
    }

    void fill_queue_leaving(Client& c, std::size_t buffered) {
        h->set_ring(0);
        cancels(c, 1);
        h->turn();
        cancels(c, kQueue - 10);
        h->turn();
        cancels(c, 8 + buffered);
        h->turn();
    }
};

class FairQueue : public HarnessTest {};
class CancelOnDisconnect : public HarnessTest {};
class SubmitFailure : public HarnessTest {};
class Login : public HarnessTest {};

TEST_F(FairQueue, SessionsTakeTurnsWhenTheRingIsShort) {
    start(config_of(2));
    Client a = logged_in(1);
    Client b = logged_in(2);
    Client c = logged_in(3);
    h->set_ring(0);
    for (Client* client : {&a, &b, &c}) {
        cancels(*client, 6);
        h->turn();
    }
    EXPECT_TRUE(h->submitted().empty());
    EXPECT_EQ(h->waiting(), 18U);

    using Seen = std::vector<std::pair<std::int32_t, std::int64_t>>;
    const auto seen = [this] {
        Seen out;
        for (const OrderCommand& cmd : in_core()) {
            out.emplace_back(cmd.session_id, cmd.client_seq);
        }
        return out;
    };
    h->set_ring(6);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{1, 1}, {1, 2}, {2, 1}, {2, 2}, {3, 1}, {3, 2}}));
    h->answer(6);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{1, 3}, {1, 4}, {2, 3}, {2, 4}, {3, 3}, {3, 4}}));
    h->answer(6);
    h->set_ring(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{1, 5}, {1, 6}, {2, 5}, {2, 6}}));
    h->answer(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{3, 5}, {3, 6}}));
    EXPECT_EQ(h->waiting(), 0U);
}

TEST_F(FairQueue, ASessionNotReachedGoesBeforeThoseServedThatStillWait) {
    start(config_of(2));
    Client a = logged_in(1);
    Client b = logged_in(2);
    Client c = logged_in(3);
    h->set_ring(0);
    for (Client* client : {&a, &b, &c}) {
        cancels(*client, 8);
        h->turn();
    }
    using Seen = std::vector<std::pair<std::int32_t, std::int64_t>>;
    const auto seen = [this] {
        Seen out;
        for (const OrderCommand& cmd : in_core()) {
            out.emplace_back(cmd.session_id, cmd.client_seq);
        }
        return out;
    };
    h->set_ring(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{1, 1}, {1, 2}, {2, 1}, {2, 2}}));
    h->answer(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{3, 1}, {3, 2}, {1, 3}, {1, 4}}));
    h->answer(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{2, 3}, {2, 4}, {3, 3}, {3, 4}}));
    h->answer(4);
    h->turn();
    EXPECT_EQ(seen(), (Seen{{1, 5}, {1, 6}, {2, 5}, {2, 6}}));
    EXPECT_EQ(h->waiting(), 8U);
}

TEST_F(FairQueue, ASessionWhoseQueueEmptiedIsServedWhenItWaitsAgain) {
    start(config_of(2));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(0);
    cancels(a, 2);
    h->turn();
    cancels(b, 6);
    h->turn();
    h->set_ring(4);
    h->turn();
    EXPECT_EQ(seqs_of(in_core(), 1), one_to(2));
    EXPECT_EQ(seqs_of(in_core(), 2), one_to(2));
    h->answer(4);
    cancels(a, 2);
    h->turn();
    const std::vector<OrderCommand> now = in_core();
    ASSERT_EQ(now.size(), 4U);
    EXPECT_EQ(now[0].session_id, 2);
    EXPECT_EQ(now[1].session_id, 2);
    EXPECT_EQ(now[2].session_id, 1);
    EXPECT_EQ(now[2].client_seq, 3);
    EXPECT_EQ(now[3].session_id, 1);
    EXPECT_EQ(now[3].client_seq, 4);
    h->answer(4);
    const std::vector<OrderCommand> rest = drain({a.handle, b.handle});
    EXPECT_EQ(seqs_of(rest, 2), (std::vector<std::int64_t>{5, 6}));
    EXPECT_TRUE(seqs_of(rest, 1).empty());
    EXPECT_EQ(h->waiting(), 0U);
}

TEST_F(FairQueue, ASessionsOwnOrderIsKept) {
    start(config_of(3));
    Client a = logged_in(1);
    Client b = logged_in(2);
    std::vector<std::byte> bytes;
    std::vector<OrderCommandType> kinds;
    for (std::uint64_t i = 1; i <= 10; ++i) {
        const auto id = static_cast<std::int64_t>(i);
        switch (i % 4) {
        case 0:
            append(bytes, wire::NewOrder{.client_seq = i,
                                         .cl_ord_id = id,
                                         .symbol = 1,
                                         .side = wire::kBid,
                                         .type = wire::kGtc,
                                         .price = 99,
                                         .size = 1});
            kinds.push_back(OrderCommandType::PLACE_ORDER);
            break;
        case 1:
            append(bytes,
                   wire::Cancel{.client_seq = i, .order_id = id, .symbol = 1, .reserved = 0});
            kinds.push_back(OrderCommandType::CANCEL_ORDER);
            break;
        case 2:
            append(bytes,
                   wire::Move{
                       .client_seq = i, .order_id = id, .symbol = 1, .reserved = 0, .price = 98});
            kinds.push_back(OrderCommandType::MOVE_ORDER);
            break;
        default:
            append(bytes, wire::CancelAll{.client_seq = i, .symbol = 1, .reserved = 0});
            kinds.push_back(OrderCommandType::CANCEL_ALL_ORDERS);
            break;
        }
    }
    a.seq = 10;
    h->set_ring(4);
    h->send(a.handle, bytes);
    cancels(b, 5);

    const std::vector<OrderCommand> seen = drain({a.handle, b.handle});
    EXPECT_EQ(seqs_of(seen, 1), one_to(10));
    EXPECT_EQ(seqs_of(seen, 2), one_to(5));
    std::vector<OrderCommandType> kinds_seen;
    for (const OrderCommand& cmd : seen) {
        if (cmd.session_id == 1) {
            kinds_seen.push_back(cmd.command);
        }
    }
    EXPECT_TRUE(kinds_seen == kinds) << "a session's commands reached the core in another order";
    const std::vector<wire::Ack> acks = acks_of(frames(a));
    ASSERT_EQ(acks.size(), 10U);
    for (std::size_t i = 0; i < acks.size(); ++i) {
        EXPECT_EQ(acks[i].client_seq, i + 1);
        EXPECT_EQ(acks[i].result, kSuccess);
    }
}

TEST_F(FairQueue, ARingWithRoomSubmitsInReadOrder) {
    start(config_of(2));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(10);
    cancels(a, 5);
    cancels(b, 5);
    h->turn();
    const std::vector<OrderCommand> first = in_core();
    ASSERT_EQ(first.size(), 10U);
    EXPECT_EQ(h->waiting(), 0U);
    for (std::size_t run = 0; run < 2; ++run) {
        const std::int32_t session = first[run * 5].session_id;
        for (std::size_t i = 0; i < 5; ++i) {
            EXPECT_EQ(first[run * 5 + i].session_id, session) << "runs interleaved at " << i;
            EXPECT_EQ(first[run * 5 + i].client_seq, static_cast<std::int64_t>(i + 1));
        }
    }
    EXPECT_NE(first[0].session_id, first[5].session_id);
    EXPECT_EQ(h->counters().commands, 10U);
    h->answer(10);
    h->set_ring(9);
    cancels(a, 5);
    cancels(b, 5);
    h->turn();
    const std::vector<OrderCommand> second = in_core();
    ASSERT_EQ(second.size(), 9U);
    EXPECT_EQ(second[0].session_id, second[1].session_id);
    EXPECT_NE(second[1].session_id, second[2].session_id);
    EXPECT_EQ(second[2].session_id, second[3].session_id);
    EXPECT_EQ(h->waiting(), 1U);
}

TEST_F(FairQueue, AFullQueueHoldsReadsAndRefusesNothing) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue(a);
    // The queue keeps one place for a cancel on disconnect: full at one below its size.
    EXPECT_TRUE(h->held(a.handle));
    EXPECT_GT(h->unread(a.handle), 0U);
    EXPECT_EQ(h->waiting(), kQueue - 1);
    EXPECT_EQ(h->counters().reads_held, 1U);
    EXPECT_TRUE(h->submitted().empty());
    EXPECT_TRUE(acks_of(frames(a)).empty()) << "a command was answered while it waited";
    EXPECT_FALSE(h->closed(a.handle));
    Client b = logged_in(2);
    cancels(b, 1);
    h->turn();
    EXPECT_FALSE(h->held(b.handle));
    EXPECT_EQ(h->waiting(), kQueue);
    h->set_ring(1'024);
    const std::vector<OrderCommand> seen = drain({a.handle, b.handle});
    EXPECT_EQ(seqs_of(seen, 1), one_to(static_cast<std::int64_t>(kBurst) + 1));
    EXPECT_EQ(seqs_of(seen, 2), one_to(1));
    EXPECT_FALSE(h->held(a.handle));
    const std::vector<wire::Ack> acks = acks_of(frames(a));
    ASSERT_EQ(acks.size(), kBurst + 1);
    for (std::size_t i = 0; i < acks.size(); ++i) {
        ASSERT_EQ(acks[i].client_seq, i + 1);
        ASSERT_EQ(acks[i].result, kSuccess) << wire::result_name(acks[i].result);
    }
    EXPECT_EQ(h->counters().refused, 0U);
    EXPECT_EQ(h->counters().reads_held, 1U);
}

TEST_F(FairQueue, AHeldConnectionIsReadAgainAtHalfAndNotTimedOut) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    config.idle_timeout_ms = 1'000;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    fill_queue(a);
    ASSERT_TRUE(h->held(a.handle));
    h->advance(2'000 * kMs);
    EXPECT_FALSE(h->closed(a.handle));
    EXPECT_TRUE(h->closed(b.handle));

    std::vector<OrderCommand> all;
    h->set_ring(400);
    h->turn();
    std::vector<OrderCommand> now = in_core();
    EXPECT_EQ(now.size(), 400U);
    all.insert(all.end(), now.begin(), now.end());
    EXPECT_TRUE(h->held(a.handle));
    h->answer(400);
    h->turn();
    now = in_core();
    EXPECT_EQ(now.size(), 400U);
    all.insert(all.end(), now.begin(), now.end());
    EXPECT_FALSE(h->held(a.handle));
    h->answer(400);
    h->advance(500 * kMs);
    EXPECT_FALSE(h->closed(a.handle));
    const std::vector<OrderCommand> rest = drain({a.handle});
    all.insert(all.end(), rest.begin(), rest.end());
    EXPECT_EQ(seqs_of(all, 1), one_to(static_cast<std::int64_t>(kBurst) + 1));
    EXPECT_EQ(h->counters().refused, 0U);
    EXPECT_FALSE(h->closed(a.handle));
}

TEST_F(FairQueue, AHeldConnectionIsLetGoAtHalfItsQueueAndNotAbove) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue(a);
    ASSERT_TRUE(h->held(a.handle));
    h->set_ring(kQueue / 2 - 2);
    h->turn();
    std::vector<OrderCommand> all = in_core();
    EXPECT_EQ(all.size(), kQueue / 2 - 2);
    EXPECT_EQ(h->waiting(), kQueue / 2 + 1);
    EXPECT_TRUE(h->held(a.handle));
    h->answer(all.size());
    h->set_ring(1);
    h->turn();
    const std::vector<OrderCommand> one = in_core();
    ASSERT_EQ(one.size(), 1U);
    all.push_back(one.front());
    EXPECT_FALSE(h->held(a.handle));
    h->answer(1);
    h->set_ring(1'024);
    const std::vector<OrderCommand> rest = drain({a.handle});
    all.insert(all.end(), rest.begin(), rest.end());
    EXPECT_EQ(seqs_of(all, 1), one_to(static_cast<std::int64_t>(kBurst) + 1));
    EXPECT_EQ(h->counters().refused, 0U);
}

TEST_F(FairQueue, AConnectionLetGoTakesWhatItsBufferHolds) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue_leaving(a, 2);
    ASSERT_TRUE(h->held(a.handle));
    EXPECT_EQ(h->waiting(), kQueue - 1);
    EXPECT_EQ(h->unread(a.handle), 0U);
    h->set_ring(1'024);
    const std::vector<OrderCommand> seen = drain({a.handle});
    EXPECT_FALSE(h->held(a.handle));
    EXPECT_EQ(seqs_of(seen, 1), one_to(static_cast<std::int64_t>(kQueue) + 1))
        << "what the buffer held when the connection was let go never reached the core";
    const std::vector<wire::Ack> acks = acks_of(frames(a));
    ASSERT_EQ(acks.size(), kQueue + 1);
    EXPECT_EQ(acks.back().client_seq, kQueue + 1);
    EXPECT_EQ(acks.back().result, kSuccess);
}

TEST_F(FairQueue, AHeldConnectionIsLetGoWhenItsQueueIsEmptiedByTheTurns) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue(a);
    ASSERT_TRUE(h->held(a.handle));
    h->set_ring(4'096);
    h->turn();
    EXPECT_EQ(in_core().size(), kQueue - 1);
    EXPECT_FALSE(h->held(a.handle));
    EXPECT_EQ(h->waiting(), 0U);
    std::vector<OrderCommand> all = in_core();
    h->answer(all.size());
    const std::vector<OrderCommand> rest = drain({a.handle});
    all.insert(all.end(), rest.begin(), rest.end());
    EXPECT_EQ(seqs_of(all, 1), one_to(static_cast<std::int64_t>(kBurst) + 1));
    EXPECT_FALSE(h->held(a.handle));
    EXPECT_EQ(h->waiting(), 0U);
    EXPECT_EQ(h->counters().refused, 0U);
}

TEST_F(FairQueue, ACancelWaitsItsTurnAndIsNeverRefused) {
    GatewayConfig config = config_of(1);
    config.busy_percent = 50;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(4);
    h->advance(kMs);
    orders(a, 4);
    h->turn();
    ASSERT_EQ(h->submitted().size(), 4U);
    cancels(a, 1);
    h->turn();
    EXPECT_EQ(h->waiting(), 1U);
    orders(b, 1);
    cancels(b, 1);
    h->turn();
    std::vector<wire::Ack> b_acks = acks_of(frames(b));
    ASSERT_EQ(b_acks.size(), 1U);
    EXPECT_EQ(b_acks[0].client_seq, 1U);
    EXPECT_EQ(b_acks[0].result, code(GatewayResult::OVERLOADED));
    EXPECT_EQ(h->waiting(), 2U);
    EXPECT_TRUE(acks_of(frames(a)).empty());
    h->answer(1);
    h->turn();
    ASSERT_FALSE(h->submitted().empty());
    EXPECT_EQ(h->submitted().back().session_id, 1);
    EXPECT_EQ(h->submitted().back().client_seq, 5);
    EXPECT_TRUE(h->submitted().back().command == OrderCommandType::CANCEL_ORDER);
    h->answer(1);
    h->turn();
    ASSERT_FALSE(h->submitted().empty());
    EXPECT_EQ(h->submitted().back().session_id, 2);
    EXPECT_EQ(h->submitted().back().client_seq, 2);
    EXPECT_TRUE(h->submitted().back().command == OrderCommandType::CANCEL_ORDER);
    EXPECT_EQ(h->waiting(), 0U);
    h->answer(h->submitted().size());
    h->turn();
    b_acks = acks_of(frames(b));
    ASSERT_EQ(b_acks.size(), 1U);
    EXPECT_EQ(b_acks[0].client_seq, 2U);
    EXPECT_EQ(b_acks[0].result, kSuccess);
    EXPECT_EQ(h->counters().refused, 1U);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::OVERLOADED)], 1U);
}

TEST_F(FairQueue, StopTakingAnswersQueuedNotServing) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    Client c = logged_in(3);
    h->set_ring(0);
    cancels(a, 3);
    h->turn();
    cancels(b, 2);
    h->turn();
    fill_queue(c);
    ASSERT_TRUE(h->held(c.handle));

    h->gateway().stop_taking();
    h->turn();
    h->turn();
    EXPECT_EQ(h->waiting(), 0U);
    EXPECT_TRUE(h->submitted().empty());
    EXPECT_FALSE(h->held(c.handle));
    EXPECT_EQ(h->unread(c.handle), 0U);
    const auto all_not_serving = [](const std::vector<wire::Ack>& acks, std::size_t count) {
        ASSERT_EQ(acks.size(), count);
        for (std::size_t i = 0; i < acks.size(); ++i) {
            ASSERT_EQ(acks[i].client_seq, i + 1);
            ASSERT_EQ(acks[i].result, code(GatewayResult::NOT_SERVING))
                << wire::result_name(acks[i].result);
        }
    };
    all_not_serving(acks_of(frames(a)), 3);
    all_not_serving(acks_of(frames(b)), 2);
    all_not_serving(acks_of(frames(c)), kBurst + 1);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::NOT_SERVING)], kBurst + 6);
    EXPECT_EQ(h->counters().commands, 0U);
}

TEST_F(FairQueue, StopTakingKeepsTheGatewaysOwnCancelsAndServesThemAsTheRingFrees) {
    start(config_of(16, true));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(0);
    cancels(b, 2);
    h->turn();
    cancels(a, 3);
    h->turn();
    EXPECT_EQ(h->waiting(), 5U);
    h->hang_up(a.handle);
    EXPECT_EQ(h->waiting(), 3U);
    ASSERT_EQ(h->counters().cancels_on_disconnect, 1U);

    EXPECT_TRUE(h->gateway().stop_taking()) << "with no thread there is nothing to wait for";
    h->turn();
    EXPECT_EQ(h->waiting(), 1U)
        << "the cancel on disconnect was dropped with the clients' commands";
    EXPECT_TRUE(h->submitted().empty());
    const std::vector<wire::Ack> b_acks = acks_of(frames(b));
    ASSERT_EQ(b_acks.size(), 2U);
    for (std::size_t i = 0; i < b_acks.size(); ++i) {
        EXPECT_EQ(b_acks[i].client_seq, i + 1);
        EXPECT_EQ(b_acks[i].result, code(GatewayResult::NOT_SERVING));
    }
    cancels(b, 1);
    h->turn();
    const std::vector<wire::Ack> late = acks_of(frames(b));
    ASSERT_EQ(late.size(), 1U);
    EXPECT_EQ(late[0].client_seq, 3U);
    EXPECT_EQ(late[0].result, code(GatewayResult::NOT_SERVING));
    EXPECT_EQ(h->waiting(), 1U);

    h->set_ring(10);
    h->turn();
    const std::vector<OrderCommand> seen = in_core();
    ASSERT_EQ(seen.size(), 1U);
    EXPECT_TRUE(seen[0].command == OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(seen[0].uid, 101);
    EXPECT_EQ(seen[0].client_seq, 0);
    EXPECT_EQ(seen[0].session_id, 0);
    EXPECT_EQ(h->waiting(), 0U);
    EXPECT_EQ(h->counters().cancels_unsent, 0U);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::NOT_SERVING)], 3U);
}

TEST_F(FairQueue, StopTakingKeepsTheCancelOfASessionAbsentSinceTheStart) {
    GatewayConfig config = config_of(16, true);
    config.absent_cancel_ms = 100;
    start(std::move(config));
    h->set_ring(0);
    h->advance(200 * kMs);
    ASSERT_EQ(h->counters().cancels_absent, 1U);
    h->turn();
    ASSERT_EQ(h->waiting(), 1U);

    h->gateway().stop_taking();
    h->turn();
    EXPECT_EQ(h->waiting(), 1U);
    h->set_ring(10);
    h->turn();
    const std::vector<OrderCommand> seen = in_core();
    ASSERT_EQ(seen.size(), 1U);
    EXPECT_TRUE(seen[0].command == OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(seen[0].uid, 101);
    EXPECT_EQ(h->counters().cancels_unsent, 0U);
}

TEST_F(FairQueue, ACancelLeftWhenTheGatewayStopsIsCountedUnsent) {
    start(config_of(16, true));
    Client a = logged_in(1);
    h->set_ring(0);
    cancels(a, 2);
    h->turn();
    h->hang_up(a.handle);
    ASSERT_EQ(h->waiting(), 1U);
    h->gateway().stop_taking();
    h->turn();
    ASSERT_EQ(h->waiting(), 1U);

    h->gateway().stop(0);
    h->turn();
    EXPECT_EQ(h->waiting(), 0U);
    EXPECT_TRUE(h->submitted().empty());
    EXPECT_EQ(h->counters().cancels_unsent, 1U);
    h->set_ring(10);
    h->turn();
    EXPECT_TRUE(h->submitted().empty());
    const std::string text = h->gateway().metrics_text();
    const std::string line = "# TYPE oeme_gateway_cancels_unsent_total counter\n"
                             "oeme_gateway_cancels_unsent_total 1\n";
    EXPECT_NE(text.find(line), std::string::npos) << text;
}

TEST_F(FairQueue, TheMetricsCountTheCommandsWaitingAndTheReadsHeld) {
    GatewayConfig config = config_of(16);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue(a);
    h->advance(kMs);
    EXPECT_EQ(h->counters().commands_waiting, kQueue - 1);
    const std::string text = h->gateway().metrics_text();
    for (const std::string& line :
         {"# TYPE oeme_gateway_commands_waiting gauge\noeme_gateway_commands_waiting "
              + std::to_string(kQueue - 1) + "\n",
          std::string{"# TYPE oeme_gateway_reads_held_total counter\n"
                      "oeme_gateway_reads_held_total 1\n"},
          std::string{"oeme_gateway_commands_refused_total{reason=\"DISCONNECTED\"} 0\n"}}) {
        EXPECT_NE(text.find(line), std::string::npos) << line << "\n" << text;
    }
}

TEST_F(FairQueue, AnswersAsidePastTheLimitRefuseOrdersAndRequestsOverloadedButNotCancels) {
    GatewayConfig config = config_of(16);
    config.answer_queue = 2;
    config.answer_spill_limit = 4;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    cancels(a, 40);
    h->turn();
    ASSERT_EQ(in_core().size(), 40U);
    const auto refused = [this] {
        return h->counters().refused_by[place(GatewayResult::OVERLOADED)];
    };

    h->answer(5);
    EXPECT_EQ(h->counters().answers_aside, 3U);
    orders(b, 1);
    h->turn();
    EXPECT_EQ(h->counters().answers_aside, 0U) << "the turn takes what was aside";
    EXPECT_EQ(h->counters().answers_behind, 0U);
    EXPECT_EQ(refused(), 0U);

    h->answer(6);
    EXPECT_EQ(h->counters().answers_aside, 4U);
    EXPECT_NE(h->gateway().metrics_text().find("# TYPE oeme_gateway_answers_aside gauge\n"
                                               "oeme_gateway_answers_aside 4\n"),
              std::string::npos);
    h->turn();
    EXPECT_EQ(h->counters().answers_behind, 1U);
    EXPECT_NE(h->gateway().metrics_text().find("# TYPE oeme_gateway_answers_behind_total counter\n"
                                               "oeme_gateway_answers_behind_total 1\n"),
              std::string::npos);

    h->answer(5);
    orders(b, 1);
    h->send(b.handle, bytes_of(wire::StateRequest{.request = 7}));
    cancels(b, 1);
    h->turn();
    EXPECT_EQ(refused(), 2U);
    h->answer(4);
    orders(b, 1);
    h->turn();
    EXPECT_EQ(refused(), 3U);
    orders(b, 1);
    h->turn();
    EXPECT_EQ(refused(), 3U) << "half the limit left, yet orders were still refused";
    EXPECT_EQ(h->counters().answers_behind, 1U);

    EXPECT_EQ(seqs_of(in_core(), 2), (std::vector<std::int64_t>{1, 3, 5}));
    std::vector<wire::Ack> b_acks;
    std::optional<wire::RequestDone> done;
    for (const Frame& frame : frames(b)) {
        if (const auto ack = wire::as<wire::Ack>(frame)) {
            b_acks.push_back(*ack);
        } else if (const auto request = wire::as<wire::RequestDone>(frame)) {
            done = *request;
        }
    }
    ASSERT_EQ(b_acks.size(), 2U);
    EXPECT_EQ(b_acks[0].client_seq, 2U);
    EXPECT_EQ(b_acks[0].result, code(GatewayResult::OVERLOADED));
    EXPECT_EQ(b_acks[1].client_seq, 4U);
    EXPECT_EQ(b_acks[1].result, code(GatewayResult::OVERLOADED));
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->request, 7U);
    EXPECT_EQ(done->result, code(GatewayResult::OVERLOADED));

    const std::vector<wire::Ack> a_acks = acks_of(frames(a));
    ASSERT_EQ(a_acks.size(), 20U);
    for (std::size_t i = 0; i < a_acks.size(); ++i) {
        EXPECT_EQ(a_acks[i].client_seq, i + 1);
        EXPECT_EQ(a_acks[i].result, kSuccess);
    }
}

TEST_F(CancelOnDisconnect, QueuedCommandsAreAnsweredDisconnectedAndTheCancelFollows) {
    start(config_of(2, true));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(0);
    cancels(b, 2);
    h->turn();
    cancels(a, 3);
    h->turn();
    EXPECT_EQ(h->waiting(), 5U);

    h->hang_up(a.handle);
    EXPECT_EQ(h->waiting(), 3U);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::DISCONNECTED)], 3U);
    EXPECT_EQ(h->counters().cancels_on_disconnect, 1U);
    h->set_ring(10);
    h->turn();
    const std::vector<OrderCommand> seen = in_core();
    ASSERT_EQ(seen.size(), 3U);
    EXPECT_EQ(seen[0].session_id, 2);
    EXPECT_EQ(seen[0].client_seq, 1);
    EXPECT_EQ(seen[1].session_id, 2);
    EXPECT_EQ(seen[1].client_seq, 2);
    EXPECT_TRUE(seen[2].command == OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(seen[2].uid, 101);
    EXPECT_EQ(seen[2].client_seq, 0);
    EXPECT_TRUE(seqs_of(seen, 1).empty());

    Client again = connect();
    const std::vector<Frame> got = log_in(again, 1);
    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(accepted->next_out_seq, a.first_out + 3);
    std::vector<std::uint64_t> told;
    for (const Frame& frame : got) {
        if (const auto ack = wire::as<wire::Ack>(frame)) {
            EXPECT_NE(wire::header_of(frame.data()).flags & wire::kSentAgain, 0);
            EXPECT_EQ(ack->result, code(GatewayResult::DISCONNECTED));
            EXPECT_EQ(ack->account, 101);
            told.push_back(ack->client_seq);
        }
    }
    EXPECT_EQ(told, (std::vector<std::uint64_t>{1, 2, 3}));
}

TEST_F(CancelOnDisconnect, ADisconnectedCommandNeverReachesTheCore) {
    start(config_of(16, true));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_ring(0);
    cancels(a, 5);
    h->turn();
    cancels(b, 2);
    h->turn();
    h->set_ring(2);
    h->turn();
    std::vector<OrderCommand> all = in_core();
    ASSERT_EQ(seqs_of(all, 1), one_to(2));
    h->hang_up(a.handle);
    h->hang_up(b.handle);
    h->answer(2);

    h->set_ring(1'024);
    const std::vector<OrderCommand> rest = drain({});
    all.insert(all.end(), rest.begin(), rest.end());
    EXPECT_EQ(seqs_of(all, 1), one_to(2))
        << "a command answered GATEWAY_DISCONNECTED reached the core";
    EXPECT_EQ(seqs_of(all, 2), one_to(2));
    std::size_t cancel_at = all.size();
    for (std::size_t i = 0; i < all.size(); ++i) {
        if (all[i].command == OrderCommandType::CANCEL_ACCOUNT_ORDERS) {
            EXPECT_EQ(cancel_at, all.size()) << "two cancels on disconnect";
            cancel_at = i;
        }
    }
    ASSERT_LT(cancel_at, all.size());
    EXPECT_EQ(all[cancel_at].uid, 101);
    EXPECT_GT(cancel_at, 1U) << "the cancel came before what the session sent first";

    Client again = connect();
    std::map<std::uint64_t, std::vector<std::int32_t>> answers;
    for (const wire::Ack& ack : acks_of(log_in(again, 1))) {
        answers[ack.client_seq].push_back(ack.result);
    }
    const std::int32_t cut = code(GatewayResult::DISCONNECTED);
    EXPECT_EQ(answers, (std::map<std::uint64_t, std::vector<std::int32_t>>{
                           {1, {kSuccess}}, {2, {kSuccess}}, {3, {cut}}, {4, {cut}}, {5, {cut}}}));
}

TEST_F(CancelOnDisconnect, WhatWasReadButNotYetSubmittedIsAnsweredDisconnected) {
    GatewayConfig config = config_of(16, true);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    fill_queue_leaving(a, 2);
    ASSERT_TRUE(h->held(a.handle));
    h->set_ring(1'024);
    h->turn();
    EXPECT_FALSE(h->held(a.handle));
    EXPECT_EQ(h->waiting(), 0U);
    EXPECT_EQ(seqs_of(in_core(), 1), one_to(static_cast<std::int64_t>(kQueue) - 1));

    h->hang_up(a.handle);
    const std::vector<OrderCommand> seen = in_core();
    EXPECT_EQ(seqs_of(seen, 1), one_to(static_cast<std::int64_t>(kQueue) - 1))
        << "a command read before the disconnect reached the core after it";
    ASSERT_EQ(seen.size(), kQueue);
    EXPECT_TRUE(seen.back().command == OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(seen.back().uid, 101);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::DISCONNECTED)], 2U);

    Client again = connect();
    std::vector<std::uint64_t> told;
    for (const wire::Ack& ack : acks_of(log_in(again, 1))) {
        EXPECT_EQ(ack.result, code(GatewayResult::DISCONNECTED));
        told.push_back(ack.client_seq);
    }
    EXPECT_EQ(told, (std::vector<std::uint64_t>{kQueue, kQueue + 1}));
}

TEST_F(CancelOnDisconnect, AHeldConnectionThatDropsLeavesNoneHeld) {
    GatewayConfig config = config_of(16, true);
    config.session_queue = kQueue;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    fill_queue(a);
    ASSERT_TRUE(h->held(a.handle));
    h->hang_up(a.handle);
    EXPECT_EQ(h->counters().refused_by[place(GatewayResult::DISCONNECTED)], kQueue - 1);
    EXPECT_EQ(h->waiting(), 1U) << "the cancel on disconnect waits for the ring's room";

    cancels(b, 2);
    h->set_ring(10);
    h->turn();
    const std::vector<OrderCommand> seen = in_core();
    ASSERT_EQ(seen.size(), 3U);
    EXPECT_TRUE(seen[0].command == OrderCommandType::CANCEL_ACCOUNT_ORDERS);
    EXPECT_EQ(seen[0].uid, 101);
    EXPECT_EQ(seqs_of(seen, 2), one_to(2));
    EXPECT_EQ(h->waiting(), 0U);
    h->answer(seen.size());
    h->turn();
    EXPECT_FALSE(h->held(b.handle));
    EXPECT_EQ(acks_of(frames(b)).size(), 2U);
}

template <class F>
bool within(std::chrono::milliseconds limit, F done) {
    const auto until = std::chrono::steady_clock::now() + limit;
    while (!done()) {
        if (std::chrono::steady_clock::now() >= until) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    return true;
}

class HeldRing {
public:
    static constexpr std::int64_t kAccount = 101;

    HeldRing() {
        core.set_results_handler([this](const OrderCommand& cmd, const core::EventPoolView&) {
            if (cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS && cmd.uid == kAccount) {
                cancelled.store(true);
            }
            while (held.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds{1});
            }
        });
        core.start();
    }
    ~HeldRing() {
        let_go();
        gateway.stop(0);
        core.stop();
    }
    HeldRing(const HeldRing&) = delete;
    HeldRing& operator=(const HeldRing&) = delete;

    [[nodiscard]] bool cancel_waiting() {
        const auto slots = static_cast<std::int64_t>(core.pipeline_config().ring_buffer_size);
        filler = std::thread{[this, slots] {
            OrderCommand nop{};
            nop.command = OrderCommandType::NOP;
            for (std::int64_t i = 0; i < slots + 32; ++i) {
                core.submit_service(nop);
            }
        }};
        if (!within(std::chrono::seconds{10},
                    [&] { return core.claimed() - core.answered() >= slots; })) {
            ADD_FAILURE() << "the ring did not fill";
            return false;
        }
        std::string error;
        if (!gateway.start(core, 1, error)) {
            ADD_FAILURE() << error;
            return false;
        }
        return within(std::chrono::seconds{10}, [&] {
            const GatewayCounters c = gateway.counters();
            return c.cancels_absent == 1 && c.commands_waiting == 1;
        });
    }

    void let_go() {
        held.store(false);
        if (filler.joinable()) {
            filler.join();
        }
    }

    std::atomic<bool> held{true};
    std::atomic<bool> cancelled{false};
    core::PipelinedExchangeCore core{
        core::ExchangeCoreConfig{},
        core::PipelineConfig{.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
    Gateway gateway{[] {
        GatewayConfig config;
        config.address = "127.0.0.1";
        config.port = 0;
        config.sessions.push_back(session_of(1, true));
        config.absent_cancel_ms = 1;
        return config;
    }()};
    std::thread filler;
};

TEST_F(CancelOnDisconnect, StopTakingReturnsOnlyOnceTheGatewaysOwnCancelIsSubmitted) {
    HeldRing r;
    ASSERT_TRUE(r.cancel_waiting());
    std::atomic<std::int64_t> claimed_then{-1};
    auto stopped = std::async(std::launch::async, [&r, &claimed_then] {
        const bool quiet = r.gateway.stop_taking(std::chrono::seconds{5});
        claimed_then.store(r.core.claimed());
        return quiet;
    });
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds{300}), std::future_status::timeout)
        << "stop_taking returned while the gateway's own cancel still waited for the ring";
    EXPECT_FALSE(r.cancelled.load());

    r.held.store(false);
    EXPECT_TRUE(stopped.get()) << "the cancel was submitted within the wait";
    r.let_go();
    ASSERT_TRUE(r.core.await(claimed_then.load()));
    EXPECT_TRUE(r.cancelled.load())
        << "the sequence claimed when stop_taking returned covers the gateway's own cancel";
    EXPECT_EQ(r.gateway.counters().cancels_unsent, 0U);
}

TEST_F(CancelOnDisconnect, AStopTakingWaitThatRunsOutSubmitsNothingAfterIt) {
    HeldRing r;
    ASSERT_TRUE(r.cancel_waiting());
    EXPECT_FALSE(r.gateway.stop_taking(std::chrono::milliseconds{300}))
        << "the ring had no room for the cancel within the wait";
    EXPECT_TRUE(within(std::chrono::seconds{5}, [&r] {
        return r.gateway.counters().cancels_unsent == 1;
    })) << "the cancel left when the wait ran out is counted unsent";

    r.let_go();
    std::this_thread::sleep_for(std::chrono::milliseconds{200});
    ASSERT_TRUE(r.core.await(r.core.claimed()));
    EXPECT_FALSE(r.cancelled.load()) << "a cancel went to the core after stop_taking returned";
    EXPECT_EQ(r.gateway.counters().cancels_unsent, 1U);
}

TEST_F(SubmitFailure, ARefusingCoreAnswersTheRoundNotServingWithoutCorruption) {
    GatewayConfig config = config_of(16, true);
    // Sixteen answers fill a connection's buffer, so answering the round drops session 1.
    config.send_buffer_kb = 1;
    start(std::move(config));
    Client a = logged_in(1);
    Client b = logged_in(2);
    h->set_refusing(true);
    cancels(a, 40);
    cancels(b, 3);
    h->turn();

    EXPECT_TRUE(h->closed(a.handle));
    const GatewayCounters counters = h->counters();
    EXPECT_EQ(counters.dropped_slow, 1U);
    EXPECT_EQ(counters.cancels_on_disconnect, 1U);
    EXPECT_EQ(counters.refused_by[place(GatewayResult::NOT_SERVING)], 43U);
    EXPECT_EQ(counters.cancels_unsent, 1U);
    EXPECT_EQ(counters.commands, 0U);
    EXPECT_TRUE(h->submitted().empty());
    EXPECT_EQ(h->waiting(), 0U);
    const std::vector<wire::Ack> b_acks = acks_of(frames(b));
    ASSERT_EQ(b_acks.size(), 3U);
    for (std::size_t i = 0; i < b_acks.size(); ++i) {
        EXPECT_EQ(b_acks[i].client_seq, i + 1);
        EXPECT_EQ(b_acks[i].result, code(GatewayResult::NOT_SERVING));
    }

    Client again = connect();
    const std::vector<Frame> got = log_in(again, 1, wire::kVersion, 0, a.first_out + 29);
    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(accepted->next_out_seq, a.first_out + 40);
    EXPECT_EQ(accepted->replay_from, a.first_out + 30);
    const std::vector<wire::Ack> a_acks = acks_of(got);
    ASSERT_EQ(a_acks.size(), 10U);
    for (std::size_t i = 0; i < a_acks.size(); ++i) {
        EXPECT_EQ(a_acks[i].client_seq, i + 31);
        EXPECT_EQ(a_acks[i].result, code(GatewayResult::NOT_SERVING));
    }
    EXPECT_FALSE(h->closed(again.handle));
}

TEST_F(Login, AVersionInTheRangeIsAccepted) {
    start(config_of(16));
    for (std::uint32_t version = wire::kOldestVersion; version <= wire::kVersion; ++version) {
        Client c = connect();
        const std::vector<Frame> got = log_in(c, 1, static_cast<std::uint16_t>(version));
        ASSERT_FALSE(got.empty()) << version;
        const auto accepted = wire::as<wire::LoginAccepted>(got.front());
        ASSERT_TRUE(accepted.has_value()) << "version " << version << " refused";
        EXPECT_EQ(accepted->session, 1U);
        cancels(c, 1);
        h->turn();
        EXPECT_FALSE(h->submitted().empty());
        h->answer(h->submitted().size());
        h->hang_up(c.handle);
    }
}

TEST_F(Login, AVersionOutsideIsRefusedNamingTheRange) {
    start(config_of(16));
    const std::array<std::uint16_t, 4> outside{
        0, static_cast<std::uint16_t>(wire::kOldestVersion - 1),
        static_cast<std::uint16_t>(wire::kVersion + 1), 0xFFFF};
    for (const std::uint16_t version : outside) {
        Client c = connect();
        const std::vector<Frame> got = log_in(c, 1, version);
        ASSERT_EQ(got.size(), 1U) << version;
        const auto rejected = wire::as<wire::LoginRejected>(got.front());
        ASSERT_TRUE(rejected.has_value()) << "version " << version << " accepted";
        EXPECT_EQ(rejected->result, code(GatewayResult::VERSION));
        EXPECT_EQ(rejected->newest, wire::kVersion);
        EXPECT_EQ(rejected->oldest, wire::kOldestVersion);
        EXPECT_TRUE(h->closed(c.handle));
    }
    EXPECT_EQ(h->counters().logins_refused_by[place(GatewayResult::VERSION)], outside.size());
    Client c = connect();
    const std::vector<Frame> got = log_in(c, 1, wire::kVersion, 0, 0, 9);
    ASSERT_EQ(got.size(), 1U);
    const auto rejected = wire::as<wire::LoginRejected>(got.front());
    ASSERT_TRUE(rejected.has_value());
    EXPECT_EQ(rejected->result, code(GatewayResult::LOGIN_REFUSED));
    EXPECT_EQ(rejected->newest, wire::kVersion);
    EXPECT_EQ(rejected->oldest, wire::kOldestVersion);
    EXPECT_EQ(h->counters().logins, 0U);
}

TEST_F(Login, UnknownCapabilitiesAreNotGranted) {
    start(config_of(16));
    Client c = connect();
    const std::vector<Frame> got = log_in(c, 1, wire::kVersion, 0xFFFF);
    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(wire::granted(*accepted), wire::kKnownCapabilities);
    EXPECT_EQ(accepted->flags
                  & ~(wire::kLoginGap
                      | (std::uint32_t{wire::kKnownCapabilities} << wire::kCapabilitiesShift)),
              0U);
}

TEST_F(Login, AGapIsAFlagAndGrantsNoCapability) {
    start(config_of(16));
    Client c = connect();
    // A `last_seen` this start never reached: the gap is flagged in bits 0-15.
    const std::vector<Frame> got = log_in(c, 1, wire::kVersion, 0xFFFF, 1'000);
    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value());
    EXPECT_NE(accepted->flags & wire::kLoginGap, 0U);
    EXPECT_EQ(wire::granted(*accepted), wire::kKnownCapabilities);
    // granted() reads bits 16-31 alone, whatever the flags below them.
    const wire::LoginAccepted both{.flags = (std::uint32_t{0x0005} << wire::kCapabilitiesShift)
                                            | wire::kLoginGap};
    EXPECT_EQ(wire::granted(both), std::uint16_t{0x0005});
}

TEST_F(Login, AClientAskingNoneGetsFlagsAsBefore) {
    start(config_of(16));
    Client c = connect();
    const std::vector<Frame> got = log_in(c, 1, wire::kVersion, 0);
    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value());
    EXPECT_EQ(accepted->flags, 0U);
    EXPECT_EQ(wire::granted(*accepted), std::uint16_t{0});
    cancels(c, 1);
    h->turn();
    ASSERT_EQ(h->submitted().size(), 1U);
    EXPECT_EQ(h->submitted().front().session_id, 1);
}

constexpr std::size_t kRoundAnswers = 4'096;
constexpr std::size_t kAckBytes = wire::kFrameLength<wire::Ack>;

class AnswersAside : public HarnessTest {
protected:
    Client burst_of(std::size_t count) {
        h->set_ring(1'000'000);
        Client a = logged_in(1);
        cancels(a, count);
        h->turn();
        EXPECT_EQ(in_core().size(), count);
        return a;
    }
};

TEST_F(AnswersAside, ASpillLargerThanTheSendBufferReachesItsSessionOverRoundsInOrder) {
    constexpr std::size_t kAnswers = 20'000;
    GatewayConfig config = config_of(16);
    config.answer_queue = 16;
    config.send_buffer_kb = 512;
    config.resend_messages = kAnswers;
    start(std::move(config));
    Client a = burst_of(kAnswers);
    ASSERT_GT(kAnswers * kAckBytes, std::size_t{512} * 1024);
    h->answer(kAnswers);
    EXPECT_EQ(h->counters().answers_aside, kAnswers - 16);

    std::vector<wire::Ack> got;
    int turns = 0;
    while (got.size() < kAnswers && turns < 100) {
        h->turn();
        ++turns;
        ASSERT_FALSE(h->closed(a.handle)) << "a session that reads was dropped at turn " << turns;
        const std::vector<std::byte> bytes = h->received(a.handle);
        EXPECT_LE(bytes.size(), std::size_t{512} * 1024) << "turn " << turns;
        const std::vector<wire::Ack> now = acks_of(split(bytes));
        EXPECT_LE(now.size(), kRoundAnswers) << "turn " << turns;
        got.insert(got.end(), now.begin(), now.end());
    }
    EXPECT_GT(turns, 1) << "the whole spill went out in one round";
    EXPECT_EQ(h->counters().dropped_slow, 0U);
    EXPECT_EQ(h->counters().answers_aside, 0U);
    ASSERT_EQ(got.size(), kAnswers);
    for (std::size_t i = 0; i < got.size(); ++i) {
        EXPECT_EQ(got[i].client_seq, i + 1) << i;
        EXPECT_EQ(got[i].out_seq, a.first_out + i) << i;
        EXPECT_EQ(got[i].result, kSuccess) << i;
    }
}

TEST_F(AnswersAside, ASessionThatReadsNothingIsStillDroppedByItsOwnBuffer) {
    constexpr std::size_t kAnswers = 20'000;
    GatewayConfig config = config_of(16);
    config.answer_queue = 16;
    config.send_buffer_kb = 512;
    start(std::move(config));
    Client b = logged_in(2);
    Client a = burst_of(kAnswers);
    h->socket_room(a.handle, 0);
    h->answer(kAnswers);
    for (int turn = 0; turn < 20 && !h->closed(a.handle); ++turn) {
        h->turn();
    }
    EXPECT_TRUE(h->closed(a.handle));
    EXPECT_EQ(h->counters().dropped_slow, 1U);
    EXPECT_FALSE(h->closed(b.handle));
    cancels(b, 1);
    h->turn();
    EXPECT_EQ(seqs_of(in_core(), 2), (std::vector<std::int64_t>{1}));
}

TEST_F(AnswersAside, OrdersAreRefusedUntilHalfTheLimitIsLeftAsTheRoundsTakeTheRest) {
    constexpr std::size_t kAnswers = 20'000;
    constexpr std::size_t kLimit = 8'192;
    GatewayConfig config = config_of(16);
    config.answer_queue = 16;
    config.answer_spill_limit = kLimit;
    config.resend_messages = kAnswers;
    start(std::move(config));
    Client b = logged_in(2);
    Client a = burst_of(kAnswers);
    h->answer(kAnswers);
    const auto refused = [this] {
        return h->counters().refused_by[place(GatewayResult::OVERLOADED)];
    };

    bool behind = false;
    std::uint64_t refusals = 0;
    std::vector<std::int64_t> reached;
    int turn = 0;
    for (; turn < 40; ++turn) {
        const std::size_t aside = h->counters().answers_aside;
        orders(b, 1);
        if (behind) {
            ++refusals;
        } else {
            reached.push_back(static_cast<std::int64_t>(b.seq));
        }
        cancels(b, 1);
        reached.push_back(static_cast<std::int64_t>(b.seq));
        h->turn();
        if (!behind && aside >= kLimit) {
            behind = true;
        } else if (behind && aside <= kLimit / 2) {
            behind = false;
        }
        EXPECT_EQ(refused(), refusals) << "turn " << turn << ", " << aside << " aside";
        const std::size_t left = h->counters().answers_aside;
        EXPECT_LE(aside - left, kRoundAnswers) << "a round took more than its answers";
        if (turn == 0) {
            EXPECT_GT(left, 0U) << "the first round took everything aside at once";
        }
        if (aside == 0 && !behind) {
            break;
        }
    }
    ASSERT_LT(turn, 40) << "the answers aside never ran out";
    EXPECT_GT(refusals, 1U) << "orders were refused for more than one round";
    EXPECT_EQ(h->counters().answers_behind, 1U);
    EXPECT_EQ(acks_of(frames(a)).size(), kAnswers);
    EXPECT_EQ(seqs_of(in_core(), 2), reached);
}

class Replay : public HarnessTest {
protected:
    static constexpr std::size_t kRoom = 1'000;
    static constexpr std::size_t kBufferKb = 4;

    std::vector<std::byte> partial;

    static GatewayConfig small_buffer(std::size_t resend_messages = 1'024) {
        GatewayConfig config = config_of(16);
        config.send_buffer_kb = kBufferKb;
        config.resend_messages = resend_messages;
        return config;
    }

    std::vector<Frame> read_some(const Client& c) {
        const std::vector<std::byte> bytes = h->received(c.handle);
        partial.insert(partial.end(), bytes.begin(), bytes.end());
        std::vector<Frame> out;
        std::size_t at = 0;
        while (true) {
            const wire::Next next =
                wire::next_frame(std::span<const std::byte>{partial}.subspan(at));
            if (next.kind != wire::Next::Kind::FRAME) {
                EXPECT_NE(next.kind, wire::Next::Kind::MALFORMED);
                break;
            }
            out.emplace_back(partial.begin() + static_cast<std::ptrdiff_t>(at),
                             partial.begin() + static_cast<std::ptrdiff_t>(at + next.length));
            at += next.length;
        }
        partial.erase(partial.begin(), partial.begin() + static_cast<std::ptrdiff_t>(at));
        return out;
    }

    void read_until(const Client& c, std::vector<Frame>& got, std::size_t numbered) {
        for (int turn = 0; turn < 2'000 && numbered_in(got).size() < numbered; ++turn) {
            ASSERT_FALSE(h->closed(c.handle)) << "dropped at turn " << turn;
            h->socket_room(c.handle, kRoom);
            h->turn();
            const std::vector<Frame> now = read_some(c);
            got.insert(got.end(), now.begin(), now.end());
        }
        ASSERT_EQ(numbered_in(got).size(), numbered);
    }

    static std::vector<std::pair<wire::Ack, bool>> numbered_in(const std::vector<Frame>& frames) {
        std::vector<std::pair<wire::Ack, bool>> out;
        for (const Frame& frame : frames) {
            if (const auto ack = wire::as<wire::Ack>(frame)) {
                const bool again = (wire::header_of(frame.data()).flags & wire::kSentAgain) != 0;
                out.emplace_back(*ack, again);
            }
        }
        return out;
    }

    std::uint64_t history(std::size_t count) {
        Client a = logged_in(1);
        cancels(a, count);
        h->turn();
        EXPECT_EQ(in_core().size(), count);
        h->hang_up(a.handle);
        h->answer(count);
        h->turn();
        return a.first_out;
    }

    void send_login(const Client& c, std::uint64_t last_seen = 0) {
        h->send(c.handle, bytes_of(wire::Login{
                              .version = wire::kVersion,
                              .capabilities = 0,
                              .session = 1,
                              .proof = wire::login_proof(key_of(1), c.challenge, 1, last_seen),
                              .last_seen = last_seen}));
        h->turn();
    }

    Client answered(std::size_t count) {
        Client a = logged_in(1);
        cancels(a, count);
        h->turn();
        while (!h->submitted().empty()) {
            h->answer(std::min<std::size_t>(h->submitted().size(), 50));
            h->turn();
        }
        EXPECT_EQ(acks_of(frames(a)).size(), count);
        return a;
    }
};

TEST_F(Replay, AWindowLargerThanTheSendBufferGoesOutAfterLoginAcceptedAsTheClientReads) {
    constexpr std::size_t kHeld = 500; // 32,000 bytes against a buffer of 4,096
    start(small_buffer());
    const std::uint64_t first = history(kHeld);
    ASSERT_GT(kHeld * kAckBytes, kBufferKb * 1024);

    Client c = connect();
    h->socket_room(c.handle, kRoom);
    send_login(c);
    std::vector<Frame> got = read_some(c);
    read_until(c, got, kHeld);

    ASSERT_FALSE(got.empty());
    const auto accepted = wire::as<wire::LoginAccepted>(got.front());
    ASSERT_TRUE(accepted.has_value()) << "the first frame is not LOGIN_ACCEPTED";
    EXPECT_EQ(accepted->replay_from, first);
    EXPECT_EQ(accepted->next_out_seq, first + kHeld);
    EXPECT_EQ(accepted->flags & wire::kLoginGap, 0U);
    const auto numbered = numbered_in(got);
    for (std::size_t i = 0; i < numbered.size(); ++i) {
        EXPECT_EQ(numbered[i].first.out_seq, first + i) << i;
        EXPECT_EQ(numbered[i].first.client_seq, i + 1) << i;
        EXPECT_TRUE(numbered[i].second) << "message " << i << " not marked as sent again";
    }
    EXPECT_EQ(got.size(), numbered.size() + 1) << "something but the replay came";
    EXPECT_FALSE(h->closed(c.handle));
    EXPECT_EQ(h->counters().dropped_slow, 0U);
    EXPECT_EQ(h->counters().resent, kHeld);
}

TEST_F(Replay, ASocketThatTakesEverythingGetsTheWholeWindowInOneFlush) {
    // Writes never block, so no EPOLLOUT comes: the flush tops the buffer up until the replay ends.
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    const std::uint64_t first = history(kHeld);
    Client c = connect();
    h->socket_room(c.handle, std::size_t{1} << 30);
    send_login(c);
    std::vector<Frame> got = read_some(c);
    for (int turn = 0; turn < 3; ++turn) {
        h->turn();
        const std::vector<Frame> now = read_some(c);
        got.insert(got.end(), now.begin(), now.end());
    }

    const auto numbered = numbered_in(got);
    ASSERT_EQ(numbered.size(), kHeld) << "the replay stopped at a buffer's worth";
    EXPECT_EQ(numbered.front().first.out_seq, first);
    EXPECT_EQ(numbered.back().first.out_seq, first + kHeld - 1);
    EXPECT_FALSE(h->closed(c.handle));
    EXPECT_EQ(h->counters().resent, kHeld);
}

TEST_F(Replay, WhatIsNumberedDuringAReplayFollowsItUnflagged) {
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    const std::uint64_t first = history(kHeld);
    Client c = connect();
    h->socket_room(c.handle, kRoom);
    send_login(c);
    std::vector<Frame> got = read_some(c);
    for (int turn = 0; turn < 3; ++turn) {
        h->socket_room(c.handle, kRoom);
        h->turn();
        const std::vector<Frame> now = read_some(c);
        got.insert(got.end(), now.begin(), now.end());
    }
    ASSERT_LT(numbered_in(got).size(), kHeld) << "the replay was over before the test began";
    c.seq = kHeld;
    cancels(c, 3);
    h->turn();
    ASSERT_EQ(in_core().size(), 3U);
    h->answer(3);
    const std::vector<Frame> now = read_some(c);
    got.insert(got.end(), now.begin(), now.end());
    read_until(c, got, kHeld + 3);

    const auto numbered = numbered_in(got);
    for (std::size_t i = 0; i < numbered.size(); ++i) {
        EXPECT_EQ(numbered[i].first.out_seq, first + i) << i;
        EXPECT_EQ(numbered[i].first.client_seq, i + 1) << i;
        EXPECT_EQ(numbered[i].second, i < kHeld) << "message " << i;
    }
    EXPECT_EQ(h->counters().dropped_slow, 0U);
}

TEST_F(Replay, AResendLargerThanTheSendBufferGoesOutTheSameWay) {
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    Client a = answered(kHeld);
    h->socket_room(a.handle, kRoom);
    h->send(a.handle, bytes_of(wire::Resend{.from = a.first_out}));
    h->turn();
    std::vector<Frame> got = read_some(a);
    read_until(a, got, kHeld);

    const auto numbered = numbered_in(got);
    for (std::size_t i = 0; i < numbered.size(); ++i) {
        EXPECT_EQ(numbered[i].first.out_seq, a.first_out + i) << i;
        EXPECT_TRUE(numbered[i].second) << i;
    }
    EXPECT_FALSE(h->closed(a.handle));
    EXPECT_EQ(h->counters().dropped_slow, 0U);
    EXPECT_EQ(h->counters().resend_requests, 1U);
    EXPECT_EQ(h->counters().resent, kHeld);
}

TEST_F(Replay, AResendDuringAReplayGoesBackToItsFrom) {
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    Client a = answered(kHeld);
    h->socket_room(a.handle, kRoom);
    h->send(a.handle, bytes_of(wire::Resend{.from = a.first_out + 400}));
    h->turn();
    std::vector<Frame> got = read_some(a);
    h->socket_room(a.handle, kRoom);
    h->turn();
    const std::vector<Frame> some = read_some(a);
    got.insert(got.end(), some.begin(), some.end());
    const std::size_t before = numbered_in(got).size();
    ASSERT_LT(before, 100U) << "the first replay was over before the second RESEND";
    h->send(a.handle, bytes_of(wire::Resend{.from = a.first_out + 100}));
    h->turn();
    for (int turn = 0; turn < 10; ++turn) {
        h->socket_room(a.handle, std::size_t{1} << 30);
        h->turn();
        const std::vector<Frame> now = read_some(a);
        got.insert(got.end(), now.begin(), now.end());
    }
    const auto numbered = numbered_in(got);
    std::size_t first_part = 0;
    while (first_part < numbered.size()
           && numbered[first_part].first.out_seq == a.first_out + 400 + first_part) {
        ++first_part;
    }
    EXPECT_GE(first_part, before);
    EXPECT_LT(first_part, 100U) << "the first replay was finished, not cut short";
    ASSERT_EQ(numbered.size(), first_part + 400);
    for (std::size_t i = first_part; i < numbered.size(); ++i) {
        EXPECT_EQ(numbered[i].first.out_seq, a.first_out + 100 + (i - first_part)) << i;
    }
    for (const auto& [ack, again] : numbered) {
        EXPECT_TRUE(again) << ack.out_seq;
    }
    EXPECT_FALSE(h->closed(a.handle));
    EXPECT_EQ(h->counters().dropped_slow, 0U);
    EXPECT_EQ(h->counters().resend_requests, 2U);
}

TEST_F(Replay, AClientOvertakenByItsHeldWindowIsDroppedAsSlow) {
    constexpr std::size_t kHeld = 64;
    start(small_buffer(kHeld));
    history(kHeld);
    Client c = connect();
    h->socket_room(c.handle, 0);
    send_login(c);
    for (int turn = 0; turn < 3; ++turn) {
        h->turn();
    }
    EXPECT_FALSE(h->closed(c.handle));
    EXPECT_EQ(h->counters().dropped_slow, 0U);

    c.seq = kHeld;
    cancels(c, 100);
    h->turn();
    ASSERT_EQ(in_core().size(), 100U);
    h->answer(100);
    h->turn();
    EXPECT_TRUE(h->closed(c.handle));
    EXPECT_EQ(h->counters().dropped_slow, 1U);
}

TEST_F(Replay, ALogoutInTheMiddleOfAReplayNamesTheLastMessageSent) {
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    const std::uint64_t first = history(kHeld);
    Client c = connect();
    h->socket_room(c.handle, kRoom);
    send_login(c);
    std::vector<Frame> got = read_some(c);
    h->socket_room(c.handle, kRoom);
    h->turn();
    const std::vector<Frame> some = read_some(c);
    got.insert(got.end(), some.begin(), some.end());
    h->send(c.handle, bytes_of(wire::Logout{}));
    h->turn();
    for (int turn = 0; turn < 50; ++turn) {
        h->socket_room(c.handle, std::size_t{1} << 30);
        h->turn();
        const std::vector<Frame> now = read_some(c);
        got.insert(got.end(), now.begin(), now.end());
    }

    std::optional<wire::LoggedOut> logged_out;
    std::uint64_t last = 0;
    std::size_t after = 0;
    for (const Frame& frame : got) {
        if (const auto out = wire::as<wire::LoggedOut>(frame)) {
            logged_out = *out;
        } else if (const auto ack = wire::as<wire::Ack>(frame)) {
            if (logged_out) {
                ++after;
            } else {
                EXPECT_EQ(ack->out_seq, last == 0 ? first : last + 1) << "a gap in the replay";
                last = ack->out_seq;
            }
        }
    }
    ASSERT_TRUE(logged_out.has_value());
    ASSERT_NE(last, 0U);
    EXPECT_LT(last, first + kHeld - 1) << "the replay was over before the logout";
    EXPECT_EQ(logged_out->out_seq, last);
    EXPECT_EQ(after, 0U);
    EXPECT_TRUE(h->closed(c.handle));
}

TEST_F(Replay, NoHeartbeatInTheMiddleOfAReplay) {
    constexpr std::size_t kHeld = 500;
    start(small_buffer());
    const std::uint64_t first = history(kHeld);
    Client c = connect();
    h->socket_room(c.handle, kRoom);
    send_login(c);
    std::vector<Frame> got = read_some(c);
    h->socket_room(c.handle, 0);
    h->advance(3 * 1'000 * kMs);
    read_until(c, got, kHeld);
    for (const Frame& frame : got) {
        EXPECT_FALSE(wire::as<wire::Heartbeat>(frame).has_value()) << "a heartbeat in the replay";
    }
    h->socket_room(c.handle, std::size_t{1} << 30);
    h->advance(2 * 1'000 * kMs);
    const std::vector<Frame> later = read_some(c);
    ASSERT_FALSE(later.empty());
    const auto heartbeat = wire::as<wire::Heartbeat>(later.back());
    ASSERT_TRUE(heartbeat.has_value());
    EXPECT_EQ(heartbeat->out_seq, first + kHeld - 1);
    EXPECT_FALSE(h->closed(c.handle));
}

struct AuthSeen {
    std::string what;
    std::uint32_t session = 0;
    std::int64_t account = 0;
    std::string address;
    std::string reason;
};

class AccountChange : public HarnessTest {
protected:
    std::vector<AuthSeen> told;

    GatewayConfig account_config() {
        GatewayConfig config = config_of(16);
        SessionConfig copy = session_of(4, false);
        copy.account = 0;
        copy.role = SessionRole::DROP_COPY;
        config.sessions.push_back(copy);
        config.on_auth = [this](const AuthEvent& event) {
            told.push_back(AuthSeen{.what = std::string{event.what},
                                    .session = event.session,
                                    .account = event.account,
                                    .address = std::string{event.address},
                                    .reason = std::string{event.reason}});
        };
        return config;
    }

    [[nodiscard]] std::vector<AuthSeen> told_as(std::string_view what) const {
        std::vector<AuthSeen> out;
        for (const AuthSeen& event : told) {
            if (event.what == what) {
                out.push_back(event);
            }
        }
        return out;
    }

    void answer_one_own_two_foreign(Client& a) {
        orders(a, 3);
        h->turn();
        ASSERT_EQ(in_core().size(), 3U);
        h->answer(1);
        h->answer(2, [](OrderCommand& cmd) { cmd.uid = 999; });
        h->turn();
    }
};

TEST_F(AccountChange, AnotherAccountsMessagesAreWithheldCountedAndLoggedOnce) {
    start(account_config());
    Client a = logged_in(1);
    Client copy = logged_in(4);
    answer_one_own_two_foreign(a);

    const std::vector<wire::Ack> own = acks_of(frames(a));
    ASSERT_EQ(own.size(), 1U) << "only the session's own account's ACK reaches it";
    EXPECT_EQ(own[0].account, 101);
    EXPECT_EQ(h->counters().withheld, 2U);
    const std::vector<AuthSeen> changed = told_as("session_account_changed");
    ASSERT_EQ(changed.size(), 1U) << "the first withheld is logged, not each";
    EXPECT_EQ(changed[0].session, 1U);
    EXPECT_EQ(changed[0].account, 101);
    EXPECT_NE(changed[0].reason.find("999"), std::string::npos) << changed[0].reason;
    EXPECT_EQ(acks_of(frames(copy)).size(), 3U);
    const std::string text = h->gateway().metrics_text();
    EXPECT_NE(text.find("# TYPE oeme_gateway_messages_withheld_total counter\n"
                        "oeme_gateway_messages_withheld_total 2\n"),
              std::string::npos)
        << text;
    EXPECT_FALSE(h->closed(a.handle)) << "the session is served, only the messages are withheld";
}

TEST_F(AccountChange, MessagesOfTheSessionsOwnAccountAreNeverWithheld) {
    start(account_config());
    Client a = logged_in(1);
    orders(a, 3);
    h->turn();
    h->answer(3);
    h->turn();
    EXPECT_EQ(acks_of(frames(a)).size(), 3U);
    EXPECT_EQ(h->counters().withheld, 0U);
    EXPECT_TRUE(told_as("session_account_changed").empty());
}

TEST_F(AccountChange, AHistoryRequestSendsAgainOnlyTheSessionsOwnAccountsMessages) {
    start(account_config());
    Client a = logged_in(1);
    answer_one_own_two_foreign(a);
    static_cast<void>(frames(a));
    h->send(a.handle, bytes_of(wire::HistoryRequest{.request = 7, .since = 0}));
    h->turn();
    ASSERT_EQ(in_core().size(), 1U);
    h->answer(1);
    h->turn();
    const std::vector<Frame> got = frames(a);
    std::size_t again = 0;
    std::optional<wire::RequestDone> done;
    for (const Frame& frame : got) {
        if (const auto ack = wire::as<wire::Ack>(frame)) {
            EXPECT_EQ(ack->account, 101) << "another account's message sent again";
            EXPECT_NE(wire::header_of(frame.data()).flags & wire::kSentAgain, 0);
            ++again;
        }
        if (const auto last = wire::as<wire::RequestDone>(frame)) {
            done = last;
        }
    }
    EXPECT_EQ(again, 1U);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->request, 7U);
    EXPECT_EQ(done->count, 1U) << "what was passed over is not counted";
}

/// Mirrors gateway.cpp's kMostWaiting.
constexpr std::size_t kWaitingSlots = 1'024;

class Waiting : public HarnessTest {
protected:
    std::vector<AuthSeen> told;

    static GatewayConfig roomy() {
        GatewayConfig config = config_of(16);
        config.waiting_per_address = 4 * kWaitingSlots;
        config.first_bytes_ms = 0;
        return config;
    }

    void speak(int handle) {
        const std::array<std::byte, 4> part{std::byte{48}, std::byte{0}, std::byte{0},
                                            std::byte{0}};
        h->send(handle, part);
    }

    std::vector<int> fill_slots() {
        std::vector<int> handles;
        for (std::size_t i = 0; i < kWaitingSlots; ++i) {
            const int handle = h->connect();
            EXPECT_GE(handle, 0) << "connection " << i << " was turned away";
            handles.push_back(handle);
            static_cast<void>(h->received(handle));
        }
        return handles;
    }

    void count_auth(GatewayConfig& config) {
        config.on_auth = [this](const AuthEvent& event) {
            told.push_back(AuthSeen{.what = std::string{event.what},
                                    .session = event.session,
                                    .account = event.account,
                                    .address = std::string{event.address},
                                    .reason = std::string{event.reason}});
        };
    }
};

TEST_F(Waiting, EverySlotTakenTheOldestSilentConnectionMakesRoomForANewOne) {
    start(roomy());
    const std::vector<int> handles = fill_slots();
    speak(handles[0]);
    h->turn();

    const int newcomer = h->connect();
    ASSERT_GE(newcomer, 0) << "a new connection was turned away though idle ones held slots";
    std::optional<wire::Challenge> challenge;
    const std::vector<Frame> got = split(h->received(newcomer));
    if (!got.empty()) {
        challenge = wire::as<wire::Challenge>(got.front());
    }
    EXPECT_TRUE(challenge.has_value()) << "the new connection is let in, its CHALLENGE sent";
    EXPECT_FALSE(h->closed(handles[0])) << "one that spoke keeps its slot";
    EXPECT_TRUE(h->closed(handles[1])) << "the oldest that sent nothing makes room";
    EXPECT_FALSE(h->closed(handles[2]));
    EXPECT_EQ(h->counters().evicted, 1U);
    EXPECT_EQ(h->counters().turned_away, 0U);
    EXPECT_GE(h->connect(), 0);
    EXPECT_TRUE(h->closed(handles[2]));
    EXPECT_EQ(h->counters().evicted, 2U);
    const std::string text = h->gateway().metrics_text();
    EXPECT_NE(text.find("# TYPE oeme_gateway_connections_evicted_total counter\n"
                        "oeme_gateway_connections_evicted_total 2\n"),
              std::string::npos)
        << text;
}

TEST_F(Waiting, EverySlotHeldByOneThatSpokeANewConnectionIsTurnedAway) {
    start(roomy());
    const std::vector<int> handles = fill_slots();
    for (const int handle : handles) {
        speak(handle);
    }
    h->turn();
    EXPECT_EQ(h->connect(), -1);
    EXPECT_EQ(h->counters().turned_away, 1U);
    EXPECT_EQ(h->counters().evicted, 0U);
    for (const int handle : handles) {
        EXPECT_FALSE(h->closed(handle)) << "a connection that spoke was closed for a new one";
    }
}

TEST_F(Waiting, AnAddressAtItsLimitIsTurnedAwayAndClosesNoSilentConnection) {
    GatewayConfig config = config_of(16);
    config.first_bytes_ms = 0;
    start(std::move(config));
    constexpr std::uint32_t kAddress = 0x0300'000AU;
    std::vector<int> handles;
    for (int i = 0; i < 16; ++i) {
        handles.push_back(h->connect(kAddress));
        ASSERT_GE(handles.back(), 0);
    }
    EXPECT_EQ(h->connect(kAddress), -1) << "the address's own limit comes first";
    EXPECT_EQ(h->counters().turned_away, 1U);
    EXPECT_EQ(h->counters().evicted, 0U);
    for (const int handle : handles) {
        EXPECT_FALSE(h->closed(handle));
    }
    EXPECT_GE(h->connect(kAddress + 1), 0) << "another address is let in";
}

TEST_F(Waiting, AConnectionThatSendsNothingIsClosedAfterFirstBytesAndOneThatSpokeAtTheLogin) {
    GatewayConfig config = config_of(16);
    count_auth(config);
    start(std::move(config));
    const int silent = h->connect();
    const int spoke = h->connect();
    ASSERT_GE(silent, 0);
    ASSERT_GE(spoke, 0);
    speak(spoke);
    h->turn();

    h->advance(999 * kMs);
    EXPECT_FALSE(h->closed(silent));
    h->advance(kMs);
    EXPECT_TRUE(h->closed(silent)) << "no byte within first_bytes_ms";
    EXPECT_FALSE(h->closed(spoke)) << "one that spoke waits for its login's time";
    EXPECT_EQ(h->counters().silent_closed, 1U);
    EXPECT_TRUE(told.empty()) << "a connection that said nothing is not an authentication event";

    h->advance(4'000 * kMs);
    EXPECT_TRUE(h->closed(spoke)) << "not logged in within login_timeout_ms";
    EXPECT_EQ(h->counters().silent_closed, 1U);
    ASSERT_EQ(told.size(), 1U);
    EXPECT_EQ(told[0].reason, "login_timeout");
    EXPECT_EQ(told[0].address, "127.0.0.1");
    const std::string text = h->gateway().metrics_text();
    EXPECT_NE(text.find("# TYPE oeme_gateway_connections_silent_closed_total counter\n"
                        "oeme_gateway_connections_silent_closed_total 1\n"),
              std::string::npos)
        << text;
}

TEST_F(Waiting, FirstBytesZeroLeavesASilentConnectionToTheLoginTimeout) {
    start(roomy());
    const int silent = h->connect();
    ASSERT_GE(silent, 0);
    h->advance(1'100 * kMs);
    EXPECT_FALSE(h->closed(silent));
    h->advance(3'900 * kMs);
    EXPECT_TRUE(h->closed(silent));
    EXPECT_EQ(h->counters().silent_closed, 0U);
}

TEST_F(Waiting, ALoggedInSessionIsNeverClosedForFirstBytes) {
    start(config_of(16));
    Client a = logged_in(1);
    h->advance(1'000 * kMs);
    h->advance(1'000 * kMs);
    EXPECT_FALSE(h->closed(a.handle));
    EXPECT_EQ(h->counters().silent_closed, 0U);
}

std::vector<std::byte> proxy_header_v6(const char* client) {
    std::vector<std::uint8_t> raw{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51,
                                  0x55, 0x49, 0x54, 0x0A, 0x21, 0x21, 0x00, 0x24};
    in6_addr address{};
    EXPECT_EQ(::inet_pton(AF_INET6, client, &address), 1) << client;
    std::array<std::uint8_t, 16> bytes{};
    std::memcpy(bytes.data(), &address, bytes.size());
    raw.insert(raw.end(), bytes.begin(), bytes.end());
    raw.insert(raw.end(), 15, std::uint8_t{0});
    raw.insert(raw.end(), {1, 0x13, 0x88, 0x23, 0x28});
    std::vector<std::byte> out;
    for (const std::uint8_t b : raw) {
        out.push_back(static_cast<std::byte>(b));
    }
    return out;
}

class Proxied : public Waiting {
protected:
    std::pair<int, std::optional<wire::Challenge>> through(const char* client) {
        const int handle = h->connect();
        EXPECT_GE(handle, 0);
        h->send(handle, proxy_header_v6(client));
        h->turn();
        const std::vector<Frame> got = split(h->received(handle));
        std::optional<wire::Challenge> challenge;
        if (!got.empty()) {
            challenge = wire::as<wire::Challenge>(got.front());
        }
        return {handle, challenge};
    }
};

TEST_F(Proxied, AnIpv6ClientIsCountedByItsSixtyFourWhateverItsInterfaceBits) {
    GatewayConfig config = config_of(16);
    config.proxy_protocol = true;
    config.waiting_per_address = 1;
    count_auth(config);
    start(std::move(config));

    const auto [first, first_in] = through("2001:db8:1:2::1");
    ASSERT_TRUE(first_in.has_value());
    const auto [second, second_in] = through("2001:db8:1:2:ffff:ffff:ffff:fffe");
    EXPECT_FALSE(second_in.has_value());
    EXPECT_TRUE(h->closed(second));
    EXPECT_EQ(h->counters().turned_away, 1U);
    const auto [third, third_in] = through("2001:db8:1:3::1");
    EXPECT_TRUE(third_in.has_value());
    EXPECT_FALSE(h->closed(third));

    Client c{.handle = first, .challenge = *first_in};
    static_cast<void>(log_in(c, 1, wire::kVersion, 0, 0, 9));
    const std::vector<AuthSeen> refused = [this] {
        std::vector<AuthSeen> out;
        for (const AuthSeen& event : told) {
            if (event.what == "session_login_refused") {
                out.push_back(event);
            }
        }
        return out;
    }();
    ASSERT_EQ(refused.size(), 1U);
    EXPECT_EQ(refused[0].address, "2001:db8:1:2::/64");
}

struct StartedGateway {
    StartedGateway() {
        core.start();
        std::string error;
        started = gateway.start(core, 1, error);
        EXPECT_TRUE(started) << error;
    }
    ~StartedGateway() {
        gateway.stop(0);
        core.stop();
    }
    StartedGateway(const StartedGateway&) = delete;
    StartedGateway& operator=(const StartedGateway&) = delete;

    core::PipelinedExchangeCore core{
        core::ExchangeCoreConfig{},
        core::PipelineConfig{.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
    Gateway gateway{[] {
        GatewayConfig config;
        config.address = "127.0.0.1";
        config.port = 0;
        config.sessions.push_back(session_of(1, false));
        return config;
    }()};
    bool started = false;
};

// The gateway runs tasks at its timer round, about every 50 ms.
TEST(GatewayTasks, AReloadToldNotDoneIsNeverDoneLater) {
    StartedGateway g;
    ASSERT_TRUE(g.started);
    std::vector<SessionConfig> sessions{session_of(1, false)};
    std::size_t known = 1;
    std::size_t given_up = 0;
    for (std::uint32_t id = 2; id <= 11; ++id) {
        sessions.push_back(session_of(id, false));
        const bool done = g.gateway.reload(sessions, std::chrono::milliseconds{0});
        if (done) {
            known = sessions.size();
        } else {
            ++given_up;
        }
        const auto view = g.gateway.sessions_now(std::chrono::seconds{5});
        ASSERT_TRUE(view.has_value());
        EXPECT_EQ(view->size(), known)
            << "the reload adding session " << id << " was told " << (done ? "" : "not ") << "done";
    }
    EXPECT_GT(given_up, 0U) << "every reload asked for no wait was done in time";
    EXPECT_NE(g.gateway.metrics_text().find("oeme_gateway_sessions_configured "
                                            + std::to_string(known) + "\n"),
              std::string::npos);
    EXPECT_TRUE(g.gateway.reload(sessions, std::chrono::seconds{5}));
    const auto view = g.gateway.sessions_now();
    ASSERT_TRUE(view.has_value());
    EXPECT_EQ(view->size(), sessions.size());
}

TEST(GatewayTasks, AGatewayNotStartedDoesNothingAndSaysSo) {
    GatewayConfig config;
    config.sessions.push_back(session_of(1, false));
    Gateway gateway{std::move(config)};
    EXPECT_FALSE(gateway.reload({session_of(1, false), session_of(2, false)},
                                std::chrono::milliseconds{100}));
    EXPECT_FALSE(gateway.sessions_now(std::chrono::milliseconds{100}).has_value());
    EXPECT_NE(gateway.metrics_text().find("oeme_gateway_sessions_configured 1\n"),
              std::string::npos);
}

} // namespace
} // namespace oeme::gateway
