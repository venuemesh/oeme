// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/admin.hpp"
#include "oeme/client/client.hpp"
#include "oeme/gateway/sessions.hpp"

#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/replication/replication.hpp"

#include "support/ports.hpp"
#include "support/running_node.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <string>
#include <initializer_list>
#include <limits>
#include <fstream>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::gateway {
namespace {

using namespace std::chrono_literals;
using client::Session;

constexpr std::int32_t kSymbol = 240;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kQuote = 15;
constexpr std::chrono::seconds kWait{30};

wire::Key key_of(std::uint8_t n) {
    wire::Key key{};
    key.fill(n);
    return key;
}

std::string hex(const wire::Key& key) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (const std::uint8_t b : key) {
        out += kDigits[b >> 4];
        out += kDigits[b & 15];
    }
    return out;
}

config::ReferenceData reference() {
    config::ReferenceData data;
    config::ReferenceSymbol spot;
    spot.spec = core::CoreSymbolSpecification{.base_scale_k = 1,
                                              .quote_scale_k = 1,
                                              .taker_fee = 2,
                                              .maker_fee = 1,
                                              .symbol_id = kSymbol,
                                              .base_currency = kBase,
                                              .quote_currency = kQuote};
    data.symbols.push_back(spot);
    data.account_classes.push_back(config::ReferenceAccountClass{.id = 7, .mode = "CANCEL_ONLY"});
    data.accounts.push_back(config::ReferenceAccounts{.uid = 100, .count = 4});
    for (const std::int32_t currency : {kBase, kQuote}) {
        data.deposits.push_back(config::ReferenceDeposit{
            .uid = 100, .count = 4, .currency = currency, .amount = 1'000'000});
    }
    return data;
}

std::uint16_t free_port() {
    return oeme::test::reserve_port();
}

std::string scrape(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(port);
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::string answer;
    if (::connect(fd, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0) {
        const std::string request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
        static_cast<void>(::send(fd, request.data(), request.size(), 0));
        std::array<char, 4'096> chunk{};
        ssize_t got = 0;
        while ((got = ::recv(fd, chunk.data(), chunk.size(), 0)) > 0) {
            answer.append(chunk.data(), static_cast<std::size_t>(got));
        }
    }
    ::close(fd);
    return answer;
}

class GatewayNode : public ::testing::Test {
protected:
    test::TempFolder folder{"gateway_node"};
    std::uint16_t port = 0;
    std::unique_ptr<test::RunningNode> node;
    config::NodeConfig c;
    std::uint64_t first = 0;

    void SetUp() override {
        const auto sessions = folder.path() / "sessions";
        {
            std::ofstream out{sessions};
            out << "1 100 " << hex(key_of(1)) << " 0 0 no\n"
                << "2 101 " << hex(key_of(2)) << " 0 0 no\n"
                << "3 102 " << hex(key_of(3)) << " 0 0 yes\n"
                << "4 103 " << hex(key_of(4)) << " 2 2 no\n"
                << "5 0 " << hex(key_of(5)) << " 0 0 no drop_copy\n"
                << "6 101 " << hex(key_of(6)) << " 0 0 no drop_copy\n";
        }
        std::filesystem::permissions(sessions, std::filesystem::perms::owner_read
                                                   | std::filesystem::perms::owner_write);
        c.pipeline.journaling_enabled = true;
        c.pipeline.group_commit = true;
        c.pipeline.ring_buffer_size = 1'024;
        c.pipeline.msgs_in_group_limit = 64;
        c.journal_dir = (folder.path() / "journal").string();
        c.snapshot_interval_s = 0;
        c.gateway_address = "127.0.0.1";
        c.gateway_port = free_port();
        c.gateway_sessions = sessions.string();
        c.gateway_heartbeat_ms = 200;
        c.feed_address = "127.0.0.1";
        c.feed_port = free_port();
        c.feed_max_depth = 20;
        c.metrics_port = free_port();
        configure(c);
        node = std::make_unique<test::RunningNode>(c, data(), folder.path() / "log", hooks());
        if (!starts()) {
            return;
        }
        ASSERT_TRUE(node->logged("gateway_listening"));
        port = node->node().gateway_port();
        ASSERT_NE(port, 0);
    }

    [[nodiscard]] virtual bool starts() const { return true; }
    virtual void configure(config::NodeConfig& /*config*/) {}
    virtual app::NodeHooks hooks() { return {}; }
    virtual config::ReferenceData data() { return reference(); }

    std::vector<std::string> log_lines(std::string_view event,
                                       std::initializer_list<std::string_view> parts = {},
                                       std::size_t least = 1,
                                       std::chrono::milliseconds wait = kWait) const {
        const std::string needle = "\"event\":\"" + std::string{event} + "\"";
        const auto deadline = std::chrono::steady_clock::now() + wait;
        std::vector<std::string> found;
        do {
            found.clear();
            std::ifstream in{folder.path() / "log"};
            for (std::string line; std::getline(in, line);) {
                if (line.find(needle) == std::string::npos) {
                    continue;
                }
                if (std::ranges::all_of(parts, [&line](std::string_view part) {
                        return line.find(part) != std::string::npos;
                    })) {
                    found.push_back(line);
                }
            }
            if (found.size() >= least) {
                break;
            }
            std::this_thread::sleep_for(10ms);
        } while (std::chrono::steady_clock::now() < deadline);
        return found;
    }

    std::unique_ptr<Session> connect_with(std::uint32_t session, const wire::Key& key) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", port, error);
        EXPECT_NE(connection, nullptr) << error;
        if (connection == nullptr) {
            return nullptr;
        }
        return std::make_unique<Session>(std::move(connection), session, key);
    }

    static std::optional<wire::Ack> next_ack(Session& s) {
        while (true) {
            const auto frame = s.next(kWait);
            if (!frame) {
                return std::nullopt;
            }
            if (const auto ack = wire::as<wire::Ack>(*frame)) {
                return ack;
            }
        }
    }

    std::unique_ptr<Session> connect(std::uint32_t session, std::uint8_t key) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", port, error);
        EXPECT_NE(connection, nullptr) << error;
        if (connection == nullptr) {
            return nullptr;
        }
        return std::make_unique<Session>(std::move(connection), session, key_of(key));
    }

    std::unique_ptr<Session> logged_in(std::uint32_t session, std::uint64_t last_seen = 0) {
        auto s = connect(session, static_cast<std::uint8_t>(session));
        if (s == nullptr) {
            return nullptr;
        }
        const client::LoginOutcome outcome = s->login(kWait, last_seen);
        EXPECT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
        if (outcome.accepted && last_seen == 0) {
            first = outcome.accepted_as.replay_from;
        }
        return s;
    }

    std::unique_ptr<Session> back(std::uint32_t session,
                                  std::uint64_t last_seen,
                                  client::LoginOutcome& outcome) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (true) {
            auto s = connect(session, static_cast<std::uint8_t>(session));
            outcome = s->login(kWait, last_seen);
            if (outcome.accepted || std::chrono::steady_clock::now() > deadline
                || outcome.result != static_cast<std::int32_t>(wire::GatewayResult::SESSION_BUSY)) {
                return s;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    template <class M>
    static std::optional<M> next(Session& s, wire::Type* other = nullptr) {
        while (true) {
            const auto frame = s.next(kWait);
            if (!frame) {
                return std::nullopt;
            }
            const auto type = static_cast<wire::Type>(wire::header_of(frame->data()).type);
            if (type == wire::Type::HEARTBEAT
                || (type == wire::Type::CHALLENGE && M::kType != wire::Type::CHALLENGE)) {
                continue;
            }
            if (const auto m = wire::as<M>(*frame)) {
                return m;
            }
            if (other != nullptr) {
                *other = type;
            }
            ADD_FAILURE() << "got type " << static_cast<int>(type);
            return std::nullopt;
        }
    }

    static std::vector<std::vector<std::byte>> answers(Session& s, std::uint32_t request) {
        std::vector<std::vector<std::byte>> out;
        while (true) {
            const auto frame = s.next(kWait);
            if (!frame) {
                ADD_FAILURE() << "no REQUEST_DONE of request " << request;
                return out;
            }
            if (wire::header_of(frame->data()).type
                == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
                continue;
            }
            out.emplace_back(frame->begin(), frame->end());
            if (const auto done = wire::as<wire::RequestDone>(*frame);
                done && done->request == request) {
                return out;
            }
        }
    }

    static std::uint16_t type_of(const std::vector<std::byte>& frame) {
        return wire::header_of(frame.data()).type;
    }

    static wire::NewOrder order(std::int64_t cl_ord_id,
                                std::uint8_t side,
                                std::int64_t price,
                                std::int64_t size) {
        return wire::NewOrder{.cl_ord_id = cl_ord_id,
                              .symbol = kSymbol,
                              .side = side,
                              .type = wire::kGtc,
                              .price = price,
                              .size = size};
    }
};

TEST_F(GatewayNode, TwoSessionsTradeAndEachIsToldItsSide) {
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);

    const std::uint64_t sent = seller->place(order(10, wire::kAsk, 100, 5));
    const auto rested = next<wire::Ack>(*seller);
    ASSERT_TRUE(rested.has_value());
    EXPECT_EQ(rested->client_seq, sent);
    EXPECT_EQ(rested->result, 100) << wire::result_name(rested->result);
    EXPECT_EQ(rested->order_id, seller->order_id(10));
    EXPECT_EQ(rested->out_seq, first);
    EXPECT_GE(rested->shard, 0);
    EXPECT_GT(rested->shard_seq, 0);

    buyer->place(order(20, wire::kBid, 100, 3));
    const auto taken = next<wire::Ack>(*buyer);
    ASSERT_TRUE(taken.has_value());
    EXPECT_EQ(taken->result, 100);
    const auto taker = next<wire::Fill>(*buyer);
    ASSERT_TRUE(taker.has_value());
    EXPECT_EQ(taker->out_seq, first + 1);
    EXPECT_EQ(taker->order_id, buyer->order_id(20));
    EXPECT_EQ(taker->counter_order_id, seller->order_id(10));
    EXPECT_EQ(taker->role, wire::kTaker);
    EXPECT_EQ(taker->side, wire::kBid);
    EXPECT_EQ(taker->size, 3);
    EXPECT_EQ(taker->price, 100);
    EXPECT_EQ(taker->done, 1);
    EXPECT_EQ(taker->trade_id, 1);
    EXPECT_EQ(taker->shard_seq, taken->shard_seq);

    const auto maker = next<wire::Fill>(*seller);
    ASSERT_TRUE(maker.has_value());
    EXPECT_EQ(maker->out_seq, first + 1);
    EXPECT_EQ(maker->order_id, seller->order_id(10));
    EXPECT_EQ(maker->role, wire::kMaker);
    EXPECT_EQ(maker->side, wire::kAsk);
    EXPECT_EQ(maker->done, 0);

    seller->cancel(seller->order_id(10), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100);
    const auto done = next<wire::OrderDone>(*seller);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->why, wire::Why::CANCELLED);
    EXPECT_EQ(done->size, 2);
    EXPECT_EQ(done->done, 1);
    EXPECT_EQ(seller->gaps(), 0U);

    seller->cancel(seller->order_id(10), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, -3002);

    EXPECT_TRUE(seller->logout());
    const auto frame = seller->next(kWait);
    ASSERT_TRUE(frame.has_value());
    const auto out = wire::as<wire::LoggedOut>(*frame);
    ASSERT_TRUE(out.has_value());
    EXPECT_EQ(out->out_seq, first + 4);
}

TEST_F(GatewayNode, ABidIsReplacedAndIncreasedThroughTheGateway) {
    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    buyer->place(order(30, wire::kBid, 99, 5));
    ASSERT_EQ(next<wire::Ack>(*buyer).value_or(wire::Ack{}).result, 100);

    buyer->replace(buyer->order_id(30), kSymbol, wire::kBid, 98, 2, 99);
    const auto replaced = next<wire::Ack>(*buyer);
    ASSERT_TRUE(replaced.has_value());
    EXPECT_EQ(replaced->result, 100) << wire::result_name(replaced->result);

    buyer->increase(buyer->order_id(30), kSymbol, wire::kBid, 1, 99);
    const auto increased = next<wire::Ack>(*buyer);
    ASSERT_TRUE(increased.has_value());
    EXPECT_EQ(increased->result, 100) << wire::result_name(increased->result);

    buyer->replace(buyer->order_id(30), kSymbol, wire::kAsk, 98, 0);
    const auto wrong_side = next<wire::Ack>(*buyer);
    ASSERT_TRUE(wrong_side.has_value());
    EXPECT_EQ(wrong_side->result, -3010) << wire::result_name(wrong_side->result);
}

TEST_F(GatewayNode, AScrapeWhileTheNodeStopsFindsTheGatewayWholeOrGone) {
    // Let go under the scrape's mutex: a scrape may read the gateway and the feed as they stop.
    std::atomic<bool> stopped{false};
    std::atomic<int> scrapes{0};
    std::thread scraper{[&] {
        while (!stopped.load()) {
            if (scrape(c.metrics_port).find("oeme_feed_") != std::string::npos) {
                ++scrapes;
            }
        }
    }};
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (scrapes.load() < 3 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    node.reset();
    stopped.store(true);
    scraper.join();
    EXPECT_GE(scrapes.load(), 3);
}

TEST_F(GatewayNode, ALoginIsRefusedForAWrongKeyAnUnknownSessionAndASessionInUse) {
    {
        auto s = connect(1, 9);
        EXPECT_EQ(s->login(kWait).result,
                  static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
        EXPECT_FALSE(s->next(kWait).has_value());
        EXPECT_TRUE(s->connection().closed());
    }
    {
        auto s = connect(77, 77);
        EXPECT_EQ(s->login(kWait).result,
                  static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
    }
    auto holder = logged_in(1);
    ASSERT_TRUE(holder);
    auto second = connect(1, 1);
    EXPECT_EQ(second->login(kWait).result,
              static_cast<std::int32_t>(wire::GatewayResult::SESSION_BUSY));
    {
        auto s = connect(2, 2);
        const auto challenge = next<wire::Challenge>(*s);
        ASSERT_TRUE(challenge.has_value());
        EXPECT_TRUE(s->connection().send(
            wire::Login{.version = wire::kVersion + 1,
                        .session = 2,
                        .proof = wire::login_proof(key_of(2), *challenge, 2, 0)}));
        const auto frame = s->next(kWait);
        ASSERT_TRUE(frame.has_value());
        EXPECT_EQ(wire::as<wire::LoginRejected>(*frame).value_or(wire::LoginRejected{}).result,
                  static_cast<std::int32_t>(wire::GatewayResult::VERSION));
    }
    holder->place(order(1, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*holder).value_or(wire::Ack{}).result, 100);
}

TEST_F(GatewayNode, ALoginRejectionCarriesTheVersionsServedAndNoUnknownCapabilityIsGranted) {
    {
        auto wrong = connect(1, 9);
        const client::LoginOutcome outcome = wrong->login(kWait);
        EXPECT_FALSE(outcome.accepted);
        EXPECT_EQ(outcome.result, static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
        EXPECT_EQ(outcome.newest, wire::kVersion);
        EXPECT_EQ(outcome.oldest, wire::kOldestVersion);
    }
    auto s = connect(1, 1);
    const client::LoginOutcome outcome = s->login(kWait, 0, 0xFFFF);
    ASSERT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
    EXPECT_EQ(wire::granted(outcome.accepted_as), wire::kKnownCapabilities);
    EXPECT_EQ(outcome.newest, std::uint16_t{0}) << "only a refusal names the versions";
    s->place(order(1, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
}

TEST_F(GatewayNode, TheGatewayRefusesACommandBeforeALoginABadNumberABadFieldAndAMalformedFrame) {
    {
        auto s = connect(1, 1);
        s->place(order(1, wire::kAsk, 100, 1));
        const auto ack = next<wire::Ack>(*s);
        ASSERT_TRUE(ack.has_value());
        EXPECT_EQ(ack->result, static_cast<std::int32_t>(wire::GatewayResult::NOT_LOGGED_IN));
        EXPECT_FALSE(s->next(kWait).has_value());
        EXPECT_TRUE(s->connection().closed());
    }
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->set_client_seq(9);
    s->place(order(1, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->set_client_seq(9);
    s->place(order(2, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::SEQUENCE));
    wire::NewOrder bad = order(3, 2, 100, 1);
    s->place(bad);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::FIELD));
    s->place(order(0, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::FIELD));
    bad = order(4, wire::kAsk, 100, 1);
    bad.type = 99;
    s->place(bad);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::FIELD));

    std::array<std::byte, 12> frame{};
    const wire::Header header{.length = 12, .type = static_cast<std::uint16_t>(wire::Type::CANCEL)};
    std::memcpy(frame.data(), &header, sizeof(header));
    EXPECT_TRUE(s->connection().send(frame));
    const auto malformed = next<wire::Ack>(*s);
    ASSERT_TRUE(malformed.has_value());
    EXPECT_EQ(malformed->result, static_cast<std::int32_t>(wire::GatewayResult::MALFORMED));
    EXPECT_EQ(malformed->out_seq, 0U);
    EXPECT_FALSE(s->next(kWait).has_value());
    EXPECT_TRUE(s->connection().closed());
}

TEST_F(GatewayNode, ANewOrdersFlagsRideInBits1To4OfItsPostOnlyByteAndNoHigher) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    constexpr auto kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);
    wire::NewOrder day = order(1, wire::kAsk, 100, 1);
    day.post_only = static_cast<std::uint8_t>(core::order_flags::kDay << 1U);
    s->place(day);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100) << "a DAY order rests";
    wire::NewOrder every = order(2, wire::kAsk, 100, 1);
    every.post_only = wire::kNewOrderInstructionsMax;
    s->place(every);
    EXPECT_NE(next<wire::Ack>(*s).value_or(wire::Ack{}).result, kField)
        << "every flag is the core's to judge, not a bad field";
    wire::NewOrder past = order(3, wire::kAsk, 100, 1);
    past.post_only = wire::kNewOrderInstructionsMax + 1;
    s->place(past);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, kField);
}

TEST_F(GatewayNode, ASessionOverItsRateIsThrottledAndTheCoreNeverSeesIt) {
    auto s = logged_in(4);
    ASSERT_TRUE(s);
    for (std::int64_t i = 1; i <= 4; ++i) {
        s->place(order(i, wire::kAsk, 100 + i, 1));
    }
    int taken = 0;
    int throttled = 0;
    for (int i = 0; i < 4; ++i) {
        const auto ack = next<wire::Ack>(*s);
        ASSERT_TRUE(ack.has_value());
        taken += ack->result == 100 ? 1 : 0;
        throttled +=
            ack->result == static_cast<std::int32_t>(wire::GatewayResult::THROTTLED) ? 1 : 0;
    }
    EXPECT_EQ(taken, 2);
    EXPECT_EQ(throttled, 2);
}

TEST_F(GatewayNode, AClientBackAfterADropGetsWhatItMissedAndACommandSentTwiceRunsOnce) {
    std::uint64_t seen = 0;
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        seller->place(order(10, wire::kAsk, 100, 5));
        ASSERT_TRUE(next<wire::Ack>(*seller).has_value());
        seen = seller->last_seen();
        EXPECT_EQ(seen, first);
        seller->connection().close();
    }
    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    buyer->place(order(20, wire::kBid, 100, 2));
    ASSERT_TRUE(next<wire::Ack>(*buyer).has_value());
    ASSERT_TRUE(next<wire::Fill>(*buyer).has_value());

    client::LoginOutcome outcome;
    auto seller = back(1, seen, outcome);
    ASSERT_TRUE(outcome.accepted);
    EXPECT_EQ(outcome.accepted_as.flags, 0U);
    EXPECT_EQ(outcome.accepted_as.next_out_seq, first + 2);
    const auto frame = seller->next(kWait);
    ASSERT_TRUE(frame.has_value());
    EXPECT_EQ(wire::header_of(frame->data()).flags & wire::kSentAgain, wire::kSentAgain);
    const auto missed = wire::as<wire::Fill>(*frame);
    ASSERT_TRUE(missed.has_value());
    EXPECT_EQ(missed->out_seq, first + 1);
    EXPECT_EQ(missed->order_id, seller->order_id(10));
    EXPECT_EQ(missed->size, 2);

    seller->set_client_seq(0);
    seller->place(order(10, wire::kAsk, 100, 5));
    const auto again = next<wire::Ack>(*seller);
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->client_seq, 1U);
    EXPECT_EQ(again->result, 100);
    seller->cancel(seller->order_id(10), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100);
    EXPECT_EQ(next<wire::OrderDone>(*seller).value_or(wire::OrderDone{}).size, 3);

    EXPECT_TRUE(seller->resend(first + 1));
    const auto resent = seller->next(kWait);
    ASSERT_TRUE(resent.has_value());
    EXPECT_EQ(wire::as<wire::Fill>(*resent).value_or(wire::Fill{}).out_seq, first + 1);
    EXPECT_EQ(wire::header_of(resent->data()).flags & wire::kSentAgain, wire::kSentAgain);
}

TEST_F(GatewayNode, EveryMessageCarriesItsTimeAndAccountAndAFillItsFee) {
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    const auto before = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    seller->place(order(10, wire::kAsk, 100, 5));
    const auto rested = next<wire::Ack>(*seller);
    ASSERT_TRUE(rested.has_value());
    EXPECT_GE(rested->time, before);
    EXPECT_EQ(rested->account, 100);
    buyer->place(order(20, wire::kBid, 100, 3));
    const auto taken = next<wire::Ack>(*buyer);
    const auto taker = next<wire::Fill>(*buyer);
    const auto maker = next<wire::Fill>(*seller);
    ASSERT_TRUE(taken && taker && maker);
    EXPECT_EQ(taker->time, taken->time);
    EXPECT_GE(taken->time, rested->time);
    EXPECT_EQ(taker->account, 101);
    EXPECT_EQ(taker->flags & wire::kFeeKnown, wire::kFeeKnown);
    EXPECT_EQ(taker->fee, 6) << "the taker's fee: 2 a lot";
    EXPECT_EQ(taker->fee_currency, kQuote);
    EXPECT_EQ(maker->account, 100);
    EXPECT_EQ(maker->fee, 3) << "the maker's: 1 a lot";
    EXPECT_EQ(maker->time, taken->time);
}

TEST_F(GatewayNode, AnExpiryIsRefusedWhereNoClockRuns) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    wire::NewOrder o = order(10, wire::kAsk, 100, 5);
    o.expire_time = 1;
    s->place(o);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::FIELD));
}

TEST_F(GatewayNode, AStateRequestAnswersTheAccountsOrdersAndBalances) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(10, wire::kAsk, 100, 5));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->place(order(11, wire::kAsk, 101, 2));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);

    ASSERT_TRUE(s->state_request(7));
    const auto all = answers(*s, 7);
    ASSERT_EQ(all.size(), 5U) << "two orders, two balances, the end";
    std::vector<std::int64_t> sizes;
    std::map<std::int32_t, std::int64_t> balances;
    std::uint64_t seq = 0;
    for (const auto& frame : all) {
        const std::uint64_t out_seq = client::out_seq_of(frame).value_or(0);
        EXPECT_GT(out_seq, seq) << "numbered as every message";
        seq = out_seq;
        if (const auto o = wire::as<wire::OrderStatus>(frame)) {
            EXPECT_EQ(o->request, 7U);
            EXPECT_EQ(o->symbol, kSymbol);
            EXPECT_EQ(o->side, wire::kAsk);
            EXPECT_GT(o->time, 0);
            sizes.push_back(o->size);
            if (o->size == 5) {
                EXPECT_EQ(o->order_id, s->order_id(10));
                EXPECT_EQ(o->price, 100);
            }
        } else if (const auto b = wire::as<wire::Balance>(frame)) {
            EXPECT_EQ(b->request, 7U);
            balances[b->currency] = b->amount;
        }
    }
    std::ranges::sort(sizes);
    EXPECT_EQ(sizes, (std::vector<std::int64_t>{2, 5}));
    EXPECT_EQ(balances[kBase], 1'000'000 - 7) << "the asks' lots are held";
    EXPECT_EQ(balances[kQuote], 1'000'000);
    const auto done = wire::as<wire::RequestDone>(all.back());
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->result, 100);
    EXPECT_EQ(done->count, 4U);
    EXPECT_EQ(done->kind, wire::kStateAnswer);
    EXPECT_EQ(done->found, 1);
    EXPECT_GT(done->time, 0);

    ASSERT_TRUE(s->state_request(8, kSymbol + 1));
    const auto other = answers(*s, 8);
    ASSERT_EQ(other.size(), 3U);
    EXPECT_EQ(type_of(other[0]), static_cast<std::uint16_t>(wire::Type::BALANCE));
    EXPECT_EQ(wire::as<wire::RequestDone>(other.back()).value_or(wire::RequestDone{}).count, 2U);

    s->cancel(s->order_id(11), kSymbol);
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    ASSERT_TRUE(next<wire::OrderDone>(*s).has_value());
    ASSERT_TRUE(s->state_request(9));
    EXPECT_EQ(answers(*s, 9).size(), 4U);

    const std::string text = scrape(c.metrics_port);
    EXPECT_NE(text.find("oeme_gateway_state_requests_total 3\n"), std::string::npos) << text;
}

TEST_F(GatewayNode, ASecondRequestWhileTheFirstIsAnsweredIsRefusedBusy) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    std::array<std::byte,
               wire::kFrameLength<wire::StateRequest> + wire::kFrameLength<wire::HistoryRequest>>
        both{};
    const std::size_t first_length = wire::put(both.data(), wire::StateRequest{.request = 1});
    wire::put(both.data() + first_length, wire::HistoryRequest{.request = 2, .since = 0});
    ASSERT_TRUE(s->connection().send(both));
    const auto busy = next<wire::RequestDone>(*s);
    ASSERT_TRUE(busy.has_value());
    EXPECT_EQ(busy->request, 2U);
    EXPECT_EQ(busy->result, static_cast<std::int32_t>(wire::GatewayResult::BUSY));
    EXPECT_EQ(busy->kind, wire::kHistoryAnswer);
    const auto state = answers(*s, 1);
    ASSERT_EQ(state.size(), 3U) << "two balances, the end";
    EXPECT_EQ(wire::as<wire::RequestDone>(state.back()).value_or(wire::RequestDone{}).result, 100);
    ASSERT_TRUE(s->history_request(3, 0));
    EXPECT_EQ(
        wire::as<wire::RequestDone>(answers(*s, 3).back()).value_or(wire::RequestDone{}).result,
        100);
}

TEST_F(GatewayNode, AHistoryRequestSendsAgainWhatTheSessionWasSentSinceATime) {
    std::int64_t since = 0;
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        seller->place(order(9, wire::kAsk, 105, 1));
        ASSERT_TRUE(next<wire::Ack>(*seller).has_value());
        std::this_thread::sleep_for(2ms);
        seller->place(order(10, wire::kAsk, 100, 5));
        const auto ack = next<wire::Ack>(*seller);
        ASSERT_TRUE(ack.has_value());
        since = ack->time;
        seller->connection().close();
    }
    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    buyer->place(order(20, wire::kBid, 100, 2));
    ASSERT_TRUE(next<wire::Ack>(*buyer).has_value());
    ASSERT_TRUE(next<wire::Fill>(*buyer).has_value());

    client::LoginOutcome outcome;
    auto seller = back(1, 0, outcome);
    ASSERT_TRUE(outcome.accepted);
    for (std::uint64_t n = outcome.accepted_as.replay_from; n < outcome.accepted_as.next_out_seq;
         ++n) {
        ASSERT_TRUE(seller->next(kWait).has_value());
    }
    ASSERT_TRUE(seller->history_request(3, since));
    const auto got = answers(*seller, 3);
    ASSERT_EQ(got.size(), 3U) << "the second order's ACK, its fill, the end";
    for (std::size_t i = 0; i + 1 < got.size(); ++i) {
        EXPECT_EQ(wire::header_of(got[i].data()).flags & wire::kSentAgain, wire::kSentAgain);
    }
    const auto ack = wire::as<wire::Ack>(got[0]);
    ASSERT_TRUE(ack.has_value());
    EXPECT_EQ(ack->order_id, seller->order_id(10));
    const auto fill = wire::as<wire::Fill>(got[1]);
    ASSERT_TRUE(fill.has_value());
    EXPECT_EQ(fill->size, 2);
    EXPECT_EQ(fill->account, 100);
    const auto done = wire::as<wire::RequestDone>(got[2]);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->kind, wire::kHistoryAnswer);
    EXPECT_EQ(done->count, 2U);
    EXPECT_EQ(done->time, fill->time);
    EXPECT_EQ(wire::header_of(got[2].data()).flags & wire::kSentAgain, 0U);

    ASSERT_TRUE(seller->history_request(4, 0));
    EXPECT_EQ(answers(*seller, 4).size(), 4U);
    ASSERT_TRUE(seller->history_request(5, done->time + 1));
    const auto none = answers(*seller, 5);
    ASSERT_EQ(none.size(), 1U);
    EXPECT_EQ(wire::as<wire::RequestDone>(none[0]).value_or(wire::RequestDone{}).time, 0);
}

TEST_F(GatewayNode, AfterARestartTheHistoryIsMadeAgainFromTheJournal) {
    std::int64_t placed_at = 0;
    {
        auto s = logged_in(1);
        ASSERT_TRUE(s);
        s->place(order(10, wire::kAsk, 100, 5));
        const auto ack = next<wire::Ack>(*s);
        ASSERT_TRUE(ack.has_value());
        placed_at = ack->time;
    }
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    c.gateway_port = free_port();
    c.feed_port = free_port();
    c.metrics_port = free_port();
    node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / "log2");
    ASSERT_TRUE(node->logged("gateway_listening"));
    port = node->node().gateway_port();
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    ASSERT_TRUE(s->history_request(1, 0));
    const auto got = answers(*s, 1);
    ASSERT_EQ(got.size(), 2U);
    const auto ack = wire::as<wire::Ack>(got[0]);
    ASSERT_TRUE(ack.has_value());
    EXPECT_EQ(ack->order_id, s->order_id(10));
    EXPECT_EQ(ack->time, placed_at);
}

TEST_F(GatewayNode, AfterACrashTheHistoryIsMadeAgainFromTheJournal) {
    std::int64_t placed_at = 0;
    {
        auto s = logged_in(1);
        ASSERT_TRUE(s);
        s->place(order(10, wire::kAsk, 100, 5));
        const auto ack = next<wire::Ack>(*s);
        ASSERT_TRUE(ack.has_value());
        placed_at = ack->time;
    }
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    const std::filesystem::path run = app::run_folder(c, static_cast<std::uint64_t>(c.epoch));
    {
        core::FileSnapshotStorage store{run, c.name};
        std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
        std::ranges::sort(ids);
        ASSERT_GE(ids.size(), 2U);
        ASSERT_TRUE(store.drop_snapshot(ids.back()));
    }
    ASSERT_TRUE(std::filesystem::remove(run / "gateway.history"));
    c.gateway_port = free_port();
    c.feed_port = free_port();
    c.metrics_port = free_port();
    node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / "log2");
    ASSERT_TRUE(node->logged("gateway_listening"));
    port = node->node().gateway_port();
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    ASSERT_TRUE(s->history_request(1, 0));
    auto got = answers(*s, 1);
    const auto funds = std::erase_if(got, [](const std::vector<std::byte>& frame) {
        return type_of(frame) == static_cast<std::uint16_t>(wire::Type::FUNDS_MOVEMENT);
    });
    EXPECT_GT(funds, 0U);
    ASSERT_EQ(got.size(), 2U);
    const auto ack = wire::as<wire::Ack>(got[0]);
    ASSERT_TRUE(ack.has_value());
    EXPECT_EQ(ack->order_id, s->order_id(10));
    EXPECT_EQ(ack->time, placed_at);
}

TEST_F(GatewayNode, ADropCopyIsSentItsAccountsMessagesAndMaySendNoCommand) {
    auto all = logged_in(5);
    auto one = logged_in(6);
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(all && one && seller && buyer);
    seller->place(order(10, wire::kAsk, 100, 5));
    ASSERT_TRUE(next<wire::Ack>(*seller).has_value());
    buyer->place(order(20, wire::kBid, 100, 3));
    ASSERT_TRUE(next<wire::Ack>(*buyer).has_value());
    ASSERT_TRUE(next<wire::Fill>(*buyer).has_value());
    ASSERT_TRUE(next<wire::Fill>(*seller).has_value());

    const auto ack1 = next<wire::Ack>(*all);
    const auto ack2 = next<wire::Ack>(*all);
    const auto fill1 = next<wire::Fill>(*all);
    const auto fill2 = next<wire::Fill>(*all);
    ASSERT_TRUE(ack1 && ack2 && fill1 && fill2);
    EXPECT_EQ(ack1->account, 100);
    EXPECT_EQ(ack1->order_id, seller->order_id(10));
    EXPECT_EQ(ack2->account, 101);
    EXPECT_EQ(fill1->account, 101);
    EXPECT_EQ(fill1->role, wire::kTaker);
    EXPECT_EQ(fill2->account, 100);
    EXPECT_EQ(fill2->out_seq, fill1->out_seq + 1) << "numbered as the drop copy's own";
    const auto own_ack = next<wire::Ack>(*one);
    const auto own_fill = next<wire::Fill>(*one);
    ASSERT_TRUE(own_ack && own_fill);
    EXPECT_EQ(own_ack->account, 101);
    EXPECT_EQ(own_fill->order_id, buyer->order_id(20));

    all->place(order(30, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*all).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED));
    ASSERT_TRUE(all->state_request(1));
    const auto refused = answers(*all, 1);
    ASSERT_EQ(refused.size(), 1U);
    EXPECT_EQ(wire::as<wire::RequestDone>(refused[0]).value_or(wire::RequestDone{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED));
    ASSERT_TRUE(one->history_request(2, 0));
    EXPECT_EQ(answers(*one, 2).size(), 3U);
}

TEST_F(GatewayNode, ALoginPastWhatTheNodeSentIsToldTheNumbersBeganAgain) {
    auto s = connect(1, 1);
    const client::LoginOutcome outcome =
        s->login(kWait, std::numeric_limits<std::uint64_t>::max() - 1);
    ASSERT_TRUE(outcome.accepted);
    EXPECT_EQ(outcome.accepted_as.flags & wire::kLoginGap, wire::kLoginGap);
    EXPECT_EQ(outcome.accepted_as.replay_from, outcome.accepted_as.next_out_seq);
    EXPECT_EQ(s->last_seen(), outcome.accepted_as.next_out_seq - 1);
    EXPECT_GE(outcome.accepted_as.epoch, 1U);
}

TEST_F(GatewayNode, AFreshLoginIsToldOfNoGap) {
    auto s = connect(1, 1);
    ASSERT_TRUE(s);
    const client::LoginOutcome outcome = s->login(kWait);
    ASSERT_TRUE(outcome.accepted);
    EXPECT_EQ(outcome.accepted_as.flags, 0U);
    EXPECT_EQ(outcome.accepted_as.replay_from, outcome.accepted_as.next_out_seq);
    s->place(order(10, wire::kAsk, 100, 5));
    const auto ack = next<wire::Ack>(*s);
    ASSERT_TRUE(ack.has_value());
    EXPECT_EQ(ack->out_seq, outcome.accepted_as.next_out_seq);
    EXPECT_EQ(s->gaps(), 0U);
}

TEST_F(GatewayNode, AFrameLongerThanAnyAClientSendsIsMalformedAtItsHeader) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    std::array<std::byte, sizeof(wire::Header)> frame{};
    const wire::Header header{.length = 3'000,
                              .type = static_cast<std::uint16_t>(wire::Type::NEW_ORDER)};
    std::memcpy(frame.data(), &header, sizeof(header));
    EXPECT_TRUE(s->connection().send(frame));
    const auto malformed = next<wire::Ack>(*s);
    ASSERT_TRUE(malformed.has_value()) << "the gateway waited for the rest";
    EXPECT_EQ(malformed->result, static_cast<std::int32_t>(wire::GatewayResult::MALFORMED));
}

TEST_F(GatewayNode, AClientBackFromAnEarlierStartIsGivenWhatThisStartSentIt) {
    std::uint64_t seen = 0;
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        seller->place(order(10, wire::kAsk, 100, 5));
        ASSERT_TRUE(next<wire::Ack>(*seller).has_value());
        seen = seller->last_seen();
    }
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    c.gateway_port = free_port();
    c.feed_port = free_port();
    c.metrics_port = free_port();
    node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / "log2");
    ASSERT_TRUE(node->logged("gateway_listening"));
    port = node->node().gateway_port();

    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    for (const std::int64_t id : {20, 21}) {
        buyer->place(order(id, wire::kBid, 100, 2));
        ASSERT_TRUE(next<wire::Ack>(*buyer).has_value());
        ASSERT_TRUE(next<wire::Fill>(*buyer).has_value());
    }

    client::LoginOutcome outcome;
    auto seller = back(1, seen, outcome);
    ASSERT_TRUE(outcome.accepted);
    EXPECT_EQ(outcome.accepted_as.flags & wire::kLoginGap, wire::kLoginGap)
        << "what the old start sent after `seen` is gone";
    for (int i = 0; i < 2; ++i) {
        const auto missed = next<wire::Fill>(*seller);
        ASSERT_TRUE(missed.has_value()) << "fill " << i << " of the new start was taken as seen";
        EXPECT_EQ(missed->order_id, seller->order_id(10));
        EXPECT_EQ(missed->size, 2);
    }
    EXPECT_EQ(seller->gaps(), 0U);
}

#if OEME_FAILPOINTS

TEST_F(GatewayNode, AWallClockJumpMovesTheStampsAndTheNextStartsNumbersAndBackIsAGap) {
    struct Cleared {
        Cleared() { core::failpoint::clear_all(); }
        ~Cleared() { core::failpoint::clear_all(); }
    } const cleared;
    constexpr std::int64_t kHour = 3'600'000'000'000;
    const auto system_ns = [] {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    };
    const auto restart = [this](const char* log) {
        ASSERT_EQ(node->stop(), 0);
        node.reset();
        c.gateway_port = free_port();
        c.feed_port = free_port();
        c.metrics_port = free_port();
        node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / log);
        ASSERT_TRUE(node->logged("gateway_listening"));
        port = node->node().gateway_port();
    };

    core::failpoint::set_wall_clock_offset_ns(kHour);
    std::uint64_t seen = 0;
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        const std::int64_t before = system_ns() + kHour;
        seller->place(order(10, wire::kAsk, 100, 5));
        const auto rested = next<wire::Ack>(*seller);
        ASSERT_TRUE(rested.has_value());
        EXPECT_GE(rested->time, before);
        EXPECT_LE(rested->time, system_ns() + kHour);
    }

    // A start numbers its messages from its clock: milliseconds times 2^20.
    const auto ahead_ms = static_cast<std::uint64_t>((system_ns() + kHour) / 1'000'000);
    restart("log_ahead");
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        EXPECT_GE(first, (ahead_ms << 20U) + 1) << "the start's numbers follow the clock it read";
        seller->place(order(11, wire::kAsk, 101, 5));
        ASSERT_TRUE(next<wire::Ack>(*seller).has_value());
        seen = seller->last_seen();
    }

    core::failpoint::set_wall_clock_offset_ns(-kHour);
    restart("log_back");
    client::LoginOutcome outcome;
    auto seller = back(1, seen, outcome);
    ASSERT_TRUE(outcome.accepted);
    EXPECT_LT(outcome.accepted_as.next_out_seq, seen);
    EXPECT_EQ(outcome.accepted_as.flags & wire::kLoginGap, wire::kLoginGap);
    EXPECT_EQ(outcome.accepted_as.replay_from, outcome.accepted_as.next_out_seq);
}

#endif

TEST_F(GatewayNode, ADroppedSessionSoSetHasItsAccountsOrdersCancelled) {
    {
        auto s = logged_in(3);
        ASSERT_TRUE(s);
        s->place(order(1, wire::kAsk, 100, 5));
        s->place(order(2, wire::kBid, 90, 5));
        ASSERT_TRUE(next<wire::Ack>(*s).has_value());
        ASSERT_TRUE(next<wire::Ack>(*s).has_value());
        s->connection().close();
    }
    std::vector<wire::OrderDone> done;
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (done.size() < 2 && std::chrono::steady_clock::now() < deadline) {
        client::LoginOutcome outcome;
        auto s = back(3, first + 1, outcome);
        ASSERT_TRUE(outcome.accepted);
        done.clear();
        while (const auto frame = s->next(200ms)) {
            if (const auto d = wire::as<wire::OrderDone>(*frame)) {
                done.push_back(*d);
            }
        }
        s->connection().close();
    }
    ASSERT_EQ(done.size(), 2U);
    for (const wire::OrderDone& d : done) {
        EXPECT_EQ(d.why, wire::Why::MASS_CANCEL);
        EXPECT_EQ(d.size, 5);
    }
    auto buyer = logged_in(2);
    buyer->place(wire::NewOrder{.cl_ord_id = 1,
                                .symbol = kSymbol,
                                .side = wire::kBid,
                                .type = wire::kIoc,
                                .price = 100,
                                .size = 1});
    EXPECT_EQ(next<wire::Ack>(*buyer).value_or(wire::Ack{}).result, 100);
    EXPECT_EQ(next<wire::OrderDone>(*buyer).value_or(wire::OrderDone{}).why, wire::Why::NOT_PUT_IN);
}

TEST_F(GatewayNode, AfterARestartASessionSoSetThatDoesNotComeBackHasItsOrdersCancelled) {
    {
        auto s = logged_in(3);
        ASSERT_TRUE(s);
        s->place(order(1, wire::kAsk, 100, 5));
        ASSERT_TRUE(next<wire::Ack>(*s).has_value());
    }
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    c.gateway_port = free_port();
    c.feed_port = free_port();
    c.metrics_port = free_port();
    c.gateway_reconnect_grace_ms = 300;
    node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / "log2");
    ASSERT_TRUE(node->logged("gateway_listening"));
    port = node->node().gateway_port();
    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (scrape(c.metrics_port).find("oeme_gateway_cancels_absent_total 1") == std::string::npos
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_NE(scrape(c.metrics_port).find("oeme_gateway_cancels_absent_total 1"),
              std::string::npos);
    buyer->place(wire::NewOrder{.cl_ord_id = 1,
                                .symbol = kSymbol,
                                .side = wire::kBid,
                                .type = wire::kIoc,
                                .price = 100,
                                .size = 1});
    EXPECT_EQ(next<wire::Ack>(*buyer).value_or(wire::Ack{}).result, 100);
    EXPECT_EQ(next<wire::OrderDone>(*buyer).value_or(wire::OrderDone{}).why, wire::Why::NOT_PUT_IN)
        << "the absent session's ask was cancelled";
}

TEST_F(GatewayNode, ALoginProvesTheKeyOverItsOwnConnectionsChallengeAndTheKeyNeverTravels) {
    auto a = connect(1, 1);
    auto b = connect(1, 1);
    const auto challenge_a = next<wire::Challenge>(*a);
    const auto challenge_b = next<wire::Challenge>(*b);
    ASSERT_TRUE(challenge_a.has_value() && challenge_b.has_value());
    EXPECT_NE(challenge_a->nonce, challenge_b->nonce);
    const wire::Login login{
        .session = 1, .proof = wire::login_proof(key_of(1), *challenge_a, 1, 0), .last_seen = 0};
    ASSERT_TRUE(b->connection().send(login));
    EXPECT_EQ(next<wire::LoginRejected>(*b).value_or(wire::LoginRejected{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
    auto k = connect(1, 1);
    ASSERT_TRUE(next<wire::Challenge>(*k).has_value());
    ASSERT_TRUE(
        k->connection().send(wire::Login{.session = 1, .proof = key_of(1), .last_seen = 0}));
    EXPECT_EQ(next<wire::LoginRejected>(*k).value_or(wire::LoginRejected{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
    auto l = connect(1, 1);
    const auto challenge_l = next<wire::Challenge>(*l);
    ASSERT_TRUE(challenge_l.has_value());
    ASSERT_TRUE(l->connection().send(wire::Login{
        .session = 1, .proof = wire::login_proof(key_of(1), *challenge_l, 1, 0), .last_seen = 5}));
    EXPECT_EQ(next<wire::LoginRejected>(*l).value_or(wire::LoginRejected{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
    ASSERT_TRUE(a->connection().send(login));
    EXPECT_TRUE(next<wire::LoginAccepted>(*a).has_value());
}

TEST_F(GatewayNode, TheMetricsShowEachCurrencysSumAndTheRoomLeftOnTheJournalsDisk) {
    std::string metrics;
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (std::chrono::steady_clock::now() < deadline) {
        metrics = scrape(c.metrics_port);
        if (metrics.find("oeme_currency_imbalance{") != std::string::npos) {
            break;
        }
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_NE(
        metrics.find("oeme_currency_imbalance{currency=\"" + std::to_string(kQuote) + "\"} 0\n"),
        std::string::npos)
        << metrics;
    EXPECT_NE(metrics.find("oeme_currency_total{currency=\"" + std::to_string(kQuote)
                           + "\",part=\"accounts\"} "),
              std::string::npos)
        << metrics;
    EXPECT_NE(metrics.find("oeme_balance_report_timestamp_seconds "), std::string::npos);
    EXPECT_NE(metrics.find("oeme_journal_dir_free_bytes "), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("oeme_journal_dir_size_bytes "), std::string::npos) << metrics;
    EXPECT_EQ(metrics.find("oeme_archive_"), std::string::npos) << "no archive_command";
    const auto value = [&metrics](const std::string& name) -> double {
        const std::size_t at = metrics.find("\n" + name + " ");
        return at == std::string::npos ? -1.0 : std::stod(metrics.substr(at + name.size() + 2));
    };
    const double open = value("oeme_process_open_fds");
    EXPECT_GE(open, 3.0) << metrics;
    EXPECT_GT(value("oeme_process_max_fds"), open) << metrics;
    EXPECT_GT(value("oeme_process_resident_memory_bytes"), 1'000'000.0) << metrics;
    EXPECT_GE(value("oeme_process_threads"), 4.0) << metrics;
}

std::vector<std::byte> proxy_header(const char* client) {
    std::vector<std::uint8_t> raw{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51,
                                  0x55, 0x49, 0x54, 0x0A, 0x21, 0x11, 0x00, 0x0C};
    in_addr address{};
    ::inet_pton(AF_INET, client, &address);
    const auto* bytes = reinterpret_cast<const std::uint8_t*>(&address.s_addr);
    raw.insert(raw.end(), bytes, bytes + 4);
    raw.insert(raw.end(), {127, 0, 0, 1, 0x13, 0x88, 0x23, 0x28});
    std::vector<std::byte> out;
    for (const std::uint8_t b : raw) {
        out.push_back(static_cast<std::byte>(b));
    }
    return out;
}

class ProxiedNode : public GatewayNode {
protected:
    void configure(config::NodeConfig& config) override {
        config.gateway_proxy_protocol = true;
        config.gateway_waiting_per_address = 1;
        config.feed_proxy_protocol = true;
        config.feed_connections_per_address = 1;
    }

    std::unique_ptr<Session> through_terminator(std::uint32_t session, const char* client) {
        auto s = connect(session, static_cast<std::uint8_t>(session));
        if (s != nullptr) {
            EXPECT_TRUE(s->connection().send(proxy_header(client)));
        }
        return s;
    }
};

TEST_F(ProxiedNode, TheGatewayCountsAClientByTheAddressItsHeaderNamesAndRefusesOneWithout) {
    auto one = through_terminator(1, "192.0.2.1");
    auto two = through_terminator(2, "192.0.2.2");
    const auto challenge = next<wire::Challenge>(*one);
    ASSERT_TRUE(challenge.has_value());
    ASSERT_TRUE(next<wire::Challenge>(*two).has_value());
    auto three = through_terminator(3, "192.0.2.1");
    EXPECT_FALSE(three->next(2s).has_value());
    EXPECT_TRUE(three->connection().closed());
    ASSERT_TRUE(one->connection().send(wire::Login{
        .session = 1, .proof = wire::login_proof(key_of(1), *challenge, 1, 0), .last_seen = 0}));
    EXPECT_TRUE(next<wire::LoginAccepted>(*one).has_value());
    auto four = through_terminator(3, "192.0.2.1");
    EXPECT_TRUE(four->login(kWait).accepted);
    auto direct = connect(4, 4);
    ASSERT_TRUE(direct->connection().send(wire::Heartbeat{}));
    EXPECT_FALSE(direct->next(2s).has_value());
    EXPECT_TRUE(direct->connection().closed());
    const std::string metrics = scrape(c.metrics_port);
    EXPECT_NE(metrics.find("oeme_gateway_connections_proxy_refused_total 1"), std::string::npos)
        << metrics;
    EXPECT_NE(metrics.find("oeme_gateway_connections_turned_away_total 1"), std::string::npos)
        << metrics;
}

TEST_F(ProxiedNode, TheFeedCountsASubscriberByTheAddressItsHeaderNames) {
    const auto open = [&](const char* client) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", node->node().feed_port(), error);
        EXPECT_NE(connection, nullptr) << error;
        if (client != nullptr) {
            EXPECT_TRUE(connection->send(proxy_header(client)));
        }
        return std::make_unique<client::Subscriber>(std::move(connection));
    };
    auto one = open("192.0.2.1");
    auto two = open("192.0.2.2");
    ASSERT_TRUE(one->subscribe(kSymbol, 5));
    ASSERT_TRUE(two->subscribe(kSymbol, 5));
    const auto whole = [](client::Subscriber& s) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            s.poll(50ms);
            if (const client::Book* book = s.book(kSymbol); book != nullptr && book->whole) {
                return true;
            }
        }
        return false;
    };
    EXPECT_TRUE(whole(*one));
    EXPECT_TRUE(whole(*two));
    auto again = open("192.0.2.1");
    static_cast<void>(again->subscribe(kSymbol, 5));
    EXPECT_FALSE(whole(*again)) << "a second connection from 192.0.2.1";
    auto direct = open(nullptr);
    static_cast<void>(direct->subscribe(kSymbol, 5));
    EXPECT_FALSE(whole(*direct)) << "no header";
    const std::string metrics = scrape(c.metrics_port);
    EXPECT_NE(metrics.find("oeme_feed_connections_proxy_refused_total 1"), std::string::npos)
        << metrics;
}

class FeedNode : public GatewayNode {
protected:
    std::unique_ptr<client::Subscriber> subscriber() {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", node->node().feed_port(), error);
        EXPECT_NE(connection, nullptr) << error;
        return connection == nullptr ? nullptr
                                     : std::make_unique<client::Subscriber>(std::move(connection));
    }

    template <class Done>
    static bool until(client::Subscriber& s, std::int32_t symbol, Done done) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            s.poll(50ms);
            if (const client::Book* book = s.book(symbol);
                book != nullptr && book->whole && done(*book)) {
                return true;
            }
        }
        return false;
    }

    void place_and_wait(Session& s, wire::NewOrder o) {
        s.place(o);
        while (true) {
            const auto frame = s.next(kWait);
            ASSERT_TRUE(frame.has_value());
            const auto type = static_cast<wire::Type>(wire::header_of(frame->data()).type);
            if (type == wire::Type::HEARTBEAT || type == wire::Type::FILL
                || type == wire::Type::ORDER_DONE) {
                continue;
            }
            const auto ack = wire::as<wire::Ack>(*frame);
            ASSERT_TRUE(ack.has_value()) << "got type " << static_cast<int>(type);
            ASSERT_EQ(ack->result, 100) << wire::result_name(ack->result);
            return;
        }
    }
};

TEST_F(FeedNode, ASubscriberGetsASnapshotThenEveryChangeAndTheTrades) {
    auto sub = subscriber();
    ASSERT_TRUE(sub);
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(until(*sub, kSymbol,
                      [](const client::Book& b) { return b.bids.empty() && b.asks.empty(); }));
    EXPECT_EQ(sub->book(kSymbol)->seq, 0);

    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    place_and_wait(*seller, order(1, wire::kAsk, 101, 4));
    place_and_wait(*seller, order(2, wire::kAsk, 101, 2));
    place_and_wait(*buyer, order(3, wire::kBid, 99, 7));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.asks.contains(101) && b.asks.at(101).size == 6 && b.asks.at(101).orders == 2
               && b.bids.contains(99);
    }));
    buyer->place(order(4, wire::kBid, 101, 5));
    const auto taken = next<wire::Ack>(*buyer);
    ASSERT_TRUE(taken.has_value());
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.trades == 2 && b.asks.contains(101) && b.asks.at(101).size == 1
               && b.asks.at(101).orders == 1;
    }));
    EXPECT_EQ(sub->book(kSymbol)->last_trade_price, 101);
    EXPECT_EQ(sub->book(kSymbol)->time, taken->time) << "a batch carries its command's time";
    seller->cancel(seller->order_id(2), kSymbol);
    buyer->cancel(buyer->order_id(3), kSymbol);
    ASSERT_TRUE(until(*sub, kSymbol,
                      [](const client::Book& b) { return b.bids.empty() && b.asks.empty(); }));
    EXPECT_EQ(sub->gaps(), 0U);
}

TEST_F(FeedNode, ASubscriberIsToldTheRunAndGetsTheTradesItAsksForAgain) {
    auto sub = subscriber();
    ASSERT_TRUE(sub);
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book&) { return true; }));
    EXPECT_EQ(sub->epoch(), node->node().epoch()) << "FEED_HELLO came before the snapshot";

    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    place_and_wait(*seller, order(1, wire::kAsk, 101, 4));
    place_and_wait(*buyer, order(2, wire::kBid, 99, 3));
    place_and_wait(*buyer, order(3, wire::kBid, 101, 1));
    place_and_wait(*buyer, order(4, wire::kBid, 101, 2));
    place_and_wait(*seller, order(5, wire::kAsk, 99, 1));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) { return b.trades == 3; }));

    ASSERT_TRUE(sub->replay_trades(kSymbol, 2));
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (!sub->replay_done(kSymbol).has_value() && std::chrono::steady_clock::now() < deadline) {
        sub->poll(50ms);
    }
    const std::optional<wire::ReplayDone> done = sub->replay_done(kSymbol);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->result, 0);
    EXPECT_EQ(done->first, 2);
    EXPECT_EQ(done->next, 4);
    const std::vector<wire::TradeRecord>& trades = sub->replayed(kSymbol);
    ASSERT_EQ(trades.size(), 2U);
    EXPECT_EQ(trades[0].trade_id, 2);
    EXPECT_EQ(trades[0].side, wire::kBid);
    EXPECT_EQ(trades[0].price, 101);
    EXPECT_EQ(trades[0].size, 2);
    EXPECT_EQ(trades[1].trade_id, 3);
    EXPECT_EQ(trades[1].side, wire::kAsk) << "the seller took the bid";
    EXPECT_EQ(trades[1].price, 99);
    EXPECT_GT(trades[1].time, 0);

    ASSERT_TRUE(sub->replay_trades(777, 1));
    while (!sub->replay_done(777).has_value() && std::chrono::steady_clock::now() < deadline) {
        sub->poll(50ms);
    }
    ASSERT_TRUE(sub->replay_done(777).has_value());
    EXPECT_NE(sub->replay_done(777)->result, 0) << "no such symbol";
}

TEST_F(FeedNode, ASubscriberIsToldTheRunBeforeTheSnapshot) {
    std::string error;
    auto connection = client::Connection::open("127.0.0.1", node->node().feed_port(), error);
    ASSERT_NE(connection, nullptr) << error;
    ASSERT_TRUE(connection->send(
        wire::Subscribe{.version = wire::kFeedVersion, .depth = 5, .symbol = kSymbol}));
    const auto frame = connection->next(kWait);
    ASSERT_TRUE(frame.has_value());
    EXPECT_EQ(wire::header_of(frame->data()).type,
              static_cast<std::uint16_t>(wire::Type::FEED_HELLO));
}

TEST_F(FeedNode, ABatchLongerThanAFrameGoesOnInTheNext) {
    constexpr std::int64_t kOrders = 2'000;
    static_assert(kOrders > static_cast<std::int64_t>(wire::kMaxBatchItems));
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    for (std::int64_t id = 1; id <= kOrders; ++id) {
        seller->place(order(id, wire::kAsk, 100, 1));
    }
    for (std::int64_t id = 1; id <= kOrders; ++id) {
        ASSERT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100) << id;
    }
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.asks.contains(100) && b.asks.at(100).size == kOrders;
    }));
    place_and_wait(*buyer, order(1, wire::kBid, 100, kOrders));
    ASSERT_TRUE(until(*sub, kSymbol,
                      [](const client::Book& b) { return b.asks.empty() && b.trades == kOrders; }))
        << sub->book(kSymbol)->trades << " trades";
    EXPECT_EQ(sub->gaps(), 0U);
}

TEST_F(FeedNode, ALevelThatComesWithinTheDepthIsSent) {
    auto buyer = logged_in(2);
    ASSERT_TRUE(buyer);
    place_and_wait(*buyer, order(1, wire::kBid, 100, 1));
    place_and_wait(*buyer, order(2, wire::kBid, 99, 2));
    place_and_wait(*buyer, order(3, wire::kBid, 98, 3));
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 2));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.bids.size() == 2 && b.bids.contains(99);
    }));
    EXPECT_FALSE(sub->book(kSymbol)->bids.contains(98));
    buyer->cancel(buyer->order_id(1), kSymbol);
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.bids.size() == 2 && b.bids.contains(99) && b.bids.contains(98)
               && b.bids.at(98).size == 3;
    }));
    place_and_wait(*buyer, order(4, wire::kBid, 100, 1));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.bids.size() == 2 && b.bids.contains(100) && !b.bids.contains(98);
    }));
}

TEST_F(FeedNode, ASubscriptionToNoSymbolOrTooDeepIsRefused) {
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(999, 5));
    ASSERT_TRUE(sub->subscribe(kSymbol, 0));
    ASSERT_TRUE(sub->subscribe(kSymbol, 21));
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (sub->rejected() < 3 && std::chrono::steady_clock::now() < deadline) {
        sub->poll(50ms);
    }
    EXPECT_EQ(sub->rejected(), 3U);
}

TEST_F(FeedNode, ASubscriberAskingInALoopIsRefusedPastItsShare) {
    auto sub = subscriber();
    ASSERT_TRUE(sub);
    for (int i = 0; i < 1'000; ++i) {
        ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    }
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (sub->rejected() == 0 && std::chrono::steady_clock::now() < deadline) {
        sub->poll(50ms);
    }
    EXPECT_GT(sub->rejected(), 0U);
    const auto quiet = std::chrono::steady_clock::now() + 200ms;
    while (std::chrono::steady_clock::now() < quiet) {
        sub->poll(50ms);
    }
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    EXPECT_TRUE(until(*sub, kSymbol, [](const client::Book&) { return true; }))
        << "a connection refused for asking too often was not served again";
}

TEST_F(FeedNode, AfterARestartTheFeedBeginsFromTheBooksAsTheyStand) {
    {
        auto seller = logged_in(1);
        ASSERT_TRUE(seller);
        place_and_wait(*seller, order(1, wire::kAsk, 105, 3));
        place_and_wait(*seller, order(2, wire::kAsk, 106, 4));
    }
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    c.gateway_port = free_port();
    c.feed_port = free_port();
    node = std::make_unique<test::RunningNode>(c, reference(), folder.path() / "log2");
    ASSERT_TRUE(node->logged("gateway_listening"));
    port = node->node().gateway_port();
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) {
        return b.asks.size() == 2 && b.asks.contains(105) && b.asks.at(106).size == 4;
    }));
    auto seller = logged_in(1);
    seller->set_client_seq(2);
    seller->cancel(seller->order_id(1), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100);
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) { return b.asks.size() == 1; }));
}

class GatewayNodeWithCaps : public FeedNode {
protected:
    // A second, not less: the sessions the tests log in must make it on a loaded host too.
    void configure(config::NodeConfig& config) override {
        config.gateway_login_timeout_ms = 1'000;
        config.gateway_waiting_per_address = 2;
        config.feed_connections_per_address = 2;
        config.feed_subscribe_timeout_ms = 1'000;
    }

    static std::unique_ptr<client::Connection> raw(std::uint16_t to) {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", to, error);
        EXPECT_NE(connection, nullptr) << error;
        return connection;
    }

    static bool closed_within(client::Connection& c, std::chrono::milliseconds wait, bool beat) {
        const auto deadline = std::chrono::steady_clock::now() + wait;
        while (std::chrono::steady_clock::now() < deadline) {
            if (beat) {
                static_cast<void>(c.send(wire::Heartbeat{}));
            }
            static_cast<void>(c.next(50ms));
            if (c.closed()) {
                return true;
            }
        }
        return false;
    }

    bool shown(std::string_view line) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            if (scrape(c.metrics_port).find(line) != std::string::npos) {
                return true;
            }
            std::this_thread::sleep_for(20ms);
        }
        return false;
    }
};

TEST_F(GatewayNodeWithCaps, OnlyAFewConnectionsMayWaitForALoginAndNoneForLong) {
    auto one = logged_in(1);
    auto two = logged_in(2);
    ASSERT_TRUE(one && two);
    auto a = raw(port);
    auto b = raw(port);
    ASSERT_TRUE(a && b);
    auto third = raw(port);
    ASSERT_TRUE(third);
    EXPECT_TRUE(shown("oeme_gateway_connections_turned_away_total 1\n"));
    EXPECT_TRUE(closed_within(*third, kWait, false));
    EXPECT_TRUE(closed_within(*a, kWait, true));
    EXPECT_TRUE(closed_within(*b, kWait, true));
    auto three = logged_in(3);
    ASSERT_TRUE(three);
    one->place(order(1, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*one).value_or(wire::Ack{}).result, 100);
}

TEST_F(GatewayNodeWithCaps,
       TheFeedTakesFewConnectionsAnAddressAndClosesThoseThatSubscribeToNothing) {
    const std::uint16_t feed = node->node().feed_port();
    auto sub = subscriber();
    ASSERT_TRUE(sub);
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    auto bare = raw(feed);
    ASSERT_TRUE(bare);
    auto third = raw(feed);
    ASSERT_TRUE(third);
    EXPECT_TRUE(shown("oeme_feed_connections_turned_away_total 1\n"));
    EXPECT_TRUE(closed_within(*third, kWait, false));
    EXPECT_TRUE(closed_within(*bare, kWait, false));
    ASSERT_TRUE(until(*sub, kSymbol, [](const client::Book& b) { return b.whole; }));
    std::this_thread::sleep_for(1'500ms);
    sub->poll(50ms);
    EXPECT_FALSE(sub->connection().closed());
    auto again = subscriber();
    ASSERT_TRUE(again);
    EXPECT_TRUE(again->subscribe(kSymbol, 5));
    EXPECT_TRUE(until(*again, kSymbol, [](const client::Book& b) { return b.whole; }));
}

TEST_F(GatewayNode, ASilentSessionIsSentHeartbeats) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    const auto frame = s->next(2s);
    ASSERT_TRUE(frame.has_value());
    EXPECT_TRUE(wire::as<wire::Heartbeat>(*frame).has_value());
}

TEST_F(GatewayNode, AStopAnswersWhatWasTakenAndThenClosesTheConnections) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 1));
    ASSERT_TRUE(next<wire::Ack>(*s).has_value());
    EXPECT_EQ(node->stop(), 0);
    while (s->next(2s)) {
    }
    EXPECT_TRUE(s->connection().closed());
}

TEST_F(GatewayNode, TheMetricsCountSessionsAndRefusalsByReason) {
    {
        auto wrong = connect(1, 9);
        EXPECT_FALSE(wrong->login(kWait).accepted);
    }
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->set_client_seq(0);
    s->place(order(2, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::SEQUENCE));
    auto slow = logged_in(4);
    ASSERT_TRUE(slow);
    for (std::int64_t i = 1; i <= 3; ++i) {
        slow->place(order(i, wire::kAsk, 100 + i, 1));
    }
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(next<wire::Ack>(*slow).has_value());
    }

    const std::string text = scrape(c.metrics_port);
    for (const std::string_view line :
         {"oeme_gateway_sessions_logged_in 2\n", "oeme_gateway_sessions_configured 6\n",
          "oeme_gateway_logins_refused_total{reason=\"LOGIN_REFUSED\"} 1\n",
          "oeme_gateway_logins_refused_total{reason=\"VERSION\"} 0\n",
          "oeme_gateway_commands_refused_total{reason=\"SEQUENCE\"} 1\n",
          "oeme_gateway_commands_refused_total{reason=\"THROTTLED\"} 1\n",
          "oeme_gateway_commands_throttled_total 1\n", "oeme_gateway_commands_total 3\n",
          "oeme_feed_subscribers 0\n", "# TYPE oeme_feed_bytes_total counter\n"}) {
        EXPECT_NE(text.find(line), std::string::npos) << line << "\n" << text;
    }
}

TEST_F(GatewayNode, TheMetricsNameTheAnswersAsideAndTheCancelsUnsent) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    const std::string text = scrape(c.metrics_port);
    for (const std::string_view line :
         {"# TYPE oeme_gateway_answers_aside gauge\noeme_gateway_answers_aside 0\n",
          "# TYPE oeme_gateway_answers_behind_total counter\n"
          "oeme_gateway_answers_behind_total 0\n",
          "# TYPE oeme_gateway_cancels_unsent_total counter\n"
          "oeme_gateway_cancels_unsent_total 0\n"}) {
        EXPECT_NE(text.find(line), std::string::npos) << line << "\n" << text;
    }
}

TEST_F(GatewayNode, AFileOfKeysWrittenAsThemselvesStillServesAndIsWarnedOfOnce) {
    EXPECT_EQ(log_lines("sessions_warning", {"6 sessions hold their keys themselves"}).size(), 1U);
    EXPECT_TRUE(logged_in(1) != nullptr);
}

class RoleNode : public GatewayNode {
protected:
    static std::string hashed(std::uint8_t n) {
        return stored_key_text(wire::stored_key(key_of(n)));
    }

    void configure(config::NodeConfig& config) override {
        std::ofstream out{config.gateway_sessions, std::ios::trunc};
        out << "1 100 " << hashed(1) << " 0 0 no\n"
            << "2 101 " << hashed(2) << "," << hashed(12) << " 0 0 no\n"
            << "3 100 " << hashed(3) << " 0 0 no cancel_only\n"
            << "4 100 " << hashed(4) << " 0 0 no read_only\n"
            << "5 102 " << hashed(5) << " 2 2 no\n"
            << "6 101 " << hashed(6) << " 0 0 no\n";
    }

    std::unique_ptr<Session> login_retrying(std::uint32_t session,
                                            std::uint8_t key,
                                            client::LoginOutcome& outcome) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (true) {
            auto s = connect(session, key);
            outcome = s->login(kWait);
            if (outcome.accepted || std::chrono::steady_clock::now() > deadline
                || outcome.result != static_cast<std::int32_t>(wire::GatewayResult::SESSION_BUSY)) {
                return s;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    static constexpr auto kNotPermitted =
        static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED);
};

TEST_F(RoleNode, AHashedKeyLogsInAndNeitherTheHashNorAWrongKeyDoes) {
    EXPECT_TRUE(log_lines("sessions_warning", {}, 1, 200ms).empty()) << "every key is a hash";
    EXPECT_TRUE(logged_in(1) != nullptr);
    constexpr auto kRefused = static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED);
    EXPECT_EQ(connect_with(6, wire::stored_key(key_of(6)))->login(kWait).result, kRefused)
        << "the file's hash is not the key";
    EXPECT_EQ(connect(6, 9)->login(kWait).result, kRefused);
    EXPECT_EQ(connect(6, 12)->login(kWait).result, kRefused) << "another session's second key";
    EXPECT_TRUE(logged_in(6) != nullptr);
}

TEST_F(RoleNode, EitherKeyLogsInWhileAKeyIsRotated) {
    {
        auto by_new = connect(2, 12);
        EXPECT_TRUE(by_new->login(kWait).accepted);
        EXPECT_TRUE(by_new->logout());
        while (by_new->next(2s).has_value()) {
        }
    }
    client::LoginOutcome outcome;
    auto by_old = login_retrying(2, 2, outcome);
    EXPECT_TRUE(outcome.accepted) << wire::result_name(outcome.result);
    EXPECT_EQ(log_lines("session_login", {"\"session\":2,", "\"key\":2"}).size(), 1U);
    EXPECT_EQ(log_lines("session_login", {"\"session\":2,", "\"key\":1"}).size(), 1U);
    EXPECT_EQ(log_lines("session_logout", {"\"session\":2,"}).size(), 1U);
}

TEST_F(RoleNode, ACancelOnlySessionCancelsAndAsksButAddsNothing) {
    auto trader = logged_in(1);
    auto guard = logged_in(3);
    ASSERT_TRUE(trader && guard);
    trader->place(order(10, wire::kAsk, 100, 5));
    ASSERT_EQ(next_ack(*trader).value_or(wire::Ack{}).result, 100);
    const std::int64_t id = trader->order_id(10);

    guard->place(order(11, wire::kAsk, 101, 1));
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, kNotPermitted);
    guard->move(id, kSymbol, 102);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, kNotPermitted);
    guard->replace(id, kSymbol, wire::kAsk, 103, 1);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, kNotPermitted);
    guard->increase(id, kSymbol, wire::kAsk, 1, 0);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, kNotPermitted);

    guard->reduce(id, kSymbol, 1);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, 100);
    guard->cancel(id, kSymbol);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, 100);
    guard->cancel_all(kSymbol);
    EXPECT_EQ(next_ack(*guard).value_or(wire::Ack{}).result, 100);
    ASSERT_TRUE(guard->state_request(1));
    const auto state = answers(*guard, 1);
    ASSERT_FALSE(state.empty());
    EXPECT_EQ(wire::as<wire::RequestDone>(state.back()).value_or(wire::RequestDone{}).result, 100);
}

TEST_F(RoleNode, AReadOnlySessionAsksButSendsNothing) {
    auto viewer = logged_in(4);
    ASSERT_TRUE(viewer);
    viewer->place(order(1, wire::kAsk, 100, 1));
    EXPECT_EQ(next_ack(*viewer).value_or(wire::Ack{}).result, kNotPermitted);
    viewer->cancel(viewer->order_id(1), kSymbol);
    EXPECT_EQ(next_ack(*viewer).value_or(wire::Ack{}).result, kNotPermitted);
    viewer->cancel_all(wire::kEverySymbol);
    EXPECT_EQ(next_ack(*viewer).value_or(wire::Ack{}).result, kNotPermitted);
    ASSERT_TRUE(viewer->state_request(1));
    const auto state = answers(*viewer, 1);
    ASSERT_FALSE(state.empty());
    EXPECT_EQ(wire::as<wire::RequestDone>(state.back()).value_or(wire::RequestDone{}).result, 100);
    ASSERT_TRUE(viewer->history_request(2, 0));
    const auto history = answers(*viewer, 2);
    ASSERT_FALSE(history.empty());
    EXPECT_EQ(wire::as<wire::RequestDone>(history.back()).value_or(wire::RequestDone{}).result,
              100);
}

TEST_F(RoleNode, CancelsGoWhenOrdersAreThrottled) {
    auto s = logged_in(5);
    ASSERT_TRUE(s);
    for (std::int64_t i = 1; i <= 4; ++i) {
        s->place(order(i, wire::kAsk, 100 + i, 1));
    }
    std::vector<std::int64_t> taken;
    int throttled = 0;
    for (int i = 0; i < 4; ++i) {
        const auto ack = next_ack(*s);
        ASSERT_TRUE(ack.has_value());
        if (ack->result == 100) {
            taken.push_back(ack->order_id);
        }
        throttled +=
            ack->result == static_cast<std::int32_t>(wire::GatewayResult::THROTTLED) ? 1 : 0;
    }
    ASSERT_EQ(taken.size(), 2U);
    EXPECT_EQ(throttled, 2);
    for (const std::int64_t id : taken) {
        const std::uint64_t sent = s->cancel(id, kSymbol);
        const auto ack = next_ack(*s);
        ASSERT_TRUE(ack.has_value());
        EXPECT_EQ(ack->client_seq, sent);
        EXPECT_EQ(ack->result, 100) << wire::result_name(ack->result);
    }
    s->cancel_all(kSymbol);
    EXPECT_EQ(next_ack(*s).value_or(wire::Ack{}).result,
              static_cast<std::int32_t>(wire::GatewayResult::THROTTLED))
        << "and now the cancels' is empty too";
}

TEST_F(RoleNode, ALoginARefusalALogoutAndADropAreLoggedWithTheAddressAndTheReason) {
    EXPECT_FALSE(connect(1, 9)->login(kWait).accepted);
    EXPECT_FALSE(connect(77, 77)->login(kWait).accepted);
    {
        auto s = logged_in(1);
        ASSERT_TRUE(s);
        EXPECT_TRUE(s->logout());
        while (s->next(2s).has_value()) {
        }
    }
    {
        auto dropped = logged_in(6);
        ASSERT_TRUE(dropped);
    }
    const std::string_view address = "\"address\":\"127.0.0.1\"";
    EXPECT_EQ(log_lines("session_login_refused",
                        {"\"session\":1,", "\"account\":100,", address, "\"reason\":\"wrong_key\""})
                  .size(),
              1U);
    EXPECT_EQ(log_lines("session_login_refused",
                        {"\"session\":77,", "\"account\":0,", "\"reason\":\"unknown_session\""})
                  .size(),
              1U);
    EXPECT_EQ(
        log_lines("session_login", {"\"session\":1,", "\"account\":100,", address, "\"key\":1"})
            .size(),
        1U);
    EXPECT_EQ(log_lines("session_logout", {"\"session\":1,", address}).size(), 1U);
    EXPECT_EQ(log_lines("session_disconnect", {"\"session\":6,", "\"account\":101,", address,
                                               "\"reason\":\"closed_by_client\""})
                  .size(),
              1U);
    EXPECT_TRUE(log_lines("session_disconnect", {"\"session\":1,"}, 1, 300ms).empty())
        << "a logout is not a disconnect";
}

TEST_F(RoleNode, AFloodOfBadLoginsIsCountedRatherThanWrittenLineByLine) {
    constexpr std::size_t kTries = 200;
    const auto began = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < kTries; ++i) {
        EXPECT_FALSE(connect(1, 9)->login(kWait).accepted);
    }
    const double seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - began).count();
    const auto unlogged = [this] {
        std::size_t sum = 0;
        for (const std::string& line : log_lines("session_login_refusals_unlogged", {}, 1, 0ms)) {
            const std::size_t at = line.find("\"count\":");
            sum += at == std::string::npos ? 0 : std::stoul(line.substr(at + 8));
        }
        return sum;
    };
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    std::size_t told = 0;
    do {
        told = log_lines("session_login_refused", {}, 1, 0ms).size();
        if (told + unlogged() == kTries) {
            break;
        }
        std::this_thread::sleep_for(50ms);
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(told + unlogged(), kTries) << "every refusal told or counted";
    EXPECT_LE(told, 64 * static_cast<std::size_t>(std::ceil(seconds) + 1));
    if (seconds < 1.0) {
        EXPECT_GT(unlogged(), 0U);
        EXPECT_LE(told, 64U);
    }
}

class AccountRateNode : public RoleNode {
protected:
    void configure(config::NodeConfig& config) override {
        RoleNode::configure(config);
        config.gateway_account_order_rate = 2;
        config.gateway_account_order_burst = 2;
    }
};

TEST_F(AccountRateNode, TwoSessionsOfAnAccountShareItsRate) {
    auto first_101 = logged_in(2);
    auto second_101 = logged_in(6);
    auto other = logged_in(1);
    ASSERT_TRUE(first_101 && second_101 && other);
    constexpr auto kThrottled = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
    for (std::int64_t i = 1; i <= 2; ++i) {
        first_101->place(order(i, wire::kAsk, 100 + i, 1));
        EXPECT_EQ(next_ack(*first_101).value_or(wire::Ack{}).result, 100);
    }
    for (std::int64_t i = 1; i <= 2; ++i) {
        second_101->place(order(i, wire::kAsk, 110 + i, 1));
        EXPECT_EQ(next_ack(*second_101).value_or(wire::Ack{}).result, kThrottled)
            << "the account's budget is spent by its other session";
    }
    other->place(order(1, wire::kAsk, 120, 1));
    EXPECT_EQ(next_ack(*other).value_or(wire::Ack{}).result, 100) << "another account's is its own";
    second_101->cancel(first_101->order_id(1), kSymbol);
    EXPECT_EQ(next_ack(*second_101).value_or(wire::Ack{}).result, 100);
}

class AccountRateOwnNode : public AccountRateNode {
protected:
    void configure(config::NodeConfig& config) override {
        AccountRateNode::configure(config);
        std::ofstream out{config.gateway_sessions, std::ios::app};
        out << "8 103 " << hashed(8) << " 1 1 no\n"
            << "9 103 " << hashed(9) << " 0 0 no\n";
    }
};

TEST_F(AccountRateOwnNode, ASessionsTokenTheAccountRefusedIsGivenBack) {
    auto own = logged_in(8);
    auto other = logged_in(9);
    ASSERT_TRUE(own && other);
    constexpr auto kThrottled = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
    for (std::int64_t i = 1; i <= 2; ++i) {
        other->place(order(i, wire::kAsk, 100 + i, 1));
        EXPECT_NE(next_ack(*other).value_or(wire::Ack{}).result, kThrottled);
    }
    own->place(order(1, wire::kAsk, 110, 1));
    EXPECT_EQ(next_ack(*own).value_or(wire::Ack{}).result, kThrottled)
        << "the account's two tokens are spent";
    // In 0.7 s the account earns 1.4 tokens, the session 0.7: its one token must have come back.
    std::this_thread::sleep_for(700ms);
    own->place(order(2, wire::kAsk, 111, 1));
    EXPECT_NE(next_ack(*own).value_or(wire::Ack{}).result, kThrottled);
}

class OverloadNode : public GatewayNode {
protected:
    std::atomic<bool> hold{false};

    void configure(config::NodeConfig& config) override { config.gateway_busy_percent = 5; }
    app::NodeHooks hooks() override {
        app::NodeHooks out;
        out.results = [this](const core::OrderCommand&, const core::EventPoolView&) {
            while (hold.load()) {
                std::this_thread::sleep_for(1ms);
            }
        };
        return out;
    }
    void TearDown() override {
        hold.store(false);
        node.reset();
    }

    [[nodiscard]] bool ring_holds(std::int64_t slots) const {
        const std::string needle = "oeme_backlog_commands{stage=\"results\"} ";
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        do {
            const std::string text = scrape(c.metrics_port);
            if (const std::size_t at = text.find(needle); at != std::string::npos) {
                if (std::stoll(text.substr(at + needle.size())) >= slots) {
                    return true;
                }
            }
            std::this_thread::sleep_for(10ms);
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }
};

TEST_F(OverloadNode, AnOrderIsRefusedOverloadedWhileTheRingIsPastTheMarkAndACancelGoes) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    hold.store(true);
    // More than the 51 slots of the mark, none answered while the results stage is held.
    constexpr std::int64_t kHeld = 60;
    for (std::int64_t i = 1; i <= kHeld; ++i) {
        s->place(order(i, wire::kAsk, 100 + i, 1));
    }
    ASSERT_TRUE(ring_holds(51)) << "the orders did not fill the ring past the mark";
    const std::uint64_t refused = s->place(order(100, wire::kAsk, 300, 1));
    constexpr auto kOverloaded = static_cast<std::int32_t>(wire::GatewayResult::OVERLOADED);
    std::int64_t early = 0;
    std::int64_t answered_early = 0;
    while (true) {
        const auto ack = next_ack(*s);
        ASSERT_TRUE(ack.has_value()) << "the order was not answered at once";
        if (ack->client_seq == refused) {
            EXPECT_EQ(ack->result, kOverloaded) << wire::result_name(ack->result);
            break;
        }
        if (ack->result == 100) {
            ++answered_early;
        } else {
            EXPECT_EQ(ack->result, kOverloaded) << wire::result_name(ack->result);
            ++early;
        }
    }
    EXPECT_LE(answered_early, 1);
    EXPECT_GE(kHeld - early, 51) << "the mark was reached by what went in";
    const std::uint64_t cancel = s->cancel(s->order_id(1), kSymbol);
    std::this_thread::sleep_for(100ms);
    hold.store(false);
    std::int64_t answered = 0;
    while (true) {
        const auto ack = next_ack(*s);
        ASSERT_TRUE(ack.has_value()) << "the cancel was not answered";
        if (ack->client_seq == cancel) {
            EXPECT_EQ(ack->result, 100) << "a cancel goes through an overload";
            break;
        }
        EXPECT_EQ(ack->result, 100);
        ++answered;
    }
    EXPECT_EQ(answered + answered_early, kHeld - early);
    const std::string text = scrape(c.metrics_port);
    EXPECT_NE(text.find("oeme_gateway_commands_refused_total{reason=\"OVERLOADED\"} "),
              std::string::npos)
        << text;
    EXPECT_EQ(text.find("oeme_gateway_commands_refused_total{reason=\"OVERLOADED\"} 0\n"),
              std::string::npos)
        << text;
}

class SlowReaderNode : public GatewayNode {
protected:
    void configure(config::NodeConfig& config) override { config.gateway_send_buffer_kb = 4; }
};

TEST_F(SlowReaderNode, AClientThatDoesNotReadIsDroppedAndTheCoreNotHeld) {
    auto slow = logged_in(1);
    ASSERT_TRUE(slow);
    for (std::int64_t id = 1; id <= 20'000; ++id) {
        wire::NewOrder o = order(id, wire::kAsk, 100, 1);
        o.type = wire::kIoc;
        if (!slow->place(o)) {
            break;
        }
    }
    const std::string_view dropped = "oeme_gateway_dropped_slow_total 1\n";
    const auto deadline = std::chrono::steady_clock::now() + 20s;
    std::string text;
    do {
        text = scrape(c.metrics_port);
        if (text.find(dropped) != std::string::npos) {
            break;
        }
        std::this_thread::sleep_for(50ms);
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_NE(text.find(dropped), std::string::npos) << text;
    auto other = logged_in(2);
    ASSERT_TRUE(other);
    other->place(order(1, wire::kBid, 90, 1));
    EXPECT_EQ(next<wire::Ack>(*other).value_or(wire::Ack{}).result, 100);
}

class AdminNode : public GatewayNode {
protected:
    void SetUp() override {
        GatewayNode::SetUp();
        ASSERT_TRUE(node->logged("admin_listening"));
    }

    [[nodiscard]] std::string socket() const { return c.journal_dir + "/admin.sock"; }

    client::AdminAnswer ask(wire::AdminAction action,
                            std::int32_t symbol,
                            std::int64_t uid,
                            std::int64_t value = 0,
                            std::string_view text = {}) {
        std::string error;
        const auto answer = client::ask_admin(
            socket(),
            wire::AdminRequest{
                .request = 9, .action = action, .symbol = symbol, .uid = uid, .value = value},
            text, kWait, error);
        EXPECT_TRUE(answer.has_value()) << error;
        return answer.value_or(client::AdminAnswer{.result = 1, .text = {}});
    }

    static constexpr std::int32_t kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);
};

TEST_F(AdminNode, TheSocketIsTheOwnersAlone) {
    const auto perms = std::filesystem::status(socket()).permissions();
    EXPECT_EQ(perms & (std::filesystem::perms::group_all | std::filesystem::perms::others_all),
              std::filesystem::perms::none);
    EXPECT_EQ(std::filesystem::status(socket()).type(), std::filesystem::file_type::socket);
    EXPECT_EQ(log_lines("admin_listening", {"\"group\":\"\"", "\"operators\":-1"}).size(), 1U);
}

TEST_F(AdminNode, AHaltedSymbolPutsNoOrderInUntilResumed) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    const client::AdminAnswer halted = ask(wire::AdminAction::HALT_SYMBOL, kSymbol, 0);
    EXPECT_EQ(halted.result, 100) << halted.text;
    EXPECT_EQ(halted.text, "SET_SYMBOL_STATUS: SUCCESS\n");

    s->place(order(2, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    const auto refused = next<wire::OrderDone>(*s);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->why, wire::Why::NOT_PUT_IN);
    EXPECT_EQ(refused->reason, core::to_code(core::RejectReason::SYMBOL_HALTED));
    s->move(s->order_id(1), kSymbol, 101);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, -3007);

    EXPECT_EQ(ask(wire::AdminAction::RESUME_SYMBOL, kSymbol, 0).result, 100);
    s->move(s->order_id(1), kSymbol, 101);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    EXPECT_TRUE(node->logged("admin"));
}

TEST_F(AdminNode, AKilledAccountLosesItsOrdersAndMayOnlyCancel) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 4));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);

    EXPECT_EQ(ask(wire::AdminAction::KILL, 0, 100).result, kField);

    const client::AdminAnswer killed = ask(wire::AdminAction::KILL, 0, 100, 7);
    EXPECT_EQ(killed.result, 100) << killed.text;
    const std::size_t class_at = killed.text.find("SET_ACCOUNT_CLASS: SUCCESS");
    const std::size_t cancel_at = killed.text.find("CANCEL_ACCOUNT_ORDERS: SUCCESS");
    ASSERT_NE(class_at, std::string::npos) << killed.text;
    ASSERT_NE(cancel_at, std::string::npos) << killed.text;
    EXPECT_LT(class_at, cancel_at) << killed.text;
    const auto done = next<wire::OrderDone>(*s);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->order_id, s->order_id(1));
    EXPECT_EQ(done->why, wire::Why::MASS_CANCEL);

    s->place(order(2, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, -2008);
    auto other = logged_in(2);
    ASSERT_TRUE(other);
    other->place(order(3, wire::kAsk, 100, 1));
    EXPECT_EQ(next<wire::Ack>(*other).value_or(wire::Ack{}).result, 100);
}

TEST_F(AdminNode, ASnapshotIsTakenWhenAskedAndNoSuchSettingIsSaidSo) {
    const client::AdminAnswer taken = ask(wire::AdminAction::SNAPSHOT, 0, 0);
    EXPECT_EQ(taken.result, 100) << taken.text;
    EXPECT_EQ(taken.text, "snapshot 1");
    EXPECT_TRUE(node->logged("snapshot"));

    const client::AdminAnswer set = ask(wire::AdminAction::SET, 0, 0, 0, "risk.limit=5");
    EXPECT_EQ(set.result, kField);
    EXPECT_NE(set.text.find("no setting risk.limit"), std::string::npos) << set.text;

    EXPECT_EQ(ask(static_cast<wire::AdminAction>(99), 0, 0).result, kField);
    std::string error;
    const auto deposit = client::ask_admin(
        socket(),
        wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE, .uid = 100, .value = 5}, {},
        kWait, error);
    ASSERT_TRUE(deposit.has_value()) << error;
    EXPECT_EQ(deposit->result, kField);
}

TEST_F(AdminNode, ADepositIsAppliedOnceByItsNumber) {
    const auto deposit = [&] {
        std::string error;
        return client::ask_admin(socket(),
                                 wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                                    .uid = 100,
                                                    .value = 50,
                                                    .transaction = 1'000,
                                                    .currency = kQuote},
                                 {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    EXPECT_EQ(deposit().result, 100);
    EXPECT_NE(deposit().result, 100);
}

TEST_F(AdminNode, AWithdrawalIsHeldToldListedAndSettled) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    const auto ask_full = [&](wire::AdminRequest request) {
        std::string error;
        return client::ask_admin(socket(), request, {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    const wire::AdminRequest hold{.action = wire::AdminAction::WITHDRAW_HOLD,
                                  .uid = 100,
                                  .value = 250'000,
                                  .transaction = 1,
                                  .currency = kQuote};
    wire::AdminRequest unnumbered = hold;
    unnumbered.transaction = 0;
    EXPECT_EQ(ask_full(unnumbered).result, kField) << "a withdrawal without its id";
    const client::AdminAnswer held = ask_full(hold);
    EXPECT_EQ(held.result, 100) << held.text;
    EXPECT_EQ(held.text.rfind("WITHDRAW_HOLD: ", 0), 0U) << held.text;
    const auto told = next<wire::FundsMovement>(*s);
    ASSERT_TRUE(told.has_value());
    EXPECT_EQ(told->kind, wire::FundsKind::WITHDRAWAL_HELD);
    EXPECT_EQ(told->currency, kQuote);
    EXPECT_EQ(told->transaction, 1);
    EXPECT_EQ(told->amount, 250'000);
    EXPECT_EQ(told->balance, 750'000);
    EXPECT_EQ(told->held, 250'000);
    EXPECT_EQ(told->account, 100);
    EXPECT_GT(told->time, 0);

    wire::AdminRequest too_much = hold;
    too_much.transaction = 2;
    too_much.value = 750'001;
    EXPECT_EQ(ask_full(too_much).result,
              static_cast<std::int32_t>(
                  core::CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF));

    ASSERT_TRUE(s->state_request(7));
    const auto all = answers(*s, 7);
    std::vector<wire::Withdrawal> listed;
    for (const auto& frame : all) {
        if (const auto w = wire::as<wire::Withdrawal>(frame)) {
            listed.push_back(*w);
        }
    }
    ASSERT_EQ(listed.size(), 1U);
    EXPECT_EQ(listed[0].request, 7U);
    EXPECT_EQ(listed[0].currency, kQuote);
    EXPECT_EQ(listed[0].id, 1);
    EXPECT_EQ(listed[0].amount, 250'000);
    const client::AdminAnswer account = ask(wire::AdminAction::BALANCE, 0, 100);
    EXPECT_NE(account.text.find("withdrawal"), std::string::npos) << account.text;

    const client::AdminAnswer settled = ask_full(wire::AdminRequest{
        .action = wire::AdminAction::WITHDRAW_SETTLE, .uid = 100, .transaction = 1});
    EXPECT_EQ(settled.result, 100) << settled.text;
    const auto gone = next<wire::FundsMovement>(*s);
    ASSERT_TRUE(gone.has_value());
    EXPECT_EQ(gone->kind, wire::FundsKind::WITHDRAWAL_SETTLED);
    EXPECT_EQ(gone->amount, 250'000);
    EXPECT_EQ(gone->balance, 750'000);
    EXPECT_EQ(gone->held, 0);
    EXPECT_NE(ask_full(wire::AdminRequest{.action = wire::AdminAction::WITHDRAW_CANCEL,
                                          .uid = 100,
                                          .transaction = 1})
                  .result,
              100)
        << "settled: it cannot come back";

    ASSERT_TRUE(s->state_request(8));
    for (const auto& frame : answers(*s, 8)) {
        EXPECT_FALSE(wire::as<wire::Withdrawal>(frame).has_value()) << "nothing held now";
    }
    const client::AdminAnswer totals = ask(wire::AdminAction::BALANCE, 0, 0);
    EXPECT_NE(totals.text.find("the sums hold"), std::string::npos) << totals.text;
}

TEST_F(AdminNode, ADepositAnsweredAtOnceIsAwaitedByItsTicket) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    const auto ask_full = [&](wire::AdminRequest request) {
        std::string error;
        return client::ask_admin(socket(), request, {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    constexpr auto kAccepted = static_cast<std::int32_t>(core::CommandResultCode::ACCEPTED);
    const wire::AdminRequest deposit{.action = wire::AdminAction::ADJUST_BALANCE_NOWAIT,
                                     .uid = 100,
                                     .value = 50,
                                     .transaction = 2'000,
                                     .currency = kQuote};
    const client::AdminAnswer accepted = ask_full(deposit);
    ASSERT_EQ(accepted.result, kAccepted) << accepted.text;
    ASSERT_EQ(accepted.text.rfind("sequence ", 0), 0U) << accepted.text;
    const std::size_t at = accepted.text.find(" ticket ");
    ASSERT_NE(at, std::string::npos) << accepted.text;
    const std::int64_t ticket = std::stoll(accepted.text.substr(at + 8));
    EXPECT_LT(ticket, 0) << "the channel's own numbers";

    const client::AdminAnswer result = ask_full(wire::AdminRequest{
        .action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 5'000});
    EXPECT_EQ(result.result, 100) << result.text;
    EXPECT_EQ(result.text, "SUCCESS\n");
    const auto told = next<wire::FundsMovement>(*s);
    ASSERT_TRUE(told.has_value());
    EXPECT_EQ(told->kind, wire::FundsKind::DEPOSIT);
    EXPECT_EQ(told->amount, 50);
    EXPECT_EQ(told->transaction, 2'000);
    EXPECT_EQ(told->balance, 1'000'050);

    EXPECT_EQ(
        ask_full(wire::AdminRequest{.action = wire::AdminAction::AWAIT_RESULT, .value = ticket})
            .result,
        kField)
        << "a ticket answered is gone";
    EXPECT_EQ(
        ask_full(wire::AdminRequest{.action = wire::AdminAction::AWAIT_RESULT, .value = -1}).result,
        kField)
        << "never given";

    const client::AdminAnswer again = ask_full(deposit);
    ASSERT_EQ(again.result, kAccepted) << again.text;
    const std::int64_t second = std::stoll(again.text.substr(again.text.find(" ticket ") + 8));
    EXPECT_EQ(
        ask_full(wire::AdminRequest{.action = wire::AdminAction::AWAIT_RESULT,
                                    .value = second,
                                    .transaction = 5'000})
            .result,
        static_cast<std::int32_t>(
            core::CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME));
}

TEST_F(AdminNode, TheFuturesActionsReachTheCoreAndTheFundIsPaidOnceByItsNumber) {
    const auto ask_full = [&](wire::AdminRequest request) {
        std::string error;
        return client::ask_admin(socket(), request, {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    constexpr auto kUnsupported =
        static_cast<std::int32_t>(core::CommandResultCode::UNSUPPORTED_SYMBOL_TYPE);
    const client::AdminAnswer funding = ask_full(wire::AdminRequest{
        .action = wire::AdminAction::FUNDING, .symbol = kSymbol, .value = 1'000, .transaction = 1});
    EXPECT_EQ(funding.result, kUnsupported) << funding.text;
    EXPECT_EQ(funding.text.rfind("FUNDING: ", 0), 0U) << funding.text;
    const client::AdminAnswer settle = ask(wire::AdminAction::SETTLE_SYMBOL, kSymbol, 0, 100);
    EXPECT_EQ(settle.result, kUnsupported) << settle.text;
    EXPECT_EQ(settle.text.rfind("SETTLE_SYMBOL: ", 0), 0U) << settle.text;
    for (const auto action : {wire::AdminAction::SET_MARK_PRICE, wire::AdminAction::LIQUIDATE,
                              wire::AdminAction::DELEVERAGE}) {
        const client::AdminAnswer answer = ask(action, kSymbol, 100, 101);
        EXPECT_NE(answer.result, 100) << answer.text;
        EXPECT_NE(answer.result, kField) << answer.text;
    }

    const wire::AdminRequest pay{.action = wire::AdminAction::PAY_INSURANCE,
                                 .value = 500,
                                 .transaction = 7,
                                 .currency = kQuote};
    wire::AdminRequest unnumbered = pay;
    unnumbered.transaction = 0;
    EXPECT_EQ(ask_full(unnumbered).result, kField) << "a payment without its number";
    const client::AdminAnswer paid = ask_full(pay);
    EXPECT_EQ(paid.result, 100) << paid.text;
    EXPECT_NE(ask_full(pay).result, 100) << "the same number again";
    const client::AdminAnswer totals = ask(wire::AdminAction::BALANCE, 0, 0);
    EXPECT_NE(totals.text.find(" imbalance 0\n"), std::string::npos) << totals.text;
}

TEST_F(AdminNode, ABalanceIsAnAccountsOrEachCurrencysTotalsWhichSumToZero) {
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    seller->place(order(1, wire::kAsk, 100, 3));
    ASSERT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100);
    buyer->place(order(2, wire::kBid, 100, 1));
    ASSERT_EQ(next<wire::Ack>(*buyer).value_or(wire::Ack{}).result, 100);

    const client::AdminAnswer totals = ask(wire::AdminAction::BALANCE, 0, 0);
    EXPECT_EQ(totals.result, 100) << totals.text;
    EXPECT_NE(totals.text.find("currency " + std::to_string(kQuote) + ": accounts "),
              std::string::npos)
        << totals.text;
    EXPECT_NE(totals.text.find(" imbalance 0\n"), std::string::npos) << totals.text;
    EXPECT_NE(totals.text.find("the sums hold"), std::string::npos) << totals.text;

    const client::AdminAnswer account = ask(wire::AdminAction::BALANCE, 0, 100);
    EXPECT_EQ(account.result, 100) << account.text;
    EXPECT_EQ(account.text.rfind("account 100 ACTIVE\n", 0), 0U) << account.text;
    EXPECT_NE(account.text.find("balance " + std::to_string(kQuote) + ": "), std::string::npos)
        << account.text;
    EXPECT_NE(account.text.find("order " + std::to_string(kSymbol) + " "
                                + std::to_string(seller->order_id(1)) + ": ASK 3 at 100 filled 1"),
              std::string::npos)
        << account.text;
    EXPECT_EQ(ask(wire::AdminAction::BALANCE, 0, 999'999).result,
              static_cast<std::int32_t>(core::CommandResultCode::USER_MGMT_USER_NOT_FOUND));
}

TEST_F(AdminNode, ALiveSettingTakesAtOnceAndARestartOneIsRefusedWithItsClass) {
    const client::AdminAnswer set = ask(wire::AdminAction::SET, 0, 0, 0, "node.stall_s=3");
    EXPECT_EQ(set.result, 100) << set.text;
    EXPECT_TRUE(node->logged("setting_changed"));
    const client::AdminAnswer now = ask(wire::AdminAction::SET, 0, 0, 0, "node.stall_s");
    EXPECT_NE(now.text.find("node.stall_s = 3 (live)"), std::string::npos) << now.text;
    const client::AdminAnswer restart = ask(wire::AdminAction::SET, 0, 0, 0, "gateway.port=1");
    EXPECT_EQ(restart.result, kField);
    EXPECT_NE(restart.text.find("is restart"), std::string::npos) << restart.text;

    ASSERT_EQ(ask(wire::AdminAction::SET, 0, 0, 0, "gateway.heartbeat_ms=50").result, 100);
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    int heard = 0;
    const auto until = std::chrono::steady_clock::now() + 500ms;
    while (std::chrono::steady_clock::now() < until) {
        const auto frame = s->next(100ms);
        if (frame
            && wire::header_of(frame->data()).type
                   == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
            ++heard;
        }
    }
    EXPECT_GE(heard, 4);
}

TEST_F(AdminNode, TheSessionsAreListedOneIsKickedAndTheFileIsReadAgain) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    const client::AdminAnswer listed = ask(wire::AdminAction::SESSIONS, 0, 0);
    EXPECT_EQ(listed.result, 100) << listed.text;
    EXPECT_NE(listed.text.find("session 1 account 100 connected from 127.0.0.1"), std::string::npos)
        << listed.text;
    EXPECT_NE(listed.text.find("session 3 account 102 cancel-on-disconnect not connected"),
              std::string::npos)
        << listed.text;

    EXPECT_EQ(ask(wire::AdminAction::KICK, 0, 0, 1).result, 100);
    EXPECT_EQ(ask(wire::AdminAction::KICK, 0, 0, 1).result, kField) << "no connection now";
    const client::AdminAnswer after_kick = ask(wire::AdminAction::SESSIONS, 0, 0);
    EXPECT_NE(after_kick.text.find("session 1 account 100 not connected"), std::string::npos)
        << after_kick.text;
    while (s->next(2s).has_value()) {
    }
    EXPECT_TRUE(s->connection().closed());
    EXPECT_NE(scrape(c.metrics_port).find("oeme_gateway_kicked_total 1"), std::string::npos);

    {
        std::ofstream out{c.gateway_sessions, std::ios::trunc};
        out << "1 999 " << hex(key_of(1)) << " 0 0 no\n"
            << "2 101 " << hex(key_of(12)) << " 0 0 no\n"
            << "3 102 " << hex(key_of(3)) << " 0 0 yes\n"
            << "5 0 " << hex(key_of(5)) << " 0 0 no drop_copy\n"
            << "6 101 " << hex(key_of(6)) << " 0 0 no drop_copy\n"
            << "7 104 " << hex(key_of(7)) << " 0 0 no\n";
    }
    const client::AdminAnswer reloaded = ask(wire::AdminAction::RELOAD_SESSIONS, 0, 0);
    EXPECT_EQ(reloaded.result, kField) << "one line was left as it was: " << reloaded.text;
    EXPECT_NE(reloaded.text.find("added 7; changed 2; removed 4"), std::string::npos)
        << reloaded.text;
    EXPECT_NE(reloaded.text.find("session 1 changes its account"), std::string::npos)
        << reloaded.text;
    EXPECT_TRUE(node->logged("sessions_reloaded"));

    EXPECT_TRUE(logged_in(7) != nullptr);
    EXPECT_TRUE(logged_in(1) != nullptr);
    EXPECT_EQ(connect(4, 4)->login(kWait).result,
              static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED));
    EXPECT_EQ(connect(2, 2)->login(kWait).result,
              static_cast<std::int32_t>(wire::GatewayResult::LOGIN_REFUSED))
        << "the old key";
    EXPECT_TRUE(connect(2, 12)->login(kWait).accepted) << "the new one";
}

TEST_F(AdminNode, TheLogSaysWhoAskedWhatWithEveryField) {
    std::string error;
    const auto answer =
        client::ask_admin(socket(),
                          wire::AdminRequest{.request = 77,
                                             .action = wire::AdminAction::ADJUST_BALANCE,
                                             .uid = 100,
                                             .value = 25,
                                             .transaction = 4'242,
                                             .currency = kQuote,
                                             .operator_id = 31},
                          {}, kWait, error);
    ASSERT_TRUE(answer.has_value()) << error;
    ASSERT_TRUE(node->logged("admin"));
    std::ifstream in{folder.path() / "log"};
    std::string line;
    std::string found;
    while (std::getline(in, line)) {
        if (line.find("\"event\":\"admin\"") != std::string::npos) {
            found = line;
        }
    }
    for (const std::string& field :
         {std::string{"\"action\":\"adjust_balance\""}, std::string{"\"result\":\"SUCCESS\""},
          std::string{"\"operator\":31,\"operator_asked\":31,\"operator_name\":\"\""},
          "\"peer_uid\":" + std::to_string(::getuid()),
          "\"peer_pid\":" + std::to_string(::getpid()), std::string{"\"request\":77"},
          std::string{"\"uid\":100"}, "\"currency\":" + std::to_string(kQuote),
          std::string{"\"value\":25"}, std::string{"\"transaction\":4242"}}) {
        EXPECT_NE(found.find(field), std::string::npos) << field << "\n" << found;
    }
}

TEST_F(AdminNode, AnAdjustmentAboveTheLimitIsRefusedEitherWayAndLogged) {
    constexpr auto kNotPermitted = static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED);
    ASSERT_EQ(ask(wire::AdminAction::SET, 0, 0, 0, "admin.adjust_limit=100").result, 100);
    const auto adjust = [&](wire::AdminAction action, std::int64_t value,
                            std::int64_t transaction) {
        std::string error;
        return client::ask_admin(socket(),
                                 wire::AdminRequest{.action = action,
                                                    .uid = 100,
                                                    .value = value,
                                                    .transaction = transaction,
                                                    .currency = kQuote},
                                 {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    const client::AdminAnswer over = adjust(wire::AdminAction::ADJUST_BALANCE, 101, 7'001);
    EXPECT_EQ(over.result, kNotPermitted) << over.text;
    EXPECT_NE(over.text.find("admin.adjust_limit"), std::string::npos) << over.text;
    EXPECT_EQ(adjust(wire::AdminAction::ADJUST_BALANCE, -101, 7'002).result, kNotPermitted);
    EXPECT_EQ(adjust(wire::AdminAction::ADJUST_BALANCE_NOWAIT, 500, 7'003).result, kNotPermitted);
    EXPECT_EQ(adjust(wire::AdminAction::ADJUST_BALANCE, 100, 7'004).result, 100) << "at the limit";
    EXPECT_EQ(log_lines("admin", {"\"result\":\"GATEWAY_NOT_PERMITTED\""}, 3).size(), 3U);
    EXPECT_EQ(log_lines("admin", {"\"action\":\"adjust_balance\"", "\"value\":-101",
                                  "\"result\":\"GATEWAY_NOT_PERMITTED\""})
                  .size(),
              1U);
    EXPECT_EQ(log_lines("admin", {"\"action\":\"adjust_balance_nowait\"", "\"value\":500",
                                  "\"result\":\"GATEWAY_NOT_PERMITTED\""})
                  .size(),
              1U);
    // 0: no limit.
    ASSERT_EQ(ask(wire::AdminAction::SET, 0, 0, 0, "admin.adjust_limit=0").result, 100);
    EXPECT_EQ(adjust(wire::AdminAction::ADJUST_BALANCE, 1'000, 7'005).result, 100);
}

TEST_F(AdminNode, MoneyActionsAreCountedWhenTakenAndNotWhenRefused) {
    const auto shown = [this](std::string_view action, int count) {
        const std::string line = "oeme_admin_money_actions_total{action=\"" + std::string{action}
                                 + "\"} " + std::to_string(count) + "\n";
        const std::string text = scrape(c.metrics_port);
        EXPECT_NE(text.find(line), std::string::npos) << line << text;
        return text.find(line) != std::string::npos;
    };
    for (const std::string_view action : app::kMoneyActions) {
        EXPECT_TRUE(shown(action, 0)) << "every label from the start: " << action;
    }
    ASSERT_EQ(ask(wire::AdminAction::SET, 0, 0, 0, "admin.adjust_limit=100").result, 100);
    const auto adjust = [&](std::int64_t uid, std::int64_t value, std::int64_t transaction) {
        std::string error;
        return client::ask_admin(socket(),
                                 wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                                    .uid = uid,
                                                    .value = value,
                                                    .transaction = transaction,
                                                    .currency = kQuote},
                                 {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    EXPECT_EQ(adjust(100, 101, 8'001).result,
              static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED))
        << "over admin.adjust_limit";
    EXPECT_NE(adjust(9'999, 50, 8'002).result, 100) << "an account the core does not know";
    EXPECT_TRUE(shown("adjust_balance", 0)) << "neither refusal is counted";
    EXPECT_EQ(adjust(100, 50, 8'003).result, 100);
    EXPECT_TRUE(shown("adjust_balance", 1));
    EXPECT_EQ(ask(wire::AdminAction::KILL, 0, 100).result, kField) << "no class: nothing done";
    EXPECT_TRUE(shown("kill", 0));
    EXPECT_EQ(ask(wire::AdminAction::KILL, 0, 100, 7).result, 100);
    EXPECT_TRUE(shown("kill", 1));
    EXPECT_TRUE(shown("set_account_class", 0)) << "a kill's class is counted as the kill alone";
    for (const std::string_view action :
         {"pay_insurance", "withdraw_hold", "withdraw_settle", "withdraw_cancel"}) {
        EXPECT_TRUE(shown(action, 0)) << action;
    }
}

constexpr auto kNotAnOperator = static_cast<std::int32_t>(wire::GatewayResult::NOT_PERMITTED);

std::optional<client::AdminAnswer> ask_on(client::Connection& connection,
                                          const wire::AdminRequest& request) {
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminRequest));
    wire::put_with_text(frame.data(), request, {});
    if (!connection.send(frame)) {
        return std::nullopt;
    }
    const auto got = connection.next(kWait);
    if (!got) {
        return std::nullopt;
    }
    const auto result = wire::as_with_text<wire::AdminResult>(*got);
    if (!result) {
        return std::nullopt;
    }
    return client::AdminAnswer{.result = result->head.result, .text = std::string{result->text}};
}

std::vector<std::pair<core::OrderCommandType, std::uint32_t>> journaled_operators(
    const config::NodeConfig& c) {
    core::FileSnapshotStorage store{app::run_folder(c, static_cast<std::uint64_t>(c.epoch)),
                                    c.name};
    std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    std::ranges::sort(ids);
    std::vector<std::pair<core::OrderCommandType, std::uint32_t>> found;
    for (const std::int64_t id : ids) {
        const std::optional<std::vector<std::byte>> journal = store.read_journal(id);
        if (!journal.has_value()) {
            continue;
        }
        EXPECT_EQ(core::read_journal(*journal,
                                     [&found](const core::OrderCommand& cmd, std::int64_t) {
                                         if (const std::uint32_t who = core::command_operator(cmd);
                                             who != 0) {
                                             found.emplace_back(cmd.command, who);
                                         }
                                     }),
                  core::JournalEnd::CLEAN);
    }
    return found;
}

std::string operators_file(const test::TempFolder& folder, const std::string& text) {
    const std::filesystem::path path = folder.path() / "operators";
    {
        std::ofstream out{path};
        out << text;
    }
    std::filesystem::permissions(path, std::filesystem::perms::owner_read
                                           | std::filesystem::perms::owner_write);
    return path.string();
}

TEST(Operators, ParsesLinesCommentsAndNames) {
    const app::OperatorsFile file = app::parse_operators("# uid operator_id [name]\n"
                                                         "1000 41 Alice Smith  # the day desk\n"
                                                         "\n"
                                                         "   1001\t42\n"
                                                         "4294967294 4294967295 last of all\n");
    EXPECT_TRUE(file.errors.empty()) << ::testing::PrintToString(file.errors);
    ASSERT_EQ(file.by_uid.size(), 3U);
    EXPECT_EQ(file.by_uid.at(1'000).id, 41U);
    EXPECT_EQ(file.by_uid.at(1'000).name, "Alice Smith") << "the rest of the line, trimmed";
    EXPECT_EQ(file.by_uid.at(1'001).id, 42U);
    EXPECT_EQ(file.by_uid.at(1'001).name, "") << "a name is free";
    EXPECT_EQ(file.by_uid.at(4'294'967'294).id, 4'294'967'295U) << "both at their highest";
    EXPECT_EQ(file.by_uid.at(4'294'967'294).name, "last of all");
}

TEST(Operators, RefusesBadLinesDuplicateUidsAndDuplicateIdsNamingTheLine) {
    const app::OperatorsFile file = app::parse_operators("x 1\n"
                                                         "1000\n"
                                                         "1000 0\n"
                                                         "1000 4294967296\n"
                                                         "4294967295 5\n"
                                                         "1000 41 a\n"
                                                         "1000 42 b\n"
                                                         "1001 41 c\n"
                                                         "-1 3\n"
                                                         "1002 4x\n");
    EXPECT_EQ(file.errors,
              (std::vector<std::string>{
                  "line 1: not a uid: x",
                  "line 2: uid 1000 has no operator id: `uid operator_id [name]`",
                  "line 3: not an operator id from 1 to 4294967295: 0",
                  "line 4: not an operator id from 1 to 4294967295: 4294967296",
                  "line 5: not a uid: 4294967295",
                  "line 7: uid 1000 is listed on line 6 too",
                  "line 8: operator id 41 is listed on line 6 too: one operator, one uid",
                  "line 9: not a uid: -1",
                  "line 10: not an operator id from 1 to 4294967295: 4x",
              }));
    ASSERT_EQ(file.by_uid.size(), 1U) << "the lines that read are kept, for the errors' sake only";
    EXPECT_EQ(file.by_uid.at(1'000).id, 41U);
}

TEST(Operators, AnEmptyFileIsAnError) {
    const std::vector<std::string> nobody{"lists no operator: nobody could use the admin socket"};
    EXPECT_EQ(app::parse_operators("").errors, nobody);
    EXPECT_EQ(app::parse_operators("# nobody yet\n\n   \n").errors, nobody);
    EXPECT_TRUE(app::parse_operators("").by_uid.empty());
    EXPECT_EQ(app::parse_operators("x\n").errors, std::vector<std::string>{"line 1: not a uid: x"})
        << "a file with errors is not also said to be empty";

    const test::TempFolder folder{"operators_empty"};
    const std::string path = operators_file(folder, "# nobody yet\n");
    EXPECT_EQ(app::read_operators(path).errors, std::vector<std::string>{path + ": " + nobody[0]});
    const std::string missing = (folder.path() / "none").string();
    const app::OperatorsFile none = app::read_operators(missing);
    ASSERT_EQ(none.errors.size(), 1U);
    EXPECT_TRUE(none.errors[0].starts_with(missing + ": cannot be read: ")) << none.errors[0];
    EXPECT_EQ(app::read_operators(folder.path().string()).errors,
              std::vector<std::string>{folder.path().string() + ": not a file"});
}

TEST(Operators, AFileOthersMayWriteIsRefused) {
    const test::TempFolder folder{"operators_mode"};
    const std::string path = operators_file(folder, "1000 41 alice\n");
    const app::OperatorsFile kept = app::read_operators(path);
    EXPECT_TRUE(kept.errors.empty()) << ::testing::PrintToString(kept.errors);
    EXPECT_EQ(kept.by_uid.at(1'000).name, "alice");
    using std::filesystem::perms;
    for (const perms extra : {perms::group_write, perms::others_write}) {
        std::filesystem::permissions(path, perms::owner_read | perms::owner_write | extra);
        EXPECT_EQ(
            app::read_operators(path).errors,
            std::vector<std::string>{path + ": its group or others may write it; chmod go-w"});
    }
    std::filesystem::permissions(path, perms::owner_read | perms::owner_write | perms::group_read
                                           | perms::others_read);
    EXPECT_TRUE(app::read_operators(path).errors.empty());
    const std::string bad = operators_file(folder, "x\n");
    EXPECT_EQ(app::read_operators(bad).errors,
              std::vector<std::string>{bad + ": line 1: not a uid: x"});
}

gid_t given_group() {
    const gid_t own = ::getegid();
    if (::geteuid() == 0) {
        return own + 4'242U;
    }
    std::vector<gid_t> groups(static_cast<std::size_t>(std::max(::getgroups(0, nullptr), 0)));
    groups.resize(static_cast<std::size_t>(
        std::max(::getgroups(static_cast<int>(groups.size()), groups.data()), 0)));
    const auto other = std::ranges::find_if(groups, [own](gid_t g) { return g != own; });
    return other != groups.end() ? *other : own;
}

class GroupAdminNode : public AdminNode {
protected:
    void configure(config::NodeConfig& config) override {
        config.admin_socket_group = std::to_string(group);
    }

    const gid_t group = given_group();
};

TEST_F(GroupAdminNode, WithAGroupItIs0660AndTheGroupsBeforeItListens) {
    struct stat status{};
    ASSERT_EQ(::stat(socket().c_str(), &status), 0);
    EXPECT_TRUE(S_ISSOCK(status.st_mode));
    EXPECT_EQ(status.st_mode & 0777U, 0660U);
    EXPECT_EQ(status.st_gid, group);
    const std::string group_field = "\"group\":\"" + std::to_string(group) + "\"";
    EXPECT_EQ(log_lines("admin_listening", {group_field}).size(), 1U);
    EXPECT_EQ(ask(wire::AdminAction::HALT_SYMBOL, kSymbol, 0).result, 100) << "and it serves";
}

class UnknownGroupAdminNode : public GatewayNode {
protected:
    void configure(config::NodeConfig& config) override {
        config.admin_socket_group = "no-such-group-oeme";
    }
    [[nodiscard]] bool starts() const override { return false; }
};

TEST_F(UnknownGroupAdminNode, AnUnknownGroupStopsTheStart) {
    EXPECT_EQ(node->exit(), app::kExitCannotStart);
    EXPECT_EQ(log_lines("cannot_start", {"admin.socket_group: no group no-such-group-oeme"}).size(),
              1U);
    EXPECT_FALSE(node->logged("admin_listening", 100ms));
    EXPECT_FALSE(std::filesystem::exists(c.journal_dir + "/admin.sock"));
}

class OperatorAdminNode : public AdminNode {
protected:
    void configure(config::NodeConfig& config) override {
        const std::string me = std::to_string(::getuid());
        const std::string other = std::to_string(::getuid() + 1U);
        config.admin_operators =
            operators_file(folder, "# who may act\n" + me + " 41 alice\n" + other + " 42 bob\n");
    }

    std::int64_t adjusted(std::int64_t transaction, std::uint32_t operator_id) {
        std::string error;
        return client::ask_admin(socket(),
                                 wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                                    .uid = 100,
                                                    .value = 5,
                                                    .transaction = transaction,
                                                    .currency = kQuote,
                                                    .operator_id = operator_id},
                                 {}, kWait, error)
            .value_or(client::AdminAnswer{.result = 1, .text = {}})
            .result;
    }
};

TEST_F(OperatorAdminNode, AListedUidActsAsItsOperatorWhateverTheRequestSays) {
    EXPECT_EQ(log_lines("admin_listening", {"\"operators\":2"}).size(), 1U);
    EXPECT_EQ(adjusted(5'001, 0), 100) << "0: the uid's operator";
    EXPECT_EQ(adjusted(5'002, 41), 100) << "its own id";
    EXPECT_EQ(
        log_lines("admin", {"\"operator\":41,\"operator_asked\":0,\"operator_name\":\"alice\"",
                            "\"transaction\":5001"})
            .size(),
        1U);
    EXPECT_EQ(log_lines("admin", {"\"operator\":41,\"operator_asked\":41,", "\"transaction\":5002"})
                  .size(),
              1U);
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    using Journaled = std::pair<core::OrderCommandType, std::uint32_t>;
    EXPECT_EQ(journaled_operators(c),
              (std::vector<Journaled>{{core::OrderCommandType::BALANCE_ADJUSTMENT, 41U},
                                      {core::OrderCommandType::BALANCE_ADJUSTMENT, 41U}}))
        << "the file's operator, in the journal; the node's own commands carry none";
}

TEST_F(OperatorAdminNode, AnOperatorIdOtherThanTheUidsIsRefused) {
    std::string error;
    auto connection = client::Connection::open_local(socket(), error);
    ASSERT_NE(connection, nullptr) << error;
    const auto refused =
        ask_on(*connection, wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                               .uid = 100,
                                               .value = 5,
                                               .transaction = 5'101,
                                               .currency = kQuote,
                                               .operator_id = 42});
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->result, kNotAnOperator);
    EXPECT_EQ(refused->text, "not an operator: operator_id 42 is not uid "
                                 + std::to_string(::getuid()) + "'s, which is 41");
    EXPECT_EQ(log_lines("admin", {"\"result\":\"GATEWAY_NOT_PERMITTED\"",
                                  "\"operator\":0,\"operator_asked\":42,"})
                  .size(),
              1U);
    const auto taken =
        ask_on(*connection, wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                               .uid = 100,
                                               .value = 5,
                                               .transaction = 5'102,
                                               .currency = kQuote});
    ASSERT_TRUE(taken.has_value()) << "the connection was closed";
    EXPECT_EQ(taken->result, 100) << taken->text;
    connection.reset();
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    EXPECT_EQ(journaled_operators(c).size(), 1U) << "the refused adjustment never reached the core";
}

TEST_F(OperatorAdminNode, EveryCommandOfARequestJournalsItsOperator) {
    const client::AdminAnswer killed = ask(wire::AdminAction::KILL, 0, 100, 7);
    ASSERT_EQ(killed.result, 100) << killed.text;
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    using Journaled = std::pair<core::OrderCommandType, std::uint32_t>;
    EXPECT_EQ(journaled_operators(c),
              (std::vector<Journaled>{{core::OrderCommandType::SET_ACCOUNT_CLASS, 41U},
                                      {core::OrderCommandType::CANCEL_ACCOUNT_ORDERS, 41U}}));
}

TEST_F(OperatorAdminNode, ARunOfCommandsJournalsTheOperatorOnEachOfThem) {
    const client::AdminAnswer halted = ask(wire::AdminAction::HALT_ALL, 0, 0);
    ASSERT_EQ(halted.result, 100) << halted.text;
    const client::AdminAnswer resumed = ask(wire::AdminAction::RESUME_ALL, 0, 0);
    ASSERT_EQ(resumed.result, 100) << resumed.text;
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    using Journaled = std::pair<core::OrderCommandType, std::uint32_t>;
    const std::vector<Journaled> found = journaled_operators(c);
    EXPECT_GE(found.size(), 2U) << "a halt and a resume at least";
    EXPECT_EQ(found.size() % 2, 0U) << "as many resumed as halted";
    for (const Journaled& one : found) {
        EXPECT_EQ(one, Journaled(core::OrderCommandType::SET_SYMBOL_STATUS, 41U));
    }
}

class StrangerAdminNode : public AdminNode {
protected:
    void configure(config::NodeConfig& config) override {
        config.admin_operators =
            operators_file(folder, std::to_string(::getuid() + 1U) + " 42 bob\n");
    }
};

TEST_F(StrangerAdminNode, AUidNotListedIsRefusedAndClosed) {
    std::string error;
    auto connection = client::Connection::open_local(socket(), error);
    ASSERT_NE(connection, nullptr) << error;
    const auto refused =
        ask_on(*connection, wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                               .uid = 100,
                                               .value = 5,
                                               .transaction = 5'201,
                                               .currency = kQuote,
                                               .operator_id = 42});
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->result, kNotAnOperator);
    EXPECT_EQ(refused->text,
              "not an operator: uid " + std::to_string(::getuid()) + " is not in admin.operators");
    EXPECT_FALSE(connection->next(kWait).has_value());
    EXPECT_TRUE(connection->closed());
    const std::string peer = "\"peer_uid\":" + std::to_string(::getuid());
    EXPECT_EQ(log_lines("admin_not_operator", {peer}).size(), 1U);
    EXPECT_EQ(log_lines("admin", {"\"result\":\"GATEWAY_NOT_PERMITTED\"", peer}).size(), 1U);
    EXPECT_NE(scrape(c.metrics_port)
                  .find("oeme_admin_money_actions_total{action=\"adjust_balance\"} 0\n"),
              std::string::npos);
    ASSERT_EQ(node->stop(), 0);
    node.reset();
    EXPECT_TRUE(journaled_operators(c).empty());
}

TEST(AdminText, AnAccountsOrdersBeyondAnAnswersRoomAreCutAtALineAndCounted) {
    // 10,000 orders are past even an answer's most, 64 frames (256 KiB).
    core::SingleUserReport report;
    report.uid = 7;
    report.found = true;
    constexpr std::int64_t kOrders = 10'000;
    for (std::int64_t id = 1; id <= kOrders; ++id) {
        report.orders[5].push_back(core::Order{.price = 100, .size = 2, .order_id = id, .uid = 7});
    }
    const std::string text = app::AdminServer::account_text(report);
    EXPECT_LE(text.size(), app::AdminServer::kMostAnswer);
    EXPECT_GT(text.size(), app::AdminServer::kMostAnswer / 2) << "cut at one frame's room";
    EXPECT_EQ(text.rfind("account 7 ACTIVE\n", 0), 0U);
    const std::size_t shown = static_cast<std::size_t>(std::ranges::count(text, '\n')) - 2;
    EXPECT_NE(text.find("... " + std::to_string(static_cast<std::size_t>(kOrders) - shown)
                        + " more lines\n"),
              std::string::npos)
        << text.substr(text.size() - 80);
    EXPECT_NE(text.find(" filled 0\n... "), std::string::npos) << text.substr(text.size() - 80);
    EXPECT_EQ(text.back(), '\n');
}

TEST_F(AdminNode, ASessionsStateRequestIsNotTakenForAnAdministrativeRequest) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    for (std::uint32_t request = 1; request <= 2; ++request) {
        ASSERT_TRUE(s->state_request(request));
        ASSERT_FALSE(answers(*s, request).empty());
    }
    std::string error;
    const auto deposit =
        client::ask_admin(socket(),
                          wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE,
                                             .uid = 9'999,
                                             .value = 50,
                                             .transaction = 1'001,
                                             .currency = kQuote},
                          {}, kWait, error);
    ASSERT_TRUE(deposit.has_value()) << error;
    EXPECT_NE(deposit->result, 100) << "an account the core does not know";
}

TEST_F(AdminNode, AMalformedRequestIsAnsweredAndTheChannelClosed) {
    std::string error;
    auto connection = client::Connection::open_local(socket(), error);
    ASSERT_NE(connection, nullptr) << error;
    ASSERT_TRUE(connection->send(wire::Heartbeat{}));
    const auto frame = connection->next(kWait);
    ASSERT_TRUE(frame.has_value());
    const auto answer = wire::as_with_text<wire::AdminResult>(*frame);
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(answer->head.result, static_cast<std::int32_t>(wire::GatewayResult::MALFORMED));
    EXPECT_FALSE(connection->next(kWait).has_value());
    EXPECT_TRUE(connection->closed());
}

class ManyCurrenciesAdminNode : public AdminNode {
protected:
    static constexpr std::int32_t kFirstCurrency = 1'001;
    static constexpr std::int32_t kCurrencies = 60;

    config::ReferenceData data() override {
        config::ReferenceData out = reference();
        for (std::int32_t currency = kFirstCurrency; currency < kFirstCurrency + kCurrencies;
             ++currency) {
            out.deposits.push_back(config::ReferenceDeposit{
                .uid = 100, .count = 4, .currency = currency, .amount = 1'000'000'000});
        }
        return out;
    }
};

TEST_F(ManyCurrenciesAdminNode, TheTotalsOfManyCurrenciesComeWholeInSeveralFrames) {
    // Some 140 bytes a currency: more than one 4,096-byte frame.
    const client::AdminAnswer totals = ask(wire::AdminAction::BALANCE, 0, 0);
    ASSERT_EQ(totals.result, 100) << totals.text;
    EXPECT_GT(totals.text.size(), wire::kMaxAdminText);
    EXPECT_NE(totals.text.find("currency " + std::to_string(kFirstCurrency + kCurrencies - 1)
                               + ": accounts 4000000000 "),
              std::string::npos)
        << totals.text;
    EXPECT_TRUE(totals.text.ends_with("the sums hold\n")) << totals.text;

    std::string error;
    auto connection = client::Connection::open_local(socket(), error);
    ASSERT_NE(connection, nullptr) << error;
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminRequest));
    wire::put_with_text(
        frame.data(), wire::AdminRequest{.request = 44, .action = wire::AdminAction::BALANCE}, {});
    ASSERT_TRUE(connection->send(frame));
    std::string whole;
    std::size_t frames = 0;
    for (bool more = true; more;) {
        const auto got = connection->next(kWait);
        ASSERT_TRUE(got.has_value()) << "after " << frames << " frames";
        const auto result = wire::as_with_text<wire::AdminResult>(*got);
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->head.request, 44U);
        EXPECT_EQ(result->head.result, 100);
        EXPECT_LE(result->text.size(), wire::kMaxAdminText);
        EXPECT_TRUE(result->text.ends_with('\n')) << "frame " << frames << " ends mid-line";
        more = (result->head.flags & wire::kAdminMore) != 0;
        whole += result->text;
        ++frames;
    }
    EXPECT_GE(frames, 2U);
    EXPECT_EQ(whole, totals.text);
}

std::map<std::string, std::int64_t> currency_parts(const std::string& metrics,
                                                   std::int32_t currency) {
    std::map<std::string, std::int64_t> parts;
    const std::string prefix =
        "oeme_currency_total{currency=\"" + std::to_string(currency) + "\",part=\"";
    for (std::size_t at = metrics.find(prefix); at != std::string::npos;
         at = metrics.find(prefix, at + 1)) {
        const std::size_t name = at + prefix.size();
        const std::size_t close = metrics.find("\"} ", name);
        if (close == std::string::npos) {
            break;
        }
        parts[metrics.substr(name, close - name)] = std::stoll(metrics.substr(close + 3));
    }
    return parts;
}

std::int64_t currency_imbalance(const std::string& metrics, std::int32_t currency) {
    const std::string name =
        "oeme_currency_imbalance{currency=\"" + std::to_string(currency) + "\"} ";
    const std::size_t at = metrics.find(name);
    return at == std::string::npos ? std::numeric_limits<std::int64_t>::min()
                                   : std::stoll(metrics.substr(at + name.size()));
}

TEST_F(AdminNode, TheBalanceMetricsCountAHeldWithdrawalAsAPartOfItsOwn) {
    ASSERT_EQ(ask(wire::AdminAction::SET, 0, 0, 0, "node.balance_report_s=1").result, 100);
    std::string error;
    const auto held =
        client::ask_admin(socket(),
                          wire::AdminRequest{.action = wire::AdminAction::WITHDRAW_HOLD,
                                             .uid = 100,
                                             .value = 250'000,
                                             .transaction = 1,
                                             .currency = kQuote},
                          {}, kWait, error);
    ASSERT_TRUE(held.has_value()) << error;
    ASSERT_EQ(held->result, 100) << held->text;
    const auto metrics_until = [this](auto done) {
        std::string metrics;
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        do {
            metrics = scrape(c.metrics_port);
            if (done(currency_parts(metrics, kQuote))) {
                break;
            }
            std::this_thread::sleep_for(100ms);
        } while (std::chrono::steady_clock::now() < deadline);
        return metrics;
    };
    const auto sum_of = [](const std::map<std::string, std::int64_t>& parts) {
        std::int64_t sum = 0;
        for (const auto& [part, amount] : parts) {
            sum += amount;
        }
        return sum;
    };
    const std::string holding = metrics_until([](const std::map<std::string, std::int64_t>& parts) {
        const auto found = parts.find("withdrawal_holds");
        return found != parts.end() && found->second == 250'000;
    });
    const std::map<std::string, std::int64_t> while_held = currency_parts(holding, kQuote);
    ASSERT_TRUE(while_held.contains("withdrawal_holds")) << holding;
    EXPECT_EQ(while_held.at("withdrawal_holds"), 250'000) << holding;
    EXPECT_EQ(while_held.at("accounts"), 4'000'000 - 250'000) << holding;
    EXPECT_EQ(currency_imbalance(holding, kQuote), 0) << holding;
    EXPECT_EQ(sum_of(while_held), currency_imbalance(holding, kQuote))
        << "the parts do not sum to the imbalance while a withdrawal is held\n"
        << holding;

    const auto settled = client::ask_admin(
        socket(),
        wire::AdminRequest{
            .action = wire::AdminAction::WITHDRAW_SETTLE, .uid = 100, .transaction = 1},
        {}, kWait, error);
    ASSERT_TRUE(settled.has_value()) << error;
    ASSERT_EQ(settled->result, 100) << settled->text;
    const std::string after = metrics_until([](const std::map<std::string, std::int64_t>& parts) {
        const auto found = parts.find("withdrawal_holds");
        return found == parts.end() || found->second == 0;
    });
    const std::map<std::string, std::int64_t> once_settled = currency_parts(after, kQuote);
    EXPECT_TRUE(!once_settled.contains("withdrawal_holds")
                || once_settled.at("withdrawal_holds") == 0)
        << after;
    EXPECT_EQ(sum_of(once_settled), currency_imbalance(after, kQuote)) << after;
}

TEST_F(AdminNode, TheClientTimeoutIsSetLiveAndAClientSilentPastItIsClosed) {
    const client::AdminAnswer set =
        ask(wire::AdminAction::SET, 0, 0, 0, "admin.client_timeout_ms=300");
    ASSERT_EQ(set.result, 100) << set.text;
    const client::AdminAnswer low =
        ask(wire::AdminAction::SET, 0, 0, 0, "admin.client_timeout_ms=50");
    EXPECT_EQ(low.result, kField) << "below its range, 100: " << low.text;
    std::string error;
    auto silent = client::Connection::open_local(socket(), error);
    ASSERT_NE(silent, nullptr) << error;
    const auto began = std::chrono::steady_clock::now();
    EXPECT_FALSE(silent->next(kWait).has_value());
    EXPECT_TRUE(silent->closed()) << "a silent connection was held";
    EXPECT_LT(std::chrono::steady_clock::now() - began, 10s) << "closed at the default, not 300 ms";
    EXPECT_GE(log_lines("admin_client_dropped", {"no whole request within admin.client_timeout_ms"})
                  .size(),
              1U);
}

TEST_F(AdminNode, ASessionsReloadMovesTheConfiguredGaugeAndIsCommittedOnceTheGatewayHasIt) {
    const auto configured = [this] {
        const std::string metrics = scrape(c.metrics_port);
        const std::string name = "\noeme_gateway_sessions_configured ";
        const std::size_t at = metrics.find(name);
        return at == std::string::npos ? -1 : std::stoll(metrics.substr(at + name.size()));
    };
    ASSERT_EQ(configured(), 6);
    {
        std::ofstream out{c.gateway_sessions, std::ios::trunc};
        out << "1 100 " << hex(key_of(1)) << " 0 0 no\n"
            << "2 101 " << hex(key_of(2)) << " 0 0 no\n"
            << "3 102 " << hex(key_of(3)) << " 0 0 yes\n"
            << "5 0 " << hex(key_of(5)) << " 0 0 no drop_copy\n"
            << "6 101 " << hex(key_of(6)) << " 0 0 no drop_copy\n"
            << "7 104 " << hex(key_of(7)) << " 0 0 no\n"
            << "8 105 " << hex(key_of(8)) << " 0 0 no\n";
    }
    const client::AdminAnswer reloaded = ask(wire::AdminAction::RELOAD_SESSIONS, 0, 0);
    ASSERT_EQ(reloaded.result, 100) << reloaded.text;
    EXPECT_NE(reloaded.text.find("added 7 8; changed none; removed 4"), std::string::npos)
        << reloaded.text;
    EXPECT_EQ(configured(), 7) << "the gauge kept the start's count";
    const client::AdminAnswer again = ask(wire::AdminAction::RELOAD_SESSIONS, 0, 0);
    ASSERT_EQ(again.result, 100) << again.text;
    EXPECT_NE(again.text.find("added none; changed none; removed none"), std::string::npos)
        << "the first reload was not committed: " << again.text;

    {
        std::ofstream out{c.gateway_sessions, std::ios::app};
        out << "9 not-an-account\n";
    }
    const client::AdminAnswer refused = ask(wire::AdminAction::RELOAD_SESSIONS, 0, 0);
    EXPECT_EQ(refused.result, kField) << refused.text;
    EXPECT_NE(refused.text.find("nothing changed"), std::string::npos) << refused.text;
    EXPECT_EQ(configured(), 7);
    EXPECT_TRUE(logged_in(8) != nullptr) << "the session added logs in";
}

TEST_F(AdminNode, ASessionsReloadTheGatewayDidNotTakeInTimeIsNotCommitted) {
    // A 0 ms wait is nearly always given up first: each try adds a session until one is not taken.
    std::optional<std::uint32_t> missed;
    for (std::uint32_t id = 7; id < 40 && !missed.has_value(); ++id) {
        {
            std::ofstream out{c.gateway_sessions, std::ios::trunc};
            out << "1 100 " << hex(key_of(1)) << " 0 0 no\n"
                << "2 101 " << hex(key_of(2)) << " 0 0 no\n"
                << "3 102 " << hex(key_of(3)) << " 0 0 yes\n"
                << "4 103 " << hex(key_of(4)) << " 2 2 no\n"
                << "5 0 " << hex(key_of(5)) << " 0 0 no drop_copy\n"
                << "6 101 " << hex(key_of(6)) << " 0 0 no drop_copy\n"
                << id << " 104 " << hex(key_of(static_cast<std::uint8_t>(id))) << " 0 0 no\n";
        }
        const auto [result, text] = node->node().reload_sessions(0ms);
        if (result == static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING)) {
            EXPECT_NE(text.find("the change is not committed"), std::string::npos) << text;
            missed = id;
        }
    }
    ASSERT_TRUE(missed.has_value()) << "the gateway took every reload within 0 ms";
    const client::AdminAnswer again = ask(wire::AdminAction::RELOAD_SESSIONS, 0, 0);
    EXPECT_EQ(again.result, 100) << again.text;
    EXPECT_NE(again.text.find("added " + std::to_string(*missed) + ";"), std::string::npos)
        << "the reload not taken was committed: " << again.text;
    EXPECT_TRUE(logged_in(*missed) != nullptr) << "the session added logs in";
}

// NEW_ORDER's post-only byte and ORDER_STATUS: bit 0 post-only, bits 1-2 the flags it keeps.
TEST_F(GatewayNode, AnOrdersFlagsTravelInNewOrderAndOrderStatus) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    constexpr auto kPostOnlyDay =
        static_cast<std::uint8_t>(1U | (static_cast<unsigned>(core::order_flags::kDay) << 1U));
    wire::NewOrder day = order(10, wire::kAsk, 100, 2);
    day.post_only = kPostOnlyDay;
    s->place(day);
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->place(order(11, wire::kAsk, 101, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);

    ASSERT_TRUE(s->state_request(7));
    std::map<std::int64_t, std::uint8_t> told;
    for (const auto& frame : answers(*s, 7)) {
        if (const auto o = wire::as<wire::OrderStatus>(frame)) {
            told[o->order_id] = o->post_only;
        }
    }
    ASSERT_EQ(told.size(), 2U);
    EXPECT_EQ(told[s->order_id(10)], kPostOnlyDay) << "post-only and DAY";
    EXPECT_EQ(told[s->order_id(11)], 0) << "neither";
}

class GatewayNodeBps : public GatewayNode {
protected:
    config::ReferenceData data() override {
        config::ReferenceData out = reference();
        out.symbols[0].spec.taker_fee = 10;
        out.symbols[0].spec.maker_fee = 5;
        out.symbols[0].spec.fee_mode = core::FeeMode::BPS;
        out.account_classes.push_back(
            config::ReferenceAccountClass{.id = 8, .fee_discount_bps = 5'000});
        out.accounts.clear();
        out.accounts.push_back(config::ReferenceAccounts{.uid = 100});
        out.accounts.push_back(config::ReferenceAccounts{.uid = 101, .account_class = 8});
        out.accounts.push_back(config::ReferenceAccounts{.uid = 102, .count = 2});
        return out;
    }
};

TEST_F(GatewayNodeBps, AFillReportsTheListFee) {
    auto seller = logged_in(1);
    auto buyer = logged_in(2);
    ASSERT_TRUE(seller && buyer);
    seller->place(order(10, wire::kAsk, 10'001, 1));
    ASSERT_EQ(next<wire::Ack>(*seller).value_or(wire::Ack{}).result, 100);
    buyer->place(order(20, wire::kBid, 10'001, 1));
    ASSERT_EQ(next<wire::Ack>(*buyer).value_or(wire::Ack{}).result, 100);

    // 10 bps of 10,001 is 10.001, listed as 11; 5 bps is 5.0005, listed as 6.
    const auto taker = next<wire::Fill>(*buyer);
    ASSERT_TRUE(taker.has_value());
    EXPECT_EQ(taker->flags & wire::kFeeKnown, wire::kFeeKnown);
    EXPECT_EQ(taker->fee_currency, kQuote);
    EXPECT_EQ(taker->fee, 11) << "the list fee, not the class's 6";
    const auto maker = next<wire::Fill>(*seller);
    ASSERT_TRUE(maker.has_value());
    EXPECT_EQ(maker->fee, 6);

    ASSERT_TRUE(buyer->state_request(3));
    std::map<std::int32_t, std::int64_t> balances;
    for (const auto& frame : answers(*buyer, 3)) {
        if (const auto b = wire::as<wire::Balance>(frame)) {
            balances[b->currency] = b->amount;
        }
    }
    EXPECT_EQ(balances[kQuote], 1'000'000 - 10'001 - 6);
    EXPECT_EQ(balances[kBase], 1'000'000 + 1);
}

TEST_F(AdminNode, EndOfDayExpiresTheDayOrders) {
    auto s = logged_in(1);
    ASSERT_TRUE(s);
    wire::NewOrder day = order(1, wire::kAsk, 100, 2);
    day.post_only = static_cast<std::uint8_t>(core::order_flags::kDay << 1U);
    s->place(day);
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->place(order(2, wire::kAsk, 101, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);

    const client::AdminAnswer ended = ask(wire::AdminAction::END_OF_DAY, kSymbol, 0);
    EXPECT_EQ(ended.result, 100) << ended.text;
    EXPECT_EQ(ended.text, "END_OF_DAY: SUCCESS\n");
    const auto expired = next<wire::OrderDone>(*s);
    ASSERT_TRUE(expired.has_value());
    EXPECT_EQ(expired->order_id, s->order_id(1));
    EXPECT_EQ(expired->why, wire::Why::EXPIRED);
    EXPECT_EQ(expired->size, 2);

    s->cancel(s->order_id(2), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100) << "a plain order stays";
    const auto cancelled = next<wire::OrderDone>(*s);
    ASSERT_TRUE(cancelled.has_value());
    EXPECT_EQ(cancelled->why, wire::Why::CANCELLED);
    s->cancel(s->order_id(1), kSymbol);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, -3002) << "the DAY order is gone";

    EXPECT_EQ(ask(wire::AdminAction::END_OF_DAY, kSymbol, 0, 1).result, 100) << "every symbol";
    EXPECT_EQ(ask(wire::AdminAction::END_OF_DAY, 999, 0).result, 100) << "an unknown symbol";
    EXPECT_TRUE(node->logged("admin"));
}

TEST_F(AdminNode, TheOldestTicketGoesPastFourThousandNinetySix) {
    constexpr auto kAccepted = static_cast<std::int32_t>(core::CommandResultCode::ACCEPTED);
    constexpr int kTickets = 4'097;
    std::vector<std::int64_t> tickets;
    tickets.reserve(kTickets);
    for (int i = 0; i < kTickets; ++i) {
        std::string error;
        const auto accepted =
            client::ask_admin(socket(),
                              wire::AdminRequest{.action = wire::AdminAction::ADJUST_BALANCE_NOWAIT,
                                                 .uid = 100,
                                                 .value = 1,
                                                 .transaction = 10'000 + i,
                                                 .currency = kQuote},
                              {}, kWait, error);
        ASSERT_TRUE(accepted.has_value()) << i << ": " << error;
        ASSERT_EQ(accepted->result, kAccepted) << i << ": " << accepted->text;
        const std::size_t at = accepted->text.find(" ticket ");
        ASSERT_NE(at, std::string::npos) << accepted->text;
        tickets.push_back(std::stoll(accepted->text.substr(at + 8)));
    }
    const auto await = [this](std::int64_t ticket) {
        std::string error;
        const auto answer = client::ask_admin(
            socket(),
            wire::AdminRequest{
                .action = wire::AdminAction::AWAIT_RESULT, .value = ticket, .transaction = 10'000},
            {}, kWait, error);
        EXPECT_TRUE(answer.has_value()) << error;
        return answer.value_or(client::AdminAnswer{.result = 1, .text = {}});
    };
    EXPECT_EQ(await(tickets.front()).result, kField) << "the oldest of 4,097 is let go";
    const client::AdminAnswer second = await(tickets[1]);
    EXPECT_EQ(second.result, 100) << second.text;
    EXPECT_EQ(second.text, "SUCCESS\n");
    EXPECT_EQ(await(tickets.back()).result, 100);
}

#ifdef OEME_CONFIG_BINARY
std::pair<int, std::string> config_admin(const std::string& socket, const std::string& args) {
    std::string out;
    const std::string command =
        std::string{OEME_CONFIG_BINARY} + " admin " + socket + " " + args + " 2>&1";
    std::FILE* pipe = ::popen(command.c_str(), "r");
    if (pipe == nullptr) {
        return {-1, out};
    }
    std::array<char, 512> chunk{};
    while (std::fgets(chunk.data(), static_cast<int>(chunk.size()), pipe) != nullptr) {
        out += chunk.data();
    }
    const int status = ::pclose(pipe);
    return {WIFEXITED(status) ? WEXITSTATUS(status) : -1, out};
}

TEST_F(AdminNode, OemeConfigExitsThreeOnAcceptedAndItsHaltAllHaltsTheVenue) {
    // 0 on SUCCESS, 3 on ACCEPTED (in the sequence, its result not known yet), 1 otherwise.
    const auto [accepted, accepted_text] = config_admin(
        socket(), "adjust-balance-nowait uid=100 value=50 transaction=3000 currency=15");
    EXPECT_EQ(accepted, 3) << accepted_text;
    EXPECT_EQ(accepted_text.rfind("ACCEPTED\nsequence ", 0), 0U) << accepted_text;
    const auto [halted, halted_text] = config_admin(socket(), "halt-all");
    EXPECT_EQ(halted, 0) << halted_text;
    EXPECT_NE(halted_text.find("halted 1 of 1"), std::string::npos) << halted_text;
    const auto [resumed, resumed_text] = config_admin(socket(), "resume-all");
    EXPECT_EQ(resumed, 0) << resumed_text;
    EXPECT_NE(resumed_text.find("resumed 1 of 1"), std::string::npos) << resumed_text;
    const auto [again, again_text] = config_admin(socket(), "resume-all");
    EXPECT_EQ(again, 1) << again_text;
    EXPECT_EQ(again_text.rfind("GATEWAY_FIELD\n", 0), 0U) << "no halt-all in force: " << again_text;
}

TEST_F(AdminNode, OemeConfigRefusesASymbolOrCurrencyPastThirtyTwoBitsAndSendsNothing) {
    const auto [halt, halt_text] = config_admin(socket(), "halt symbol=4294967536");
    EXPECT_EQ(halt, 2) << halt_text;
    EXPECT_NE(halt_text.find("symbol=4294967536 is outside a 32-bit number"), std::string::npos)
        << halt_text;
    const auto [low, low_text] = config_admin(
        socket(), "adjust-balance uid=100 currency=-2147483649 value=1 transaction=3100");
    EXPECT_EQ(low, 2) << low_text;
    EXPECT_NE(low_text.find("currency=-2147483649 is outside a 32-bit number"), std::string::npos)
        << low_text;
    const auto [nowhere, nowhere_text] =
        config_admin(c.journal_dir + "/no-such-admin.sock", "halt symbol=4294967536");
    EXPECT_EQ(nowhere, 2) << nowhere_text;
    EXPECT_NE(nowhere_text.find("is outside a 32-bit number"), std::string::npos) << nowhere_text;

    auto s = logged_in(1);
    ASSERT_TRUE(s);
    s->place(order(1, wire::kAsk, 100, 1));
    ASSERT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);
    s->move(s->order_id(1), kSymbol, 101);
    EXPECT_EQ(next<wire::Ack>(*s).value_or(wire::Ack{}).result, 100);

    const auto [largest, largest_text] = config_admin(socket(), "halt symbol=2147483647");
    EXPECT_NE(largest, 2) << largest_text;
    EXPECT_EQ(largest_text.find("outside a 32-bit number"), std::string::npos) << largest_text;
    EXPECT_FALSE(largest_text.empty());
}
#endif

} // namespace
} // namespace oeme::gateway
