// SPDX-License-Identifier: Apache-2.0

#include "oeme/client/client.hpp"
#include "oeme/client/order_ids.hpp"

#include "support/ports.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::client {
namespace {

class Listener {
public:
    Listener() : port_{oeme::test::reserve_port()}, fd_{::socket(AF_INET, SOCK_STREAM, 0)} {
        const int one = 1;
        static_cast<void>(::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)));
        sockaddr_in where{};
        where.sin_family = AF_INET;
        where.sin_port = htons(port_);
        where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        listening_ = fd_ >= 0
                     && ::bind(fd_, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0
                     && ::listen(fd_, 64) == 0;
    }
    ~Listener() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    Listener(const Listener&) = delete;
    Listener& operator=(const Listener&) = delete;

    [[nodiscard]] bool listening() const noexcept { return listening_; }

    [[nodiscard]] std::unique_ptr<Session> session() const {
        std::string error;
        auto connection = Connection::open("127.0.0.1", port_, error);
        EXPECT_NE(connection, nullptr) << error;
        if (connection == nullptr) {
            return nullptr;
        }
        return std::make_unique<Session>(std::move(connection), 1, wire::Key{});
    }

    [[nodiscard]] std::unique_ptr<Connection> open_connection() const {
        std::string error;
        auto opened = Connection::open("127.0.0.1", port_, error);
        EXPECT_NE(opened, nullptr) << error;
        return opened;
    }

    [[nodiscard]] int accept() const noexcept { return ::accept(fd_, nullptr, nullptr); }

private:
    std::uint16_t port_;
    int fd_;
    bool listening_ = false;
};

std::string text_of(const std::filesystem::path& path) {
    std::ifstream in{path, std::ios::binary};
    return {std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
}

void write_text(const std::filesystem::path& path, std::string_view text) {
    std::ofstream out{path, std::ios::binary | std::ios::trunc};
    out << text;
}

TEST(KeepNumbering, ARestartNumbersAboveTheReservation) {
    const test::TempFolder folder{"keep_numbering"};
    const std::string path = (folder.path() / "numbering").string();
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    std::string error;
    {
        const auto first = listener.session();
        ASSERT_NE(first, nullptr);
        ASSERT_TRUE(first->keep_numbering(path, error, 10)) << error;
        EXPECT_EQ(text_of(path), "10\n");
        EXPECT_EQ(first->cancel(1, 1), 1U);
        EXPECT_EQ(first->cancel(2, 1), 2U);
        EXPECT_EQ(first->cancel(3, 1), 3U);
        EXPECT_EQ(text_of(path), "10\n") << "the file is written once a reservation, not a command";
    }
    const auto second = listener.session();
    ASSERT_NE(second, nullptr);
    ASSERT_TRUE(second->keep_numbering(path, error, 10)) << error;
    EXPECT_EQ(second->next_client_seq(), 11U);
    EXPECT_EQ(text_of(path), "20\n");
    EXPECT_EQ(second->cancel(4, 1), 11U);
    EXPECT_FALSE(std::filesystem::exists(path + ".tmp"));
}

TEST(KeepNumbering, ACommandPastTheCeilingWritesTheNext) {
    const test::TempFolder folder{"keep_numbering"};
    const std::string path = (folder.path() / "numbering").string();
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    const auto s = listener.session();
    ASSERT_NE(s, nullptr);
    std::string error;
    ASSERT_TRUE(s->keep_numbering(path, error, 2)) << error;
    EXPECT_EQ(text_of(path), "2\n");
    EXPECT_EQ(s->cancel(1, 1), 1U);
    EXPECT_EQ(s->cancel(2, 1), 2U);
    EXPECT_EQ(text_of(path), "2\n");
    EXPECT_EQ(s->cancel(3, 1), 3U);
    EXPECT_EQ(text_of(path), "4\n");
    EXPECT_TRUE(s->numbering_error().empty()) << s->numbering_error();
    EXPECT_EQ(s->cancel(4, 1), 4U);
    EXPECT_EQ(s->cancel(5, 1), 5U);
    EXPECT_EQ(text_of(path), "6\n");
}

TEST(KeepNumbering, AnUnwritableFileRefusesTheCommand) {
    const test::TempFolder folder{"keep_numbering"};
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    std::string error;
    {
        const auto s = listener.session();
        ASSERT_NE(s, nullptr);
        const std::string nowhere = (folder.path() / "missing" / "numbering").string();
        EXPECT_FALSE(s->keep_numbering(nowhere, error, 4));
        EXPECT_FALSE(error.empty());
        EXPECT_FALSE(std::filesystem::exists(nowhere));
    }
    const std::filesystem::path gone = folder.path() / "gone";
    std::filesystem::create_directories(gone);
    const std::string path = (gone / "numbering").string();
    const auto s = listener.session();
    ASSERT_NE(s, nullptr);
    error.clear();
    ASSERT_TRUE(s->keep_numbering(path, error, 1)) << error;
    EXPECT_EQ(s->cancel(1, 1), 1U);
    std::filesystem::remove_all(gone);
    EXPECT_EQ(s->cancel(2, 1), 0U);
    EXPECT_FALSE(s->numbering_error().empty());
    EXPECT_EQ(s->next_client_seq(), 2U);
    EXPECT_EQ(s->cancel(2, 1), 0U) << "still no ceiling, still not sent";
    std::filesystem::create_directories(gone);
    EXPECT_EQ(s->cancel(2, 1), 2U);
    EXPECT_TRUE(s->numbering_error().empty());
    EXPECT_EQ(text_of(path), "2\n");
}

TEST(KeepNumbering, AGarbledFileIsRefused) {
    const test::TempFolder folder{"keep_numbering"};
    const std::string path = (folder.path() / "numbering").string();
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    for (const std::string_view garbled :
         {std::string_view{""}, std::string_view{"\n"}, std::string_view{"twelve\n"},
          std::string_view{"12x\n"}, std::string_view{"-5\n"}, std::string_view{"12\n13\n"},
          std::string_view{"12 \n"}, std::string_view{"18446744073709551616\n"}}) {
        write_text(path, garbled);
        const auto s = listener.session();
        ASSERT_NE(s, nullptr);
        std::string error;
        EXPECT_FALSE(s->keep_numbering(path, error)) << "taken: \"" << garbled << "\"";
        EXPECT_NE(error.find("not a client_seq ceiling"), std::string::npos) << error;
        EXPECT_EQ(text_of(path), garbled);
        EXPECT_EQ(s->next_client_seq(), 1U);
    }
    write_text(path, "41");
    const auto s = listener.session();
    ASSERT_NE(s, nullptr);
    std::string error;
    ASSERT_TRUE(s->keep_numbering(path, error, 5)) << error;
    EXPECT_EQ(s->next_client_seq(), 42U);
    EXPECT_EQ(text_of(path), "46\n");
}

TEST(OrderIds, OrdersInOneMicrosecondTakeDifferentIncreasingIds) {
    OrderIds ids;
    constexpr std::int64_t kNow = 1'766'000'000'000'000; // a microsecond of 2025, past 2^40
    const std::int64_t first = ids.next(kNow);
    const std::int64_t second = ids.next(kNow);
    const std::int64_t third = ids.next(kNow);
    EXPECT_EQ(second, first + 1);
    EXPECT_EQ(third, second + 1);
    for (const std::int64_t id : {first, second, third}) {
        EXPECT_GE(id, 1);
        EXPECT_LE(id, wire::kMaxClientOrderId) << "an id is kept to the client's 40 bits";
    }
    EXPECT_EQ(first, kNow & wire::kMaxClientOrderId);
    EXPECT_EQ(ids.next(kNow - 1'000'000), third + 1);
    EXPECT_EQ(ids.next(kNow + 1'000'000), (kNow + 1'000'000) & wire::kMaxClientOrderId);
}

TEST(OrderIds, TheClocksRoundPassesOverZero) {
    // A clock of exactly 2^40 us would give 0, which the gateway refuses.
    OrderIds ids;
    constexpr std::int64_t kRound = std::int64_t{1} << wire::kClientIdBits;
    EXPECT_EQ(ids.next(kRound), 1);
    EXPECT_EQ(ids.next(kRound), 2);
    EXPECT_EQ(ids.next(kRound + wire::kMaxClientOrderId), wire::kMaxClientOrderId);
    EXPECT_EQ(ids.next(kRound + wire::kMaxClientOrderId), 1) << "the next round, past its 0";
}

TEST(OrderIds, IdNSetsTheIdTheGatewayTakes) {
    EXPECT_EQ(given_cl_ord_id("id=42"), std::optional<std::int64_t>{42});
    EXPECT_EQ(given_cl_ord_id("id=1"), std::optional<std::int64_t>{1});
    EXPECT_EQ(given_cl_ord_id("id=1099511627775"),
              std::optional<std::int64_t>{wire::kMaxClientOrderId});
}

TEST(OrderIds, AnIdTheGatewayWouldRefuseIsNoId) {
    for (const std::string_view argument :
         {"id=0", "id=1099511627776", "id=-3", "id=", "id=12x", "id= 5", "ID=5", "ioc", "42"}) {
        EXPECT_EQ(given_cl_ord_id(argument), std::nullopt) << argument;
    }
}

class FakeFeed {
public:
    explicit FakeFeed(int fd) : fd_{fd} {}
    ~FakeFeed() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    FakeFeed(const FakeFeed&) = delete;
    FakeFeed& operator=(const FakeFeed&) = delete;

    [[nodiscard]] bool open() const noexcept { return fd_ >= 0; }

    void snapshot(std::int32_t symbol, std::int64_t seq) {
        std::vector<std::byte> frame(wire::snapshot_length(0));
        static_cast<void>(
            wire::put_snapshot(frame.data(), wire::BookSnapshot{.symbol = symbol, .seq = seq},
                               std::span<const wire::Level>{}, std::span<const wire::Level>{}));
        write(frame);
    }

    void batch(std::int32_t symbol, std::int64_t first, std::int64_t last) {
        std::vector<std::byte> frame(wire::batch_length(0));
        const wire::Header header{.length = wire::batch_length(0),
                                  .type = static_cast<std::uint16_t>(wire::Type::BATCH)};
        const wire::Batch head{.symbol = symbol, .first_seq = first, .last_seq = last};
        std::memcpy(frame.data(), &header, sizeof(header));
        std::memcpy(frame.data() + sizeof(header), &head, sizeof(head));
        write(frame);
    }

    void refuse(std::int32_t symbol, wire::GatewayResult result) {
        std::vector<std::byte> frame(wire::kFrameLength<wire::SubscribeRejected>);
        static_cast<void>(wire::put(
            frame.data(), wire::SubscribeRejected{.symbol = symbol,
                                                  .result = static_cast<std::int32_t>(result)}));
        write(frame);
    }

private:
    void write(std::span<const std::byte> frame) {
        const ssize_t sent = ::send(fd_, frame.data(), frame.size(), MSG_NOSIGNAL);
        EXPECT_EQ(sent, static_cast<ssize_t>(frame.size()));
    }

    int fd_;
};

template <class Done>
bool poll_until(Subscriber& subscriber, Done done) {
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds{2};
    while (!done()) {
        if (std::chrono::steady_clock::now() >= until) {
            return false;
        }
        static_cast<void>(subscriber.poll(std::chrono::milliseconds{50}));
    }
    return true;
}

struct Told {
    std::int32_t symbol = 0;
    Subscriber::Refusal refusal;
};

constexpr auto kThrottled = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
constexpr auto kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);

TEST(SubscriberRefusals, AGapsResubscriptionRefusedIsToldAsTheBooksLoss) {
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    Subscriber subscriber{listener.open_connection()};
    FakeFeed feed{listener.accept()};
    ASSERT_TRUE(feed.open());
    std::vector<Told> told;
    subscriber.on_refused([&told](std::int32_t symbol, const Subscriber::Refusal& refusal) {
        told.push_back({.symbol = symbol, .refusal = refusal});
    });

    ASSERT_TRUE(subscriber.subscribe(5, 10));
    feed.snapshot(5, 10);
    ASSERT_TRUE(poll_until(subscriber, [&] {
        const Book* book = subscriber.book(5);
        return book != nullptr && book->whole;
    }));
    feed.batch(5, 12, 12);
    feed.refuse(5, wire::GatewayResult::THROTTLED);
    ASSERT_TRUE(poll_until(subscriber, [&] { return subscriber.refused(5).has_value(); }));

    EXPECT_EQ(subscriber.gaps(), 1U);
    EXPECT_EQ(subscriber.book(5), nullptr) << "the book a gap lost is not kept as if whole";
    EXPECT_EQ(subscriber.refused(5)->result, kThrottled);
    EXPECT_TRUE(subscriber.refused(5)->after_gap);
    ASSERT_EQ(told.size(), 1U) << "told once, as it came";
    EXPECT_EQ(told[0].symbol, 5);
    EXPECT_EQ(told[0].refusal.result, kThrottled);
    EXPECT_TRUE(told[0].refusal.after_gap);

    ASSERT_TRUE(subscriber.subscribe(5, 10));
    EXPECT_EQ(subscriber.refused(5), std::nullopt);
    ASSERT_NE(subscriber.book(5), nullptr);
}

TEST(SubscriberRefusals, ARefusalNotAfterAGapIsToldWithoutIt) {
    const Listener listener;
    ASSERT_TRUE(listener.listening());
    Subscriber subscriber{listener.open_connection()};
    FakeFeed feed{listener.accept()};
    ASSERT_TRUE(feed.open());
    std::vector<Told> told;
    subscriber.on_refused([&told](std::int32_t symbol, const Subscriber::Refusal& refusal) {
        told.push_back({.symbol = symbol, .refusal = refusal});
    });

    ASSERT_TRUE(subscriber.subscribe(6, 10, true, false, true, true));
    feed.refuse(6, wire::GatewayResult::FIELD);
    ASSERT_TRUE(poll_until(subscriber, [&] { return subscriber.refused(6).has_value(); }));
    EXPECT_EQ(subscriber.refused(6)->result, kField);
    EXPECT_FALSE(subscriber.refused(6)->after_gap);
    EXPECT_EQ(subscriber.book(6), nullptr);

    ASSERT_TRUE(subscriber.subscribe(7, 10));
    feed.snapshot(7, 10);
    feed.batch(7, 12, 12);
    feed.snapshot(7, 20);
    ASSERT_TRUE(poll_until(subscriber, [&] {
        const Book* book = subscriber.book(7);
        return subscriber.gaps() == 1U && book != nullptr && book->whole && book->seq == 20;
    }));
    feed.refuse(7, wire::GatewayResult::THROTTLED);
    ASSERT_TRUE(poll_until(subscriber, [&] { return subscriber.refused(7).has_value(); }));
    EXPECT_FALSE(subscriber.refused(7)->after_gap);

    EXPECT_TRUE(subscriber.unsubscribe(6));
    EXPECT_EQ(subscriber.refused(6), std::nullopt);

    ASSERT_EQ(told.size(), 2U);
    EXPECT_EQ(told[0].symbol, 6);
    EXPECT_FALSE(told[0].refusal.after_gap);
    EXPECT_EQ(told[1].symbol, 7);
    EXPECT_FALSE(told[1].refusal.after_gap);
    EXPECT_EQ(subscriber.rejected(), 2U);
}

std::vector<std::byte> result_frame(std::uint64_t request,
                                    std::int32_t result,
                                    std::uint16_t flags,
                                    std::string_view text) {
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminResult) + text.size());
    wire::put_with_text(frame.data(),
                        wire::AdminResult{.request = request, .result = result, .flags = flags},
                        text);
    return frame;
}

class FakeAdmin {
public:
    FakeAdmin(std::string path, std::vector<std::vector<std::byte>> frames)
        : path_{std::move(path)}, fd_{::socket(AF_UNIX, SOCK_STREAM, 0)} {
        sockaddr_un where{};
        where.sun_family = AF_UNIX;
        if (fd_ < 0 || path_.size() >= sizeof(where.sun_path)) {
            return;
        }
        std::memcpy(where.sun_path, path_.c_str(), path_.size() + 1);
        listening_ = ::bind(fd_, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) == 0
                     && ::listen(fd_, 1) == 0;
        if (listening_) {
            thread_ = std::thread{[this, sent = std::move(frames)] { serve(sent); }};
        }
    }
    ~FakeAdmin() {
        if (fd_ >= 0) {
            ::shutdown(fd_, SHUT_RDWR);
        }
        if (thread_.joinable()) {
            thread_.join();
        }
        if (fd_ >= 0) {
            ::close(fd_);
        }
        ::unlink(path_.c_str());
    }
    FakeAdmin(const FakeAdmin&) = delete;
    FakeAdmin& operator=(const FakeAdmin&) = delete;

    [[nodiscard]] bool listening() const noexcept { return listening_; }

private:
    void serve(const std::vector<std::vector<std::byte>>& frames) const {
        const int client = ::accept(fd_, nullptr, nullptr);
        if (client < 0) {
            return;
        }
        std::array<std::byte, 512> in{};
        std::size_t got = 0;
        while (got < sizeof(wire::Header) + sizeof(wire::AdminRequest)) {
            const ssize_t n = ::recv(client, in.data() + got, in.size() - got, 0);
            if (n <= 0) {
                break;
            }
            got += static_cast<std::size_t>(n);
        }
        for (const std::vector<std::byte>& frame : frames) {
            static_cast<void>(::send(client, frame.data(), frame.size(), MSG_NOSIGNAL));
        }
        ::close(client);
    }

    std::string path_;
    int fd_;
    bool listening_ = false;
    std::thread thread_;
};

constexpr std::chrono::seconds kAdminWait{10};

TEST(AskAdmin, ReadsTheFramesOfAnAnswerUntilOneIsNotMarkedMore) {
    const test::TempFolder folder{"ask_admin"};
    const std::string path = (folder.path() / "admin.sock").string();
    const FakeAdmin admin{path,
                          {result_frame(12, 100, wire::kAdminMore, "first line\n"),
                           result_frame(12, 100, wire::kAdminMore, "second line\n"),
                           result_frame(12, 100, wire::kAdminLast, "the sums hold\n")}};
    ASSERT_TRUE(admin.listening());
    std::string error;
    const std::optional<AdminAnswer> answer =
        ask_admin(path, wire::AdminRequest{.request = 12, .action = wire::AdminAction::BALANCE}, {},
                  kAdminWait, error);
    ASSERT_TRUE(answer.has_value()) << error;
    EXPECT_EQ(answer->result, 100);
    EXPECT_EQ(answer->text, "first line\nsecond line\nthe sums hold\n");
}

TEST(AskAdmin, AContinuationOfAnotherRequestOrResultIsRefused) {
    const test::TempFolder folder{"ask_admin"};
    int channel = 0;
    for (const auto& [request, result] : {std::pair<std::uint64_t, std::int32_t>{13, 100},
                                          std::pair<std::uint64_t, std::int32_t>{12, -7008}}) {
        const std::string path =
            (folder.path() / ("admin" + std::to_string(++channel) + ".sock")).string();
        const FakeAdmin admin{path,
                              {result_frame(12, 100, wire::kAdminMore, "first line\n"),
                               result_frame(request, result, wire::kAdminLast, "last line\n")}};
        ASSERT_TRUE(admin.listening());
        std::string error;
        const std::optional<AdminAnswer> answer =
            ask_admin(path, wire::AdminRequest{.request = 12, .action = wire::AdminAction::BALANCE},
                      {}, kAdminWait, error);
        EXPECT_FALSE(answer.has_value()) << "request " << request << ", result " << result;
        EXPECT_NE(error.find("the answer could not be read"), std::string::npos) << error;
    }
}

TEST(AskAdmin, AChannelClosedPartWayThroughAnAnswerSaysPartOfItCame) {
    const test::TempFolder folder{"ask_admin"};
    const std::string path = (folder.path() / "admin.sock").string();
    const FakeAdmin admin{path, {result_frame(12, 100, wire::kAdminMore, "first line\n")}};
    ASSERT_TRUE(admin.listening());
    std::string error;
    const std::optional<AdminAnswer> answer =
        ask_admin(path, wire::AdminRequest{.request = 12, .action = wire::AdminAction::BALANCE}, {},
                  kAdminWait, error);
    EXPECT_FALSE(answer.has_value());
    EXPECT_NE(error.find("the node closed the channel (part of the answer came)"),
              std::string::npos)
        << error;
}

} // namespace
} // namespace oeme::client
