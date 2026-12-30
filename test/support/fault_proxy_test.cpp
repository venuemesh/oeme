// SPDX-License-Identifier: Apache-2.0

#include "support/fault_proxy.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::test {
namespace {

using namespace std::chrono_literals;
using Way = FaultProxy::Way;
using Cut = FaultProxy::Cut;

/// Generous, for a loaded host; waits end as soon as what they wait for is there.
constexpr std::chrono::milliseconds kWait{30'000};

class Socket {
public:
    explicit Socket(int fd = -1) : fd_{fd} {}
    ~Socket() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    Socket(Socket&& other) noexcept : fd_{other.fd_} { other.fd_ = -1; }
    Socket& operator=(Socket&& other) noexcept {
        std::swap(fd_, other.fd_);
        return *this;
    }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    [[nodiscard]] int fd() const noexcept { return fd_; }

private:
    int fd_;
};

class Server {
public:
    Server() : listener_{::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)} {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t length = sizeof(address);
        if (::bind(listener_.fd(), reinterpret_cast<const sockaddr*>(&address), sizeof(address))
                != 0
            || ::listen(listener_.fd(), 16) != 0
            || ::getsockname(listener_.fd(), reinterpret_cast<sockaddr*>(&address), &length) != 0) {
            ADD_FAILURE() << "the server cannot listen";
        }
        port_ = ntohs(address.sin_port);
    }
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

    [[nodiscard]] std::optional<Socket> accept(std::chrono::milliseconds wait = kWait) const {
        pollfd ready{.fd = listener_.fd(), .events = POLLIN, .revents = 0};
        if (::poll(&ready, 1, static_cast<int>(wait.count())) <= 0) {
            return std::nullopt;
        }
        const int fd = ::accept4(listener_.fd(), nullptr, nullptr, SOCK_CLOEXEC);
        if (fd < 0) {
            return std::nullopt;
        }
        return Socket{fd};
    }

private:
    Socket listener_;
    std::uint16_t port_ = 0;
};

Socket connect_to(std::uint16_t port) {
    Socket s{::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)};
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::connect(s.fd(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);
    return s;
}

bool send_text(const Socket& s, const std::string& text) {
    return ::send(s.fd(), text.data(), text.size(), MSG_NOSIGNAL)
           == static_cast<ssize_t>(text.size());
}

struct Read {
    std::string text;
    bool timed_out = false;
    bool ended = false;
    int error = 0;
};

Read read_once(const Socket& s, std::chrono::milliseconds wait = kWait) {
    Read out;
    pollfd ready{.fd = s.fd(), .events = POLLIN, .revents = 0};
    if (::poll(&ready, 1, static_cast<int>(wait.count())) <= 0) {
        out.timed_out = true;
        return out;
    }
    std::vector<char> buffer(65'536);
    const ssize_t n = ::recv(s.fd(), buffer.data(), buffer.size(), 0);
    if (n > 0) {
        out.text.assign(buffer.data(), static_cast<std::size_t>(n));
    } else if (n == 0) {
        out.ended = true;
    } else {
        out.error = errno;
    }
    return out;
}

std::string read_bytes(const Socket& s, std::size_t size, std::chrono::milliseconds wait = kWait) {
    std::string text;
    const auto deadline = std::chrono::steady_clock::now() + wait;
    while (text.size() < size) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (left.count() <= 0) {
            break;
        }
        const Read r = read_once(s, left);
        if (r.text.empty()) {
            break;
        }
        text += r.text;
    }
    return text;
}

struct Joined {
    Socket client;
    Socket server;
};

Joined join(const Server& server, FaultProxy& proxy) {
    Joined j{connect_to(proxy.port()), Socket{}};
    auto accepted = server.accept();
    EXPECT_TRUE(accepted.has_value()) << "the proxy did not connect to the server";
    if (accepted) {
        j.server = std::move(*accepted);
    }
    return j;
}

template <class Done>
bool eventually(Done done) {
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (!done()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

TEST(FaultProxy, ForwardsBothWaysAndCountsTheBytes) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    ASSERT_TRUE(send_text(j.client, "ping"));
    EXPECT_EQ(read_bytes(j.server, 4), "ping");
    ASSERT_TRUE(send_text(j.server, "pong!"));
    EXPECT_EQ(read_bytes(j.client, 5), "pong!");
    ASSERT_TRUE(proxy.await_forwarded(Way::BOTH, 9, kWait));
    EXPECT_EQ(proxy.forwarded(Way::TO_TARGET), 4U);
    EXPECT_EQ(proxy.forwarded(Way::TO_CLIENT), 5U);
    EXPECT_EQ(proxy.forwarded(Way::BOTH), 9U);
    EXPECT_EQ(proxy.accepted(), 1U);
}

TEST(FaultProxy, AStallHoldsEverythingThatWayUntilResumed) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    proxy.stall(Way::TO_TARGET);
    ASSERT_TRUE(send_text(j.client, "held"));
    EXPECT_TRUE(read_once(j.server, 300ms).timed_out) << "a stalled way let bytes through";
    ASSERT_TRUE(send_text(j.server, "back"));
    EXPECT_EQ(read_bytes(j.client, 4), "back");
    proxy.resume(Way::TO_TARGET);
    EXPECT_EQ(read_bytes(j.server, 4), "held") << "what was held goes once resumed";
}

TEST(FaultProxy, ADelayHoldsEachByteThatLong) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    proxy.delay(200ms, Way::TO_TARGET);
    const auto sent_at = std::chrono::steady_clock::now();
    ASSERT_TRUE(send_text(j.client, "late"));
    EXPECT_EQ(read_bytes(j.server, 4), "late");
    EXPECT_GE(std::chrono::steady_clock::now() - sent_at, 200ms);
    proxy.resume();
    const auto again_at = std::chrono::steady_clock::now();
    ASSERT_TRUE(send_text(j.client, "now"));
    EXPECT_EQ(read_bytes(j.server, 3), "now");
    EXPECT_LT(std::chrono::steady_clock::now() - again_at, 5s) << "the delay outlived resume";
}

TEST(FaultProxy, ADripSendsAFewBytesAtATimeAndKeepsThemInOrder) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    proxy.drip(10, 20ms, Way::TO_TARGET);
    std::string text;
    for (int i = 0; i < 10; ++i) {
        text += "0123456789";
    }
    const auto sent_at = std::chrono::steady_clock::now();
    ASSERT_TRUE(send_text(j.client, text));
    EXPECT_EQ(read_bytes(j.server, text.size()), text);
    // Ten drips of ten bytes, twenty milliseconds apart: at least nine gaps.
    EXPECT_GE(std::chrono::steady_clock::now() - sent_at, 180ms);
}

TEST(FaultProxy, ABlackHoleDropsOneWayAndLeavesTheOther) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    proxy.black_hole(Way::TO_TARGET);
    ASSERT_TRUE(send_text(j.client, "lost"));
    EXPECT_TRUE(read_once(j.server, 300ms).timed_out);
    ASSERT_TRUE(send_text(j.server, "kept"));
    EXPECT_EQ(read_bytes(j.client, 4), "kept");
    EXPECT_TRUE(eventually([&] { return proxy.dropped(Way::TO_TARGET) == 4; }));
    EXPECT_EQ(proxy.forwarded(Way::TO_TARGET), 0U);
    proxy.resume(Way::TO_TARGET);
    ASSERT_TRUE(send_text(j.client, "seen"));
    EXPECT_EQ(read_bytes(j.server, 4), "seen") << "what was dropped stays dropped";
}

TEST(FaultProxy, ACutResetsBothEndsOrClosesThem) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    {
        Joined j = join(server, proxy);
        proxy.cut(Cut::RESET);
        EXPECT_EQ(read_once(j.client).error, ECONNRESET);
        EXPECT_EQ(read_once(j.server).error, ECONNRESET);
    }
    ASSERT_TRUE(proxy.await_open(0, kWait));
    {
        Joined j = join(server, proxy);
        proxy.cut(Cut::CLOSE);
        EXPECT_TRUE(read_once(j.client).ended);
        EXPECT_TRUE(read_once(j.server).ended);
    }
    EXPECT_EQ(proxy.accepted(), 2U) << "a connection after a cut is served";
}

TEST(FaultProxy, ACutAfterSomeBytesEndsTheConnectionInTheMiddleOfAMessage) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    proxy.cut_after(5, Way::TO_TARGET, Cut::CLOSE);
    ASSERT_TRUE(send_text(j.client, "0123456789"));
    EXPECT_EQ(read_bytes(j.server, 10), "01234");
    EXPECT_TRUE(read_once(j.server).ended);
    EXPECT_TRUE(eventually([&] { return proxy.forwarded(Way::TO_TARGET) == 5; }));
}

TEST(FaultProxy, ACutAfterAskedBeforeAConnectionWaitsForTheNext) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    proxy.cut_after(3, Way::TO_CLIENT, Cut::RESET);
    Joined j = join(server, proxy);
    ASSERT_TRUE(send_text(j.server, "abcdef"));
    // A reset may take the three bytes with it: at most they come, then the reset.
    const std::string got = read_bytes(j.client, 6);
    EXPECT_TRUE(std::string{"abc"}.starts_with(got)) << got;
    const Read after = read_once(j.client);
    EXPECT_TRUE(after.error == ECONNRESET || after.ended) << after.text;
    EXPECT_TRUE(eventually([&] { return proxy.forwarded(Way::TO_CLIENT) == 3; }));
}

TEST(FaultProxy, AHalfCloseEndsOneWayAndTheOtherStillWorks) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    Joined j = join(server, proxy);
    ASSERT_TRUE(send_text(j.client, "last"));
    ASSERT_TRUE(proxy.await_forwarded(Way::TO_TARGET, 4, kWait));
    proxy.half_close(Way::TO_TARGET);
    EXPECT_EQ(read_bytes(j.server, 4), "last");
    EXPECT_TRUE(read_once(j.server).ended) << "the server reads the end of the stream";
    ASSERT_TRUE(send_text(j.server, "still"));
    EXPECT_EQ(read_bytes(j.client, 5), "still");
    ASSERT_TRUE(send_text(j.client, "gone"));
    EXPECT_TRUE(eventually([&] { return proxy.dropped(Way::TO_TARGET) == 4; }))
        << "what the client sends after the half close is thrown away";
    EXPECT_EQ(proxy.forwarded(Way::TO_TARGET), 4U);
}

TEST(FaultProxy, WhileRefusingANewConnectionIsResetAndTheServerNeverSeesIt) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port()};
    proxy.refuse(true);
    Socket refused = connect_to(proxy.port());
    EXPECT_EQ(read_once(refused).error, ECONNRESET);
    EXPECT_FALSE(server.accept(300ms).has_value());
    proxy.refuse(false);
    Joined j = join(server, proxy);
    ASSERT_TRUE(send_text(j.client, "in"));
    EXPECT_EQ(read_bytes(j.server, 2), "in");
}

TEST(FaultProxy, AStalledWayPushesBackOnItsSender) {
    Server server;
    FaultProxy proxy{"127.0.0.1", server.port(), FaultProxy::Options{.socket_buffer = 16 * 1'024}};
    Joined j = join(server, proxy);
    proxy.stall(Way::TO_TARGET);
    const std::string block(4'096, 'x');
    std::size_t sent = 0;
    for (int i = 0; i < 4'096; ++i) {
        const ssize_t n =
            ::send(j.client.fd(), block.data(), block.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n < 0) {
            EXPECT_EQ(errno, EAGAIN);
            break;
        }
        sent += static_cast<std::size_t>(n);
    }
    EXPECT_LT(sent, std::size_t{4'096} * block.size()) << "the sender never blocked";
    proxy.resume(Way::TO_TARGET);
    EXPECT_EQ(read_bytes(j.server, sent).size(), sent) << "every byte held arrives";
}

TEST(FaultProxy, ARetargetedProxySendsNewConnectionsToTheNewServer) {
    Server first;
    Server second;
    FaultProxy proxy{"127.0.0.1", first.port()};
    Joined old = join(first, proxy);
    proxy.retarget("127.0.0.1", second.port());
    Joined now = join(second, proxy);
    ASSERT_TRUE(send_text(now.client, "new"));
    EXPECT_EQ(read_bytes(now.server, 3), "new");
    ASSERT_TRUE(send_text(old.client, "old"));
    EXPECT_EQ(read_bytes(old.server, 3), "old") << "an open connection stays with the old";
}

TEST(FaultProxy, AServerThatIsDownMakesTheConnectionReset) {
    std::uint16_t gone = 0;
    {
        Server server;
        gone = server.port();
    }
    FaultProxy proxy{"127.0.0.1", gone};
    Socket s = connect_to(proxy.port());
    EXPECT_EQ(read_once(s).error, ECONNRESET);
    EXPECT_EQ(proxy.open_connections(), 0U);
}

} // namespace
} // namespace oeme::test
