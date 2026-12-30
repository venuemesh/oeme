// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/metrics_server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>

namespace oeme::core {
namespace {

std::string exchange_once(std::uint16_t port, const std::string& request) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_GE(fd, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(port);
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) != 0) {
        ::close(fd);
        ADD_FAILURE() << "connect";
        return {};
    }
    EXPECT_EQ(::send(fd, request.data(), request.size(), 0), static_cast<ssize_t>(request.size()));
    std::string answer;
    std::array<char, 4096> chunk{};
    while (true) {
        const ssize_t got = ::recv(fd, chunk.data(), chunk.size(), 0);
        if (got <= 0) {
            break;
        }
        answer.append(chunk.data(), static_cast<std::size_t>(got));
    }
    ::close(fd);
    return answer;
}

std::string get(std::uint16_t port, const std::string& path) {
    return exchange_once(port, "GET " + path + " HTTP/1.1\r\nHost: localhost\r\n\r\n");
}

TEST(MetricsServer, ServesTheMetricsTheCallbackRenders) {
    std::atomic<int> renders{0};
    MetricsServer server{0,
                         [&] {
                             ++renders;
                             return std::string{"oeme_up 1\n"};
                         },
                         {},
                         "127.0.0.1"};
    ASSERT_NE(server.port(), 0);
    const std::string answer = get(server.port(), "/metrics");
    EXPECT_TRUE(answer.starts_with("HTTP/1.1 200 OK\r\n")) << answer;
    EXPECT_NE(answer.find("Content-Type: text/plain; version=0.0.4"), std::string::npos) << answer;
    EXPECT_NE(answer.find("Content-Length: 10\r\n"), std::string::npos) << answer;
    EXPECT_TRUE(answer.ends_with("\r\n\r\noeme_up 1\n")) << answer;
    EXPECT_EQ(renders.load(), 1);
    EXPECT_TRUE(get(server.port(), "/metrics?x=1").starts_with("HTTP/1.1 200 OK"))
        << "a query is not the path";
    EXPECT_EQ(server.requests(), 2U);
}

TEST(MetricsServer, SaysWhetherTheCoreIsWell) {
    std::atomic<bool> well{true};
    MetricsServer server{0, [] { return std::string{}; }, [&] { return well.load(); }, "127.0.0.1"};
    EXPECT_TRUE(get(server.port(), "/healthz").starts_with("HTTP/1.1 200 OK")) << "well";
    well = false;
    const std::string failing = get(server.port(), "/healthz");
    EXPECT_TRUE(failing.starts_with("HTTP/1.1 503 ")) << failing;
    EXPECT_TRUE(failing.ends_with("failing\n")) << failing;
}

TEST(MetricsServer, AnswersEachProbeAtItsPathWithWhatFails) {
    std::string stalled;
    std::mutex mutex;
    MetricsServer server{0,
                         [] { return std::string{}; },
                         {},
                         "127.0.0.1",
                         {{"/livez",
                           [&] {
                               const std::lock_guard lock{mutex};
                               return stalled;
                           }},
                          {"/readyz", [] { return std::string{"not serving"}; }}}};
    EXPECT_TRUE(get(server.port(), "/livez").starts_with("HTTP/1.1 200 OK")) << "nothing fails";
    {
        const std::lock_guard lock{mutex};
        stalled = "the journal stage holds work";
    }
    const std::string failing = get(server.port(), "/livez");
    EXPECT_TRUE(failing.starts_with("HTTP/1.1 503 ")) << failing;
    EXPECT_TRUE(failing.ends_with("the journal stage holds work\n")) << "it says what: " << failing;
    const std::string ready = get(server.port(), "/readyz");
    EXPECT_TRUE(ready.starts_with("HTTP/1.1 503 ")) << ready;
    const std::string unknown = get(server.port(), "/nothing");
    EXPECT_TRUE(unknown.starts_with("HTTP/1.1 404 ")) << unknown;
    EXPECT_NE(unknown.find("/livez, /readyz"), std::string::npos) << "the paths are listed";
}

TEST(MetricsServer, AnswersAnythingElseWithAnError) {
    MetricsServer server{0, [] { return std::string{"x 1\n"}; }, {}, "127.0.0.1"};
    EXPECT_TRUE(get(server.port(), "/").starts_with("HTTP/1.1 404 ")) << "an unknown path";
    EXPECT_TRUE(exchange_once(server.port(), "POST /metrics HTTP/1.1\r\n\r\n")
                    .starts_with("HTTP/1.1 405 "));
    const std::string head = exchange_once(server.port(), "HEAD /metrics HTTP/1.1\r\n\r\n");
    EXPECT_TRUE(head.starts_with("HTTP/1.1 200 OK")) << head;
    EXPECT_TRUE(head.ends_with("\r\n\r\n")) << "a HEAD has no body: " << head;
}

TEST(MetricsServer, AClientThatSendsNothingDoesNotHoldIt) {
    MetricsServer server{0, [] { return std::string{"x 1\n"}; }, {}, "127.0.0.1"};
    const int idle = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(server.port());
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::connect(idle, reinterpret_cast<const sockaddr*>(&where), sizeof(where)), 0);
    const auto began = std::chrono::steady_clock::now();
    EXPECT_TRUE(get(server.port(), "/metrics").starts_with("HTTP/1.1 200 OK"));
    EXPECT_LT(std::chrono::steady_clock::now() - began, std::chrono::seconds{3});
    ::close(idle);
}

TEST(MetricsServer, AClientThatSendsAByteAtATimeDoesNotHoldIt) {
    // Each byte comes well inside a read's timeout; the request as a whole has its own.
    MetricsServer server{0, [] { return std::string{"x 1\n"}; }, {}, "127.0.0.1"};
    const int slow = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(server.port());
    where.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::connect(slow, reinterpret_cast<const sockaddr*>(&where), sizeof(where)), 0);
    std::atomic<bool> done{false};
    std::thread dribble{[&] {
        const std::string line = "GET /metrics HTTP/1.1\r\nX: y\r\n";
        for (int i = 0; i < 100 && !done.load(); ++i) {
            const char byte = line[static_cast<std::size_t>(i) % line.size()];
            static_cast<void>(::send(slow, &byte, 1, MSG_NOSIGNAL));
            std::this_thread::sleep_for(std::chrono::milliseconds{200});
        }
    }};
    std::this_thread::sleep_for(std::chrono::milliseconds{100});
    const auto began = std::chrono::steady_clock::now();
    const std::string answer = get(server.port(), "/healthz");
    const auto took = std::chrono::steady_clock::now() - began;
    done.store(true);
    dribble.join();
    ::close(slow);
    EXPECT_TRUE(answer.starts_with("HTTP/1.1 200 OK")) << answer;
    EXPECT_LT(took, std::chrono::seconds{4}) << "a probe waited behind a client sending slowly";
}

TEST(MetricsServer, APortAlreadyTakenIsAnErrorAtStart) {
    MetricsServer first{0, [] { return std::string{}; }, {}, "127.0.0.1"};
    EXPECT_THROW((MetricsServer{first.port(), [] { return std::string{}; }, {}, "127.0.0.1"}),
                 std::system_error);
    EXPECT_THROW((MetricsServer{0, [] { return std::string{}; }, {}, "not an address"}),
                 std::system_error);
}

TEST(MetricsServer, StopsPromptly) {
    auto server = std::make_unique<MetricsServer>(
        0, [] { return std::string{}; }, MetricsServer::Healthy{}, "127.0.0.1");
    const auto began = std::chrono::steady_clock::now();
    server->stop();
    server->stop();
    EXPECT_LT(std::chrono::steady_clock::now() - began, std::chrono::seconds{1});
}

} // namespace
} // namespace oeme::core
