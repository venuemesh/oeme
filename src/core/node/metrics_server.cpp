// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/metrics_server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cerrno>
#include <cstring>
#include <string_view>
#include <system_error>
#include <utility>

namespace oeme::core {

namespace {

constexpr int kPollMillis = 100;
constexpr std::size_t kMostRequestBytes = 8192;
constexpr std::chrono::milliseconds kRequestTime{2'000};

[[noreturn]] void fail(int fd, const char* what) {
    const int error = errno;
    if (fd >= 0) {
        ::close(fd);
    }
    throw std::system_error{error, std::generic_category(), what};
}

void send_all(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const ssize_t sent = ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
        if (sent <= 0) {
            if (sent < 0 && errno == EINTR) {
                continue;
            }
            return;
        }
        bytes.remove_prefix(static_cast<std::size_t>(sent));
    }
}

void respond(int fd,
             std::string_view status,
             std::string_view type,
             std::string_view body,
             bool head) {
    std::string out{"HTTP/1.1 "};
    out.append(status).append("\r\nContent-Type: ").append(type);
    out.append("\r\nContent-Length: ").append(std::to_string(body.size()));
    out.append("\r\nConnection: close\r\n\r\n");
    if (!head) {
        out.append(body);
    }
    send_all(fd, out);
}

} // namespace

MetricsServer::MetricsServer(std::uint16_t port,
                             Render render,
                             Healthy healthy,
                             const std::string& address,
                             std::vector<Probe> probes)
    : render_{std::move(render)}, healthy_{std::move(healthy)}, probes_{std::move(probes)} {
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listener_ < 0) {
        fail(-1, "metrics server: socket");
    }
    const int one = 1;
    static_cast<void>(::setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)));
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(port);
    if (::inet_pton(AF_INET, address.c_str(), &where.sin_addr) != 1) {
        errno = EINVAL;
        fail(listener_, "metrics server: address");
    }
    if (::bind(listener_, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) != 0) {
        fail(listener_, "metrics server: bind");
    }
    if (::listen(listener_, 16) != 0) {
        fail(listener_, "metrics server: listen");
    }
    socklen_t length = sizeof(where);
    if (::getsockname(listener_, reinterpret_cast<sockaddr*>(&where), &length) != 0) {
        fail(listener_, "metrics server: getsockname");
    }
    port_ = ntohs(where.sin_port);
    thread_ = std::thread{[this] { serve(); }};
}

MetricsServer::~MetricsServer() {
    stop();
}

void MetricsServer::stop() {
    stopping_.store(true, std::memory_order_release);
    if (thread_.joinable()) {
        thread_.join();
    }
    if (listener_ >= 0) {
        ::close(listener_);
        listener_ = -1;
    }
}

void MetricsServer::serve() {
    while (!stopping_.load(std::memory_order_acquire)) {
        pollfd ready{.fd = listener_, .events = POLLIN, .revents = 0};
        if (::poll(&ready, 1, kPollMillis) <= 0 || (ready.revents & POLLIN) == 0) {
            continue;
        }
        const int client = ::accept4(listener_, nullptr, nullptr, SOCK_CLOEXEC);
        if (client < 0) {
            continue;
        }
        timeval limit{.tv_sec = 1, .tv_usec = 0};
        static_cast<void>(::setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)));
        static_cast<void>(::setsockopt(client, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)));
        answer(client);
        ::close(client);
    }
}

void MetricsServer::answer(int client) {
    std::string request;
    std::array<char, 1024> chunk{};
    // One deadline per request, not per read: a byte-at-a-time client cannot hold the only thread.
    const auto deadline = std::chrono::steady_clock::now() + kRequestTime;
    while (request.find("\r\n\r\n") == std::string::npos && request.size() < kMostRequestBytes) {
        if (stopping_.load(std::memory_order_acquire)) {
            return;
        }
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (left.count() <= 0) {
            break;
        }
        pollfd ready{.fd = client, .events = POLLIN, .revents = 0};
        const int polled =
            ::poll(&ready, 1, static_cast<int>(std::min<std::int64_t>(left.count(), kPollMillis)));
        if (polled < 0 && errno != EINTR) {
            break;
        }
        if (polled <= 0) {
            continue;
        }
        const ssize_t got = ::recv(client, chunk.data(), chunk.size(), MSG_DONTWAIT);
        if (got <= 0) {
            if (got < 0 && (errno == EINTR || errno == EAGAIN)) {
                continue;
            }
            break;
        }
        request.append(chunk.data(), static_cast<std::size_t>(got));
    }
    const std::size_t line_end = request.find("\r\n");
    if (line_end == std::string::npos) {
        return;
    }
    requests_.fetch_add(1, std::memory_order_relaxed);
    const std::string_view line{request.data(), line_end};
    const std::size_t space = line.find(' ');
    const std::size_t second = space == std::string_view::npos ? space : line.find(' ', space + 1);
    const std::string_view method = line.substr(0, space);
    std::string_view target = space == std::string_view::npos
                                  ? std::string_view{}
                                  : line.substr(space + 1, second - space - 1);
    if (const std::size_t query = target.find('?'); query != std::string_view::npos) {
        target = target.substr(0, query);
    }
    const bool head = method == "HEAD";
    if (method != "GET" && !head) {
        respond(client, "405 Method Not Allowed", "text/plain; charset=utf-8", "GET or HEAD\n",
                head);
    } else if (target == "/metrics") {
        respond(client, "200 OK", "text/plain; version=0.0.4; charset=utf-8",
                render_ ? render_() : std::string{}, head);
    } else if (target == "/healthz") {
        if (!healthy_ || healthy_()) {
            respond(client, "200 OK", "text/plain; charset=utf-8", "ok\n", head);
        } else {
            respond(client, "503 Service Unavailable", "text/plain; charset=utf-8", "failing\n",
                    head);
        }
    } else if (const auto probe = std::ranges::find(probes_, target, &Probe::path);
               probe != probes_.end()) {
        const std::string failing = probe->check ? probe->check() : std::string{};
        if (failing.empty()) {
            respond(client, "200 OK", "text/plain; charset=utf-8", "ok\n", head);
        } else {
            respond(client, "503 Service Unavailable", "text/plain; charset=utf-8", failing + "\n",
                    head);
        }
    } else {
        std::string paths = "/metrics or /healthz";
        for (const Probe& each : probes_) {
            paths += ", " + each.path;
        }
        respond(client, "404 Not Found", "text/plain; charset=utf-8", paths + "\n", head);
    }
}

} // namespace oeme::core
