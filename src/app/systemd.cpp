// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/systemd.hpp"

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <charconv>
#include <cstdlib>
#include <cstring>

namespace oeme::app {

namespace {

std::string environment(const char* name) {
    const char* value = std::getenv(name);
    return value != nullptr ? std::string{value} : std::string{};
}

std::int64_t number(const std::string& text) {
    std::int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size() ? value : 0;
}

} // namespace

SystemdNotifier::SystemdNotifier() : socket_{environment("NOTIFY_SOCKET")} {
    // WATCHDOG_PID: a child that inherited the environment must not answer for its parent.
    const std::string pid = environment("WATCHDOG_PID");
    if (pid.empty() || number(pid) == static_cast<std::int64_t>(::getpid())) {
        watchdog_ = std::chrono::microseconds{number(environment("WATCHDOG_USEC"))};
    }
}

SystemdNotifier::SystemdNotifier(std::string socket, std::chrono::microseconds watchdog)
    : socket_{std::move(socket)}, watchdog_{watchdog} {}

bool SystemdNotifier::notify(std::string_view state) const {
    if (socket_.empty() || socket_.size() >= sizeof(sockaddr_un::sun_path)) {
        return false;
    }
    sockaddr_un where{};
    where.sun_family = AF_UNIX;
    std::memcpy(where.sun_path, socket_.data(), socket_.size());
    if (where.sun_path[0] == '@') {
        where.sun_path[0] = '\0';
    }
    const auto length = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + socket_.size());
    const int fd = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }
    const ssize_t sent = ::sendto(fd, state.data(), state.size(), MSG_NOSIGNAL,
                                  reinterpret_cast<const sockaddr*>(&where), length);
    ::close(fd);
    return sent == static_cast<ssize_t>(state.size());
}

StartExtension::StartExtension(const SystemdNotifier& notifier,
                               std::chrono::milliseconds every,
                               std::chrono::microseconds room) {
    if (!notifier.enabled()) {
        return;
    }
    thread_ = std::thread{[this, &notifier, every, text = message(room)] {
        std::unique_lock lock{mutex_};
        do {
            static_cast<void>(notifier.notify(text));
        } while (!wake_.wait_for(lock, every, [this] { return done_; }));
    }};
}

StartExtension::~StartExtension() {
    {
        const std::lock_guard lock{mutex_};
        done_ = true;
    }
    wake_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
}

std::string StartExtension::message(std::chrono::microseconds room) {
    return "EXTEND_TIMEOUT_USEC=" + std::to_string(room.count());
}

} // namespace oeme::app
