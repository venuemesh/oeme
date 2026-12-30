// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

namespace oeme::app {

class SystemdNotifier {
public:
    SystemdNotifier();
    SystemdNotifier(std::string socket, std::chrono::microseconds watchdog);

    [[nodiscard]] bool enabled() const noexcept { return !socket_.empty(); }
    [[nodiscard]] std::chrono::microseconds watchdog() const noexcept { return watchdog_; }

    bool notify(std::string_view state) const;

private:
    std::string socket_;
    std::chrono::microseconds watchdog_{0};
};

/// While alive, extends `TimeoutStartSec=` so the node's own waits before `READY=1` are not ended.
class StartExtension {
public:
    static constexpr std::chrono::seconds kEvery{10};
    static constexpr std::chrono::seconds kRoom{60};

    explicit StartExtension(const SystemdNotifier& notifier,
                            std::chrono::milliseconds every = kEvery,
                            std::chrono::microseconds room = kRoom);
    ~StartExtension();
    StartExtension(const StartExtension&) = delete;
    StartExtension& operator=(const StartExtension&) = delete;

    [[nodiscard]] static std::string message(std::chrono::microseconds room);

private:
    std::mutex mutex_;
    std::condition_variable wake_;
    bool done_ = false;
    std::thread thread_;
};

} // namespace oeme::app
