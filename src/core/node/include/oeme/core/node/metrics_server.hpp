// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace oeme::core {

class MetricsServer {
public:
    using Render = std::function<std::string()>;
    using Healthy = std::function<bool()>;
    struct Probe {
        std::string path;
        std::function<std::string()> check;
    };

    MetricsServer(std::uint16_t port,
                  Render render,
                  Healthy healthy = {},
                  const std::string& address = "0.0.0.0",
                  std::vector<Probe> probes = {});

    MetricsServer(const MetricsServer&) = delete;
    MetricsServer& operator=(const MetricsServer&) = delete;

    ~MetricsServer();

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

    [[nodiscard]] std::uint64_t requests() const noexcept {
        return requests_.load(std::memory_order_relaxed);
    }

    void stop();

private:
    void serve();
    void answer(int client);

    Render render_;
    Healthy healthy_;
    std::vector<Probe> probes_;
    int listener_ = -1;
    std::uint16_t port_ = 0;
    std::atomic<bool> stopping_{false};
    std::atomic<std::uint64_t> requests_{0};
    std::thread thread_;
};

} // namespace oeme::core
