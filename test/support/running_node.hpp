// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <future>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>

namespace oeme::test {

class RunningNode {
public:
    RunningNode(config::NodeConfig config,
                config::ReferenceData data,
                const std::filesystem::path& log_file,
                app::NodeHooks hooks = {})
        : file_{std::fopen(log_file.c_str(), "a")},
          path_{log_file},
          log_{config.name, file_},
          node_{std::move(config), std::move(data), log_, std::move(hooks)} {
        result_ = std::async(std::launch::async, [this] { return node_.run(signals_); });
    }
    ~RunningNode() {
        signals_.stop.store(true);
        if (result_.valid()) {
            result_.wait();
        }
        std::fclose(file_);
    }
    RunningNode(const RunningNode&) = delete;
    RunningNode& operator=(const RunningNode&) = delete;

    app::NodeSignals& signals() { return signals_; }
    app::Node& node() { return node_; }
    std::optional<int> exit(std::chrono::milliseconds wait = std::chrono::seconds{60}) {
        if (result_.wait_for(wait) != std::future_status::ready) {
            return std::nullopt;
        }
        return result_.get();
    }
    int stop() {
        signals_.stop.store(true);
        return exit().value_or(-1);
    }
    bool logged(std::string_view event,
                std::chrono::milliseconds wait = std::chrono::seconds{30}) const {
        const std::string needle = "\"event\":\"" + std::string{event} + "\"";
        const auto deadline = std::chrono::steady_clock::now() + wait;
        do {
            std::ifstream in{path_};
            std::stringstream text;
            text << in.rdbuf();
            if (text.str().find(needle) != std::string::npos) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }

private:
    std::FILE* file_;
    std::filesystem::path path_;
    app::LifecycleLog log_;
    app::NodeSignals signals_;
    app::Node node_;
    std::future<int> result_;
};

} // namespace oeme::test
