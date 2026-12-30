// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/clock_key.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace oeme::core {

template <class Core>
class CoreClock {
public:
    using TimeSource = std::function<std::int64_t()>;

    using TickResult = typename Core::TickResult;

    [[nodiscard]] static std::int64_t system_time() noexcept;

    explicit CoreClock(Core& core, TimeSource source = &system_time);

    CoreClock(const CoreClock&) = delete;
    CoreClock& operator=(const CoreClock&) = delete;

    ~CoreClock();

    /// Safe while the thread runs.
    void track(std::int32_t symbol);
    void untrack(std::int32_t symbol);
    [[nodiscard]] std::vector<std::int32_t> tracked() const;

    TickResult tick(std::int32_t symbol);

    std::int64_t tick_all();

    [[nodiscard]] std::int64_t last_time() const;

    void start(std::chrono::nanoseconds interval)
        requires Core::kConcurrentProducers;

    void stop();

    [[nodiscard]] bool running() const;

private:
    [[nodiscard]] std::int64_t next_time();

    Core& core_;
    TimeSource source_;

    /// Held from a tick's reading of the time through its submission, so two ticks from two
    /// threads are sequenced in the order of their times; taken before `mutex_`, never after.
    std::mutex submit_mutex_;
    mutable std::mutex mutex_;
    std::condition_variable wake_;
    std::set<std::int32_t> symbols_;
    std::int64_t last_ = 0;
    bool stopping_ = false;
    std::thread thread_;
};

extern template class CoreClock<ExchangeCore>;
extern template class CoreClock<PipelinedExchangeCore>;

} // namespace oeme::core
