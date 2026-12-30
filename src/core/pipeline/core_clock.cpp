// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/core_clock.hpp"

#include "oeme/core/common/wall_clock.hpp"

#include <algorithm>
#include <utility>

namespace oeme::core {

template <class Core>
std::int64_t CoreClock<Core>::system_time() noexcept {
    return wall_clock_ns();
}

template <class Core>
CoreClock<Core>::CoreClock(Core& core, TimeSource source)
    : core_{core}, source_{std::move(source)} {}

template <class Core>
CoreClock<Core>::~CoreClock() {
    stop();
}

template <class Core>
void CoreClock<Core>::track(std::int32_t symbol) {
    const std::lock_guard lock{mutex_};
    symbols_.insert(symbol);
}

template <class Core>
void CoreClock<Core>::untrack(std::int32_t symbol) {
    const std::lock_guard lock{mutex_};
    symbols_.erase(symbol);
}

template <class Core>
std::vector<std::int32_t> CoreClock<Core>::tracked() const {
    const std::lock_guard lock{mutex_};
    return {symbols_.begin(), symbols_.end()};
}

template <class Core>
std::int64_t CoreClock<Core>::next_time() {
    const std::lock_guard lock{mutex_};
    // A system clock can be set back; the time sent never is.
    last_ = std::max(last_, source_());
    return last_;
}

template <class Core>
auto CoreClock<Core>::tick(std::int32_t symbol) -> TickResult {
    const std::lock_guard sending{submit_mutex_};
    const std::int64_t time = next_time();
    return core_.submit_tick(ClockKey{}, symbol, time);
}

template <class Core>
std::int64_t CoreClock<Core>::tick_all() {
    const std::lock_guard sending{submit_mutex_};
    std::vector<std::int32_t> symbols;
    std::int64_t time = 0;
    {
        const std::lock_guard lock{mutex_};
        last_ = std::max(last_, source_());
        time = last_;
        symbols.assign(symbols_.begin(), symbols_.end());
    }
    // Outside `mutex_`: a full ring blocks, and `stop`, `track` and `last_time` must not wait.
    for (const std::int32_t symbol : symbols) {
        static_cast<void>(core_.submit_tick(ClockKey{}, symbol, time));
    }
    return time;
}

template <class Core>
std::int64_t CoreClock<Core>::last_time() const {
    const std::lock_guard lock{mutex_};
    return last_;
}

template <class Core>
void CoreClock<Core>::start(std::chrono::nanoseconds interval)
    requires Core::kConcurrentProducers
{
    const std::lock_guard lock{mutex_};
    if (thread_.joinable()) {
        return;
    }
    stopping_ = false;
    thread_ = std::thread{[this, interval] {
        std::unique_lock held{mutex_};
        while (!stopping_) {
            held.unlock();
            static_cast<void>(tick_all());
            held.lock();
            wake_.wait_for(held, interval, [this] { return stopping_; });
        }
    }};
}

template <class Core>
void CoreClock<Core>::stop() {
    std::thread thread;
    {
        const std::lock_guard lock{mutex_};
        stopping_ = true;
        thread = std::move(thread_);
    }
    wake_.notify_all();
    if (thread.joinable()) {
        thread.join();
    }
}

template <class Core>
bool CoreClock<Core>::running() const {
    const std::lock_guard lock{mutex_};
    return thread_.joinable();
}

template class CoreClock<ExchangeCore>;
template class CoreClock<PipelinedExchangeCore>;

} // namespace oeme::core
