// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/failpoint.hpp"

#include "oeme/core/common/wall_clock.hpp"

#if OEME_FAILPOINTS

#include <atomic>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>

#include <signal.h>
#include <unistd.h>

namespace oeme::core::failpoint {

namespace {

struct Point {
    Action action = Action::OFF;
    int error = 0;
    std::uint64_t after = 1;
    std::uint64_t times = 0;
    std::uint64_t since_set = 0;
    std::uint64_t fired = 0;
    std::uint64_t hits = 0;
};

struct NameHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view name) const noexcept {
        return std::hash<std::string_view>{}(name);
    }
};

struct Registry {
    std::mutex mutex;
    std::unordered_map<std::string, Point, NameHash, std::equal_to<>> points;
};

Registry& registry() {
    static Registry instance;
    return instance;
}

constinit std::atomic<std::int64_t> clock_offset{0};
std::once_flag environment_read;

bool number(std::string_view text, std::uint64_t& out) {
    if (text.empty()) {
        return false;
    }
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), out);
    return error == std::errc{} && end == text.data() + text.size();
}

void arm(std::string_view name,
         Action action,
         int error,
         std::uint64_t after,
         std::uint64_t times) {
    Registry& r = registry();
    const std::lock_guard lock{r.mutex};
    auto found = r.points.find(name);
    if (found == r.points.end()) {
        found = r.points.try_emplace(std::string{name}).first;
    }
    Point& point = found->second;
    point.action = action;
    point.error = error;
    point.after = after == 0 ? 1 : after;
    point.times = times;
    point.since_set = 0;
    point.fired = 0;
}

bool parse_and_arm(std::string_view entry) {
    const std::size_t equals = entry.find('=');
    if (equals == std::string_view::npos || equals == 0) {
        return false;
    }
    const std::string_view name = entry.substr(0, equals);
    std::string_view rest = entry.substr(equals + 1);
    std::uint64_t times = 0;
    if (const std::size_t hash = rest.find('#'); hash != std::string_view::npos) {
        if (!number(rest.substr(hash + 1), times)) {
            return false;
        }
        rest = rest.substr(0, hash);
    }
    std::uint64_t after = 1;
    if (const std::size_t at = rest.find('@'); at != std::string_view::npos) {
        if (!number(rest.substr(at + 1), after)) {
            return false;
        }
        rest = rest.substr(0, at);
    }
    Action action = Action::FAIL;
    int error = 0;
    if (rest == "eio") {
        error = EIO;
    } else if (rest == "enospc") {
        error = ENOSPC;
    } else if (rest == "emfile") {
        error = EMFILE;
    } else if (rest == "abort") {
        action = Action::ABORT;
    } else if (rest == "kill") {
        action = Action::KILL;
    } else if (rest == "off") {
        action = Action::OFF;
    } else {
        return false;
    }
    arm(name, action, error, after, times);
    return true;
}

void read_environment() {
    std::call_once(environment_read, [] {
        if (const char* text = std::getenv("OEME_FAILPOINTS"); text != nullptr) {
            std::string_view all{text};
            while (!all.empty()) {
                const std::size_t cut = all.find_first_of(";,");
                const std::string_view entry = all.substr(0, cut);
                if (!entry.empty()) {
                    static_cast<void>(parse_and_arm(entry));
                }
                all = cut == std::string_view::npos ? std::string_view{} : all.substr(cut + 1);
            }
        }
        if (const char* text = std::getenv("OEME_WALL_CLOCK_OFFSET_MS"); text != nullptr) {
            std::string_view value{text};
            const bool negative = value.starts_with('-');
            std::uint64_t ms = 0;
            if (number(negative ? value.substr(1) : value, ms)) {
                const auto ns = static_cast<std::int64_t>(ms) * 1'000'000;
                clock_offset.store(negative ? -ns : ns, std::memory_order_relaxed);
            }
        }
    });
}

} // namespace

bool pass(std::string_view name) noexcept {
    read_environment();
    Action action = Action::OFF;
    int error = 0;
    {
        Registry& r = registry();
        const std::lock_guard lock{r.mutex};
        auto found = r.points.find(name);
        if (found == r.points.end()) {
            found = r.points.try_emplace(std::string{name}).first;
        }
        Point& point = found->second;
        ++point.hits;
        if (point.action == Action::OFF) {
            return true;
        }
        ++point.since_set;
        if (point.since_set < point.after || (point.times != 0 && point.fired >= point.times)) {
            return true;
        }
        ++point.fired;
        action = point.action;
        error = point.error;
    }
    switch (action) {
    case Action::ABORT:
        std::abort();
    case Action::KILL:
        static_cast<void>(::kill(::getpid(), SIGKILL));
        std::abort(); // not reached: SIGKILL cannot be caught
    case Action::FAIL:
        errno = error != 0 ? error : EIO;
        return false;
    case Action::OFF:
        break;
    }
    return true;
}

void set(std::string_view name,
         Action action,
         int error,
         std::uint64_t after,
         std::uint64_t times) {
    read_environment();
    arm(name, action, error, after, times);
}

bool set(std::string_view entry) {
    read_environment();
    return parse_and_arm(entry);
}

void clear(std::string_view name) {
    read_environment();
    Registry& r = registry();
    const std::lock_guard lock{r.mutex};
    if (const auto found = r.points.find(name); found != r.points.end()) {
        found->second = Point{};
    }
}

void clear_all() {
    read_environment();
    {
        Registry& r = registry();
        const std::lock_guard lock{r.mutex};
        r.points.clear();
    }
    clock_offset.store(0, std::memory_order_relaxed);
    // A floor a promotion raised under a shifted clock would hold the next test's clock up.
    clear_wall_clock_floor();
}

std::uint64_t hits(std::string_view name) {
    Registry& r = registry();
    const std::lock_guard lock{r.mutex};
    const auto found = r.points.find(name);
    return found == r.points.end() ? 0 : found->second.hits;
}

void set_wall_clock_offset_ns(std::int64_t offset) noexcept {
    read_environment();
    clock_offset.store(offset, std::memory_order_relaxed);
}

std::int64_t wall_clock_offset_ns() noexcept {
    read_environment();
    return clock_offset.load(std::memory_order_relaxed);
}

} // namespace oeme::core::failpoint

#endif
