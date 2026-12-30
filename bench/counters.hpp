// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <initializer_list>

namespace oeme::bench {

class Counters {
public:
    struct Reading {
        std::uint64_t cycles = 0;
        std::uint64_t instructions = 0;
        std::uint64_t cache_misses = 0;
        std::uint64_t branch_misses = 0;

        [[nodiscard]] double per_cycle() const noexcept {
            return cycles == 0 ? 0.0
                               : static_cast<double>(instructions) / static_cast<double>(cycles);
        }
    };

    explicit Counters(int tid = 0) : tid_{tid} {
        // The rest are scheduled with the group leader, so all cover the same instructions.
        group_ = open_one(PERF_COUNT_HW_CPU_CYCLES, -1);
        if (group_ < 0) {
            return;
        }
        instructions_ = open_one(PERF_COUNT_HW_INSTRUCTIONS, group_);
        cache_misses_ = open_one(PERF_COUNT_HW_CACHE_MISSES, group_);
        branch_misses_ = open_one(PERF_COUNT_HW_BRANCH_MISSES, group_);
    }

    Counters(const Counters&) = delete;
    Counters& operator=(const Counters&) = delete;

    ~Counters() {
        for (const int fd : {branch_misses_, cache_misses_, instructions_, group_}) {
            if (fd >= 0) {
                ::close(fd);
            }
        }
    }

    [[nodiscard]] bool available() const noexcept { return group_ >= 0; }

    void start() const noexcept {
        if (group_ < 0) {
            return;
        }
        ::ioctl(group_, PERF_EVENT_IOC_RESET, PERF_IOC_FLAG_GROUP);
        ::ioctl(group_, PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP);
    }

    void stop() const noexcept {
        if (group_ >= 0) {
            ::ioctl(group_, PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP);
        }
    }

    [[nodiscard]] Reading read() const noexcept {
        return Reading{.cycles = value_of(group_),
                       .instructions = value_of(instructions_),
                       .cache_misses = value_of(cache_misses_),
                       .branch_misses = value_of(branch_misses_)};
    }

private:
    [[nodiscard]] int open_one(std::uint64_t config, int group) const noexcept {
        perf_event_attr attr{};
        std::memset(&attr, 0, sizeof(attr));
        attr.type = PERF_TYPE_HARDWARE;
        attr.size = sizeof(attr);
        attr.config = config;

        // Only the group leader starts disabled; the others follow its state.
        attr.disabled = group == -1 ? 1U : 0U;

        // User space only, which `perf_event_paranoid` 2 allows.
        attr.exclude_kernel = 1;
        attr.exclude_hv = 1;

        return static_cast<int>(::syscall(__NR_perf_event_open, &attr, tid_, -1, group, 0));
    }

    [[nodiscard]] static std::uint64_t value_of(int fd) noexcept {
        if (fd < 0) {
            return 0;
        }
        std::uint64_t value = 0;
        if (::read(fd, &value, sizeof(value)) != static_cast<::ssize_t>(sizeof(value))) {
            return 0;
        }
        return value;
    }

    int tid_ = 0;
    int group_ = -1;
    int instructions_ = -1;
    int cache_misses_ = -1;
    int branch_misses_ = -1;
};

} // namespace oeme::bench
