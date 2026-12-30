// SPDX-License-Identifier: Apache-2.0
#pragma once

/// OEME_FAILPOINTS="journal.sync=eio;snapshot.write=enospc@3": `@N` fires from hit N, `#K` K times.

#include <cstdint>
#include <string_view>

#ifndef OEME_FAILPOINTS
#define OEME_FAILPOINTS 0
#endif

namespace oeme::core::failpoint {

enum class Action : std::uint8_t {
    OFF,
    FAIL,
    ABORT,
    KILL,
};

#if OEME_FAILPOINTS

inline constexpr bool kCompiledIn = true;

[[nodiscard]] bool pass(std::string_view name) noexcept;

/// From the `after`th hit (1: the next), `times` times (0: all); `error` 0 means EIO.
void set(std::string_view name,
         Action action,
         int error = 0,
         std::uint64_t after = 1,
         std::uint64_t times = 0);
bool set(std::string_view entry);
void clear(std::string_view name);
/// Also resets the clock offset and drops the wall clock's floor.
void clear_all();
[[nodiscard]] std::uint64_t hits(std::string_view name);

void set_wall_clock_offset_ns(std::int64_t offset) noexcept;
[[nodiscard]] std::int64_t wall_clock_offset_ns() noexcept;

#else

inline constexpr bool kCompiledIn = false;

[[nodiscard]] constexpr bool pass(std::string_view) noexcept {
    return true;
}
[[nodiscard]] constexpr std::int64_t wall_clock_offset_ns() noexcept {
    return 0;
}

#endif

} // namespace oeme::core::failpoint
