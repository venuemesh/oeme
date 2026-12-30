// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace oeme::test {

struct AllocationStats {
    std::size_t allocations = 0;
    std::size_t deallocations = 0;
    std::size_t bytes = 0;

    friend bool operator==(const AllocationStats&, const AllocationStats&) = default;
};

void begin_counting() noexcept;

[[nodiscard]] AllocationStats end_counting() noexcept;

[[nodiscard]] std::vector<std::string> recent_allocation_sites();

} // namespace oeme::test
