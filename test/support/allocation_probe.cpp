// SPDX-License-Identifier: Apache-2.0

#include "support/allocation_probe.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <new>
#include <string>
#include <vector>

#include <execinfo.h>

namespace {

// Constant-initialised, so an allocation from another TU's constructor finds these ready.
std::atomic<bool> g_counting{false};
std::atomic<std::size_t> g_allocations{0};
std::atomic<std::size_t> g_deallocations{0};
std::atomic<std::size_t> g_bytes{0};

constexpr std::size_t kStacksKept = 6;
constexpr std::size_t kFramesPerStack = 24;

std::array<std::array<void*, kFramesPerStack>, kStacksKept> g_stacks{};
std::array<int, kStacksKept> g_stack_depth{};
std::atomic<std::size_t> g_stacks_captured{0};

void note_allocation(std::size_t size) noexcept {
    if (!g_counting.load(std::memory_order_relaxed)) {
        return;
    }
    g_allocations.fetch_add(1, std::memory_order_relaxed);
    g_bytes.fetch_add(size, std::memory_order_relaxed);

    // `fetch_add`, not load and store: two threads allocating at once must not both write one slot.
    const std::size_t slot = g_stacks_captured.fetch_add(1, std::memory_order_relaxed);
    if (slot < kStacksKept) {
        g_stack_depth[slot] = ::backtrace(g_stacks[slot].data(), kFramesPerStack);
    }
}

void note_deallocation() noexcept {
    if (g_counting.load(std::memory_order_relaxed)) {
        g_deallocations.fetch_add(1, std::memory_order_relaxed);
    }
}

/// `operator new` must return a unique pointer even for zero bytes, which `malloc(0)` need not.
void* allocate(std::size_t size) {
    void* memory = std::malloc(size == 0 ? 1 : size);
    if (memory == nullptr) {
        throw std::bad_alloc{};
    }
    return memory;
}

void* allocate_aligned(std::size_t size, std::size_t alignment) {
    // `aligned_alloc` requires a size that is a multiple of the alignment.
    const std::size_t rounded =
        size == 0 ? alignment : ((size + alignment - 1) / alignment) * alignment;
    void* memory = std::aligned_alloc(alignment, rounded);
    if (memory == nullptr) {
        throw std::bad_alloc{};
    }
    return memory;
}

} // namespace

namespace oeme::test {

void begin_counting() noexcept {
    // The unwinder allocates on first use; warm it outside the measured region.
    std::array<void*, 4> warm{};
    static_cast<void>(::backtrace(warm.data(), static_cast<int>(warm.size())));

    g_stacks_captured.store(0, std::memory_order_relaxed);
    g_allocations.store(0, std::memory_order_relaxed);
    g_deallocations.store(0, std::memory_order_relaxed);
    g_bytes.store(0, std::memory_order_relaxed);
    g_counting.store(true, std::memory_order_seq_cst);
}

AllocationStats end_counting() noexcept {
    g_counting.store(false, std::memory_order_seq_cst);
    return AllocationStats{.allocations = g_allocations.load(std::memory_order_relaxed),
                           .deallocations = g_deallocations.load(std::memory_order_relaxed),
                           .bytes = g_bytes.load(std::memory_order_relaxed)};
}

std::vector<std::string> recent_allocation_sites() {
    // Counting is off by the time this runs, which is what lets it allocate.
    const std::size_t kept =
        std::min(g_stacks_captured.load(std::memory_order_relaxed), kStacksKept);

    std::vector<std::string> out;
    out.reserve(kept);
    for (std::size_t i = 0; i < kept; ++i) {
        char** symbols = ::backtrace_symbols(g_stacks[i].data(), g_stack_depth[i]);
        if (symbols == nullptr) {
            continue;
        }
        std::string stack;
        for (int frame = 0; frame < g_stack_depth[i]; ++frame) {
            stack += "\n      ";
            stack += symbols[frame];
        }
        std::free(symbols);
        out.push_back(std::move(stack));
    }
    return out;
}

} // namespace oeme::test

// Every replaceable form must be here, or allocations through a missing one go uncounted.

void* operator new(std::size_t size) {
    note_allocation(size);
    return allocate(size);
}

void* operator new[](std::size_t size) {
    note_allocation(size);
    return allocate(size);
}

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    note_allocation(size);
    return std::malloc(size == 0 ? 1 : size);
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    note_allocation(size);
    return std::malloc(size == 0 ? 1 : size);
}

void* operator new(std::size_t size, std::align_val_t alignment) {
    note_allocation(size);
    return allocate_aligned(size, static_cast<std::size_t>(alignment));
}

void* operator new[](std::size_t size, std::align_val_t alignment) {
    note_allocation(size);
    return allocate_aligned(size, static_cast<std::size_t>(alignment));
}

void operator delete(void* memory) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete[](void* memory) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete(void* memory, std::size_t) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete[](void* memory, std::size_t) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete(void* memory, const std::nothrow_t&) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete[](void* memory, const std::nothrow_t&) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete(void* memory, std::align_val_t) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete[](void* memory, std::align_val_t) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete(void* memory, std::size_t, std::align_val_t) noexcept {
    note_deallocation();
    std::free(memory);
}

void operator delete[](void* memory, std::size_t, std::align_val_t) noexcept {
    note_deallocation();
    std::free(memory);
}
