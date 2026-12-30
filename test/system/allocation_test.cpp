// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/common/compression.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/allocation_probe.hpp"
#include "workload.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

using oeme::test::AllocationStats;
using oeme::test::begin_counting;
using oeme::test::end_counting;
using oeme::test::recent_allocation_sites;

const oeme::bench::WorkloadConfig kWorkload{};

std::vector<OrderCommand> accounts() {
    return oeme::bench::accounts(kWorkload);
}

std::vector<OrderCommand> workload(std::uint64_t seed, std::size_t count, std::int64_t first_id) {
    return oeme::bench::trading(kWorkload, seed, count, first_id);
}

TEST(AllocationProbe, CountsWhatItIsGiven) {
    // `volatile` and the explicit `delete` keep the optimiser from removing the allocations.
    begin_counting();
    void* volatile one = ::operator new(64);
    void* volatile two = ::operator new(128);
    ::operator delete(const_cast<void*>(one));
    const AllocationStats stats = end_counting();
    ::operator delete(const_cast<void*>(two));

    EXPECT_EQ(stats.allocations, 2U);
    EXPECT_EQ(stats.deallocations, 1U);
    EXPECT_GE(stats.bytes, 192U);
}

TEST(AllocationProbe, CountsNothingWhenNothingHappens) {
    begin_counting();
    std::int64_t sum = 0;
    for (int i = 0; i < 1'000; ++i) {
        sum += i;
    }
    const AllocationStats stats = end_counting();

    EXPECT_EQ(sum, 499'500);
    EXPECT_EQ(stats.allocations, 0U);
}

TEST(AllocationProbe, StopsWhenItIsToldTo) {
    begin_counting();
    static_cast<void>(end_counting());

    void* volatile after = ::operator new(64);
    ::operator delete(const_cast<void*>(after));

    begin_counting();
    const AllocationStats stats = end_counting();
    EXPECT_EQ(stats.allocations, 0U) << "counting continued after it was stopped";
}

TEST(Allocation, AClaimedLengthLz4CouldNotHaveProducedAllocatesNothing) {
    // A handful of compressed bytes cannot expand to 256 MiB: LZ4's ratio is at most 255 to one.
    const std::vector<std::byte> input(64, std::byte{7});
    const std::vector<std::byte> packed = compress_block(input);

    begin_counting();
    const auto back = decompress_block(packed, std::size_t{256} << 20);
    const AllocationStats stats = end_counting();

    EXPECT_FALSE(back.has_value());
    EXPECT_LT(stats.bytes, std::size_t{1} << 20) << "allocated " << stats.bytes << " bytes";
}

TEST(Allocation, AFrameClaimingAHugeTransferReservesLittle) {
    // The first word's high half is the sender's claim of the total length.
    BinaryTransferAssembler assembler;
    FrameWords words{};
    words[0] = std::int64_t{0x7FFF'FFFF} << 32;

    begin_counting();
    static_cast<void>(assembler.accept(1, words, /*last=*/false));
    const AllocationStats stats = end_counting();

    EXPECT_LT(stats.bytes, std::size_t{16} << 20) << "allocated " << stats.bytes << " bytes";
}

TEST(Allocation, TheSingleThreadedCoreAllocatesNothingInTheSteadyState) {
    ExchangeCore core;
    ASSERT_EQ(core.add_symbol(oeme::bench::symbol_of(kWorkload)), CommandResultCode::SUCCESS);

    // The chain goes back to the pool after every command, as in the pipeline, or the pool grows.
    const auto run = [&core](const std::vector<OrderCommand>& stream) {
        for (OrderCommand cmd : stream) {
            core.process_service(cmd);
            core.event_pool().release_chain(cmd.matcher_event);
        }
    };

    run(accounts());
    for (int pass = 0; pass < 4; ++pass) {
        run(workload(0xA11CE + static_cast<std::uint64_t>(pass), 20'000, 1 + pass * 100'000));
    }

    const std::vector<OrderCommand> measured = workload(0xBEE, 20'000, 900'000);

    begin_counting();
    run(measured);
    const AllocationStats stats = end_counting();

    std::string where;
    for (const std::string& site : oeme::test::recent_allocation_sites()) {
        where += "\n  from:" + site;
    }
    EXPECT_EQ(stats.allocations, 0U) << stats.allocations << " allocations of " << stats.bytes
                                     << " bytes over " << measured.size() << " commands" << where;
}

TEST(Allocation, ThePipelinedCoreAllocatesNothingInTheSteadyState) {
    PipelinedExchangeCore core{ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 4'096,
                                                                    .matching_shards = 1,
                                                                    .risk_shards = 1,
                                                                    .journaling_enabled = false,
                                                                    .msgs_in_group_limit = 256}};
    ASSERT_EQ(core.add_symbol(oeme::bench::symbol_of(kWorkload)), CommandResultCode::SUCCESS);
    core.start();

    const auto run = [&core](const std::vector<OrderCommand>& stream) {
        std::int64_t last = -1;
        for (const OrderCommand& cmd : stream) {
            last = core.submit_service(cmd);
        }
        if (last >= 0) {
            EXPECT_TRUE(core.await(last));
        }
    };

    run(accounts());
    for (int pass = 0; pass < 4; ++pass) {
        run(workload(0xA11CE + static_cast<std::uint64_t>(pass), 20'000, 1 + pass * 100'000));
    }

    const std::vector<OrderCommand> measured = workload(0xBEE, 20'000, 900'000);

    begin_counting();
    run(measured);
    const AllocationStats stats = end_counting();

    std::string where;
    for (const std::string& site : recent_allocation_sites()) {
        where += "\n  from:" + site;
    }
    EXPECT_EQ(stats.allocations, 0U) << stats.allocations << " allocations of " << stats.bytes
                                     << " bytes over " << measured.size() << " commands" << where;

    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
}

TEST(Allocation, ThePipelinedCoreWithJournalingAllocatesNothingInTheSteadyState) {
    NullSnapshotStorage storage;
    PipelinedExchangeCore core{ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 4'096,
                                                                    .matching_shards = 1,
                                                                    .risk_shards = 1,
                                                                    .journaling_enabled = true,
                                                                    .msgs_in_group_limit = 256}};
    core.set_storage(storage);
    ASSERT_EQ(core.add_symbol(oeme::bench::symbol_of(kWorkload)), CommandResultCode::SUCCESS);
    core.start();

    const auto run = [&core](const std::vector<OrderCommand>& stream) {
        std::int64_t last = -1;
        for (const OrderCommand& cmd : stream) {
            last = core.submit_service(cmd);
        }
        if (last >= 0) {
            EXPECT_TRUE(core.await(last));
        }
    };

    run(accounts());
    for (int pass = 0; pass < 4; ++pass) {
        run(workload(0xA11CE + static_cast<std::uint64_t>(pass), 20'000, 1 + pass * 100'000));
    }

    const std::vector<OrderCommand> measured = workload(0xBEE, 20'000, 900'000);

    begin_counting();
    run(measured);
    const AllocationStats stats = end_counting();

    std::string where;
    for (const std::string& site : recent_allocation_sites()) {
        where += "\n  from:" + site;
    }
    EXPECT_EQ(stats.allocations, 0U) << stats.allocations << " allocations of " << stats.bytes
                                     << " bytes over " << measured.size() << " commands" << where;

    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
}

} // namespace
} // namespace oeme::core
