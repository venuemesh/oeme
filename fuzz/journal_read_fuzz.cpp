// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/crc32.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <vector>

namespace {

using namespace oeme::core;

[[noreturn]] void broken(const char* what) {
    std::fprintf(stderr, "journal_read_fuzz: %s\n", what);
    std::abort();
}

void append_frame(std::vector<std::byte>& out, std::span<const std::byte> body) {
    const auto put = [&out](std::uint32_t value) {
        for (int i = 0; i < 4; ++i) {
            out.push_back(static_cast<std::byte>((value >> (24 - 8 * i)) & 0xFFU));
        }
    };
    const std::size_t start = out.size();
    put(kJournalMagic | kJournalVersion);
    put(static_cast<std::uint32_t>(body.size()));
    put(crc32(body));
    put(crc32(std::span<const std::byte>{out}.subspan(start, kFrameHeaderBytes - 4)));
    out.insert(out.end(), body.begin(), body.end());
}

PipelineConfig shape() {
    return PipelineConfig{
        .ring_buffer_size = 256, .matching_shards = 1, .risk_shards = 1, .msgs_in_group_limit = 64};
}

CoreSymbolSpecification spot() {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = 241,
        .base_currency = 11,
        .quote_currency = 15,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};

    MemorySnapshotStorage storage;
    {
        PipelinedExchangeCore core{ExchangeCoreConfig{}, shape()};
        if (core.add_symbol(spot()) != CommandResultCode::SUCCESS || !core.begin_run(storage, 1)) {
            broken("the snapshot to recover from could not be taken");
        }
    }

    const std::size_t piece = 1 + (data[0] & 0x3FU) * 16;
    std::vector<std::byte> journal;
    std::size_t at = 0;
    do {
        const std::size_t n = std::min(piece, body.size() - at);
        append_frame(journal, body.subspan(at, n));
        at += n;
    } while (at < body.size());
    if (!storage.start_journal(0) || !storage.append_journal(journal)) {
        broken("the journal could not be stored");
    }

    PipelinedExchangeCore core{ExchangeCoreConfig{}, shape()};
    core.set_storage(storage);
    if (core.recover(0) && !core.validate_internal_state()) {
        broken("a core that recovered through the journal is not consistent");
    }
    return 0;
}
