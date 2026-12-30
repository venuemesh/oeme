// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/common/bytes.hpp"
#include "oeme/core/common/compression.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <span>
#include <vector>

namespace {

using namespace oeme::core;

[[noreturn]] void broken(const char* what) {
    std::fprintf(stderr, "decode_fuzz: %s\n", what);
    std::abort();
}

std::vector<std::byte> record_bytes(const OrderCommand& cmd, std::int64_t sequence) {
    BytesWriter out;
    write_journal_record(out, cmd, sequence);
    return out.bytes();
}

void check_record(const OrderCommand& cmd, std::int64_t sequence) {
    const std::vector<std::byte> first = record_bytes(cmd, sequence);
    BytesReader in{first};
    OrderCommand again{};
    std::int64_t again_sequence = 0;
    if (!read_journal_record(in, again, again_sequence)) {
        broken("a record written from one that read does not read");
    }
    const std::vector<std::byte> second = record_bytes(again, again_sequence);
    if (first != second) {
        broken("a record does not survive being written and read again");
    }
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

    switch (data[0] % 6) {
    case 0:
        static_cast<void>(decode_binary_command(body));
        break;
    case 1:
        static_cast<void>(
            read_journal_records(body, [](const OrderCommand& cmd, std::int64_t sequence) {
                check_record(cmd, sequence);
            }));
        break;
    case 2:
        static_cast<void>(read_journal(body, [](const OrderCommand& cmd, std::int64_t sequence) {
            check_record(cmd, sequence);
        }));
        break;
    case 3: {
        MatcherEventPool pool{64};
        OrderBook book{spot(), pool};
        BytesReader in{body};
        if (read_snapshot(in, book) && !book.validate_internal_state()) {
            broken("a book snapshot read into a book that does not validate");
        }
        break;
    }
    case 4: {
        if (body.size() < 3) {
            break;
        }
        const std::size_t original = (static_cast<std::size_t>(body[0]) << 16U)
                                     | (static_cast<std::size_t>(body[1]) << 8U)
                                     | static_cast<std::size_t>(body[2]);
        const std::optional<std::vector<std::byte>> out =
            decompress_block(body.subspan(3), original);
        if (out.has_value() && out->size() != original) {
            broken("a block decompressed to another size than its header's");
        }
        break;
    }
    default: {
        BytesReader in{body};
        static_cast<void>(read_symbol_spec(in));
        break;
    }
    }
    return 0;
}
