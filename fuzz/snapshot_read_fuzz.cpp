// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/common/bytes.hpp"
#include "oeme/core/matching/matching_engine_router.hpp"
#include "oeme/core/model/last_price_cache.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/pipeline/client_sessions.hpp"
#include "oeme/core/risk/risk_engine.hpp"
#include "oeme/core/risk/symbol_specification_provider.hpp"
#include "oeme/core/risk/user_profile_service.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <vector>

namespace {

using namespace oeme::core;

[[noreturn]] void broken(const char* what) {
    std::fprintf(stderr, "snapshot_read_fuzz: %s\n", what);
    std::abort();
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

template <typename Make, typename Read, typename Write>
void round_trip(std::span<const std::byte> body, Make make, Read read, Write write) {
    auto first = make();
    BytesReader in{body};
    if (!read(in, *first)) {
        return;
    }
    BytesWriter once;
    write(once, *first);
    auto second = make();
    BytesReader again{once.bytes()};
    if (!read(again, *second)) {
        broken("a state that read was written to bytes that do not read");
    }
    BytesWriter twice;
    write(twice, *second);
    if (once.bytes() != twice.bytes()) {
        const auto a = once.bytes();
        const auto b = twice.bytes();
        std::size_t at = 0;
        while (at < a.size() && at < b.size() && a[at] == b[at]) {
            ++at;
        }
        std::fprintf(stderr, "snapshot_read_fuzz: %zu bytes, then %zu; they part at %zu\n",
                     a.size(), b.size(), at);
        broken("a state does not survive being written and read again");
    }
}

constexpr auto member_read = [](BytesReader& in, auto& x) { return x.read_snapshot(in); };
constexpr auto member_write = [](BytesWriter& out, const auto& x) { x.write_snapshot(out); };
constexpr auto free_read = [](BytesReader& in, auto& x) { return read_snapshot(in, x); };
constexpr auto free_write = [](BytesWriter& out, const auto& x) { write_snapshot(out, x); };

template <typename T>
auto fresh() {
    return [] { return std::make_unique<T>(); };
}

struct Risk {
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine engine{symbols, users};
};

struct Matching {
    MatcherEventPool pool{64};
    MatchingEngineRouter router{pool};
};

struct Book {
    MatcherEventPool pool{64};
    OrderBook book{spot(), pool};
};

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};

    switch (data[0] % 14) {
    case 0:
        round_trip(body, fresh<SymbolPositionRecord>(), free_read, free_write);
        break;
    case 1:
        round_trip(body, fresh<CoreSymbolSpecification>(), free_read, free_write);
        break;
    case 2:
        round_trip(body, fresh<Order>(), free_read, free_write);
        break;
    case 3:
        round_trip(body, fresh<UserProfile>(), free_read, free_write);
        break;
    case 4:
        round_trip(body, fresh<SnapshotHeader>(), free_read, free_write);
        break;
    case 5:
        round_trip(
            body, fresh<Book>(),
            [](BytesReader& in, Book& b) {
                if (!read_snapshot(in, b.book)) {
                    return false;
                }
                if (!b.book.validate_internal_state()) {
                    broken("a book snapshot read into a book that does not validate");
                }
                return true;
            },
            [](BytesWriter& out, const Book& b) { write_snapshot(out, b.book); });
        break;
    case 6:
        round_trip(
            body, fresh<Risk>(),
            [](BytesReader& in, Risk& r) { return r.engine.read_snapshot(in); },
            [](BytesWriter& out, const Risk& r) { r.engine.write_snapshot(out); });
        break;
    case 7:
        round_trip(
            body, fresh<Matching>(),
            [](BytesReader& in, Matching& m) {
                if (!m.router.read_snapshot(in)) {
                    return false;
                }
                if (!m.router.validate_internal_state()) {
                    broken("a matching snapshot read into an engine that does not validate");
                }
                return true;
            },
            [](BytesWriter& out, const Matching& m) { m.router.write_snapshot(out); });
        break;
    case 8:
        round_trip(body, fresh<SessionSequences>(), member_read, member_write);
        break;
    case 9:
        round_trip(body, fresh<SessionOutcomes>(), member_read, member_write);
        break;
    case 10:
        round_trip(body, fresh<LastPriceCache>(), member_read, member_write);
        break;
    case 11:
        round_trip(body, fresh<SymbolSpecificationProvider>(), member_read, member_write);
        break;
    case 12:
        round_trip(
            body, fresh<UserProfileService>(),
            [](BytesReader& in, UserProfileService& users) {
                if (!users.read_snapshot(in)) {
                    return false;
                }
                if (!users.validate_internal_state()) {
                    broken("a users snapshot read into a table that does not validate");
                }
                return true;
            },
            member_write);
        break;
    default:
        round_trip(body, fresh<BinaryTransferAssembler>(), member_read, member_write);
        break;
    }
    return 0;
}
