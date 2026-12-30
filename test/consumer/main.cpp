// SPDX-License-Identifier: Apache-2.0

#include "oeme/client/client.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/gateway/proxy_header.hpp"
#include "oeme/wire/order_entry.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

using namespace oeme::core;

namespace {

constexpr std::int32_t kSymbol = 1;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kQuote = 15;

bool run(ExchangeCore& core, OrderCommand cmd) {
    core.process_service(cmd);
    if (cmd.result_code != CommandResultCode::SUCCESS) {
        const std::string_view command = name(cmd.command);
        const std::string_view result = name(cmd.result_code);
        std::printf("%.*s: %.*s\n", static_cast<int>(command.size()), command.data(),
                    static_cast<int>(result.size()), result.data());
        return false;
    }
    return true;
}

OrderCommand command(OrderCommandType type, std::int64_t uid) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    return cmd;
}

OrderCommand deposit(std::int64_t uid,
                     std::int32_t currency,
                     std::int64_t amount,
                     std::int64_t id) {
    OrderCommand cmd = command(OrderCommandType::BALANCE_ADJUSTMENT, uid);
    cmd.symbol = currency;
    cmd.price = amount;
    cmd.order_id = id;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

OrderCommand order(std::int64_t uid, std::int64_t id, OrderAction action) {
    OrderCommand cmd = command(OrderCommandType::PLACE_ORDER, uid);
    cmd.symbol = kSymbol;
    cmd.order_id = id;
    cmd.action = action;
    cmd.order_type = OrderType::GTC;
    cmd.price = 100;
    cmd.reserve_bid_price = 100;
    cmd.size = 5;
    return cmd;
}

bool frames() {
    const oeme::wire::NewOrder order{.client_seq = 3, .cl_ord_id = 9, .symbol = kSymbol};
    std::vector<std::byte> frame(oeme::wire::kFrameLength<oeme::wire::NewOrder>);
    oeme::wire::put(frame.data(), order);
    const auto back = oeme::wire::as<oeme::wire::NewOrder>(frame);
    if (!back.has_value() || back->client_seq != 3 || back->cl_ord_id != 9) {
        std::puts("a frame did not come back as it went");
        return false;
    }
    return true;
}

bool numbering() {
    const std::filesystem::path path =
        std::filesystem::temp_directory_path() / "oeme-consumer-client-seq";
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
    const oeme::wire::Key key{};
    std::string error;
    oeme::client::Session first{nullptr, 1, key};
    if (!first.keep_numbering(path.string(), error, 8) || first.next_client_seq() != 1) {
        std::printf("keep_numbering: %s\n", error.c_str());
        return false;
    }
    oeme::client::Session again{nullptr, 1, key};
    const bool kept = again.keep_numbering(path.string(), error, 8);
    std::filesystem::remove(path, ignored);
    if (!kept || again.next_client_seq() != 9) {
        std::printf("the numbering was not kept: %s\n", error.c_str());
        return false;
    }
    return true;
}

/// A terminator's own connection: a PROXY version 2 header of the LOCAL command.
bool proxy_header() {
    const std::array<std::uint8_t, 16> local{0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51,
                                             0x55, 0x49, 0x54, 0x0A, 0x20, 0x00, 0x00, 0x00};
    const auto header = oeme::gateway::read_proxy_header(std::as_bytes(std::span{local}));
    if (header.kind != oeme::gateway::ProxyHeader::Kind::LOCAL || header.length != 16) {
        std::puts("the PROXY header was not read");
        return false;
    }
    return true;
}

} // namespace

int main() {
    if (!frames() || !numbering() || !proxy_header()) {
        return 1;
    }
    ExchangeCore core;
    const CoreSymbolSpecification spec{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .symbol_id = kSymbol,
        .base_currency = kBase,
        .quote_currency = kQuote,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
    if (core.add_symbol(spec) != CommandResultCode::SUCCESS) {
        std::puts("add_symbol refused");
        return 1;
    }
    const bool ok =
        run(core, command(OrderCommandType::ADD_USER, 1))
        && run(core, command(OrderCommandType::ADD_USER, 2)) && run(core, deposit(1, kBase, 10, 1))
        && run(core, deposit(2, kQuote, 1'000, 2)) && run(core, order(1, 101, OrderAction::ASK))
        && run(core, order(2, 102, OrderAction::BID));
    if (!ok) {
        return 1;
    }
    const auto report = core.single_user_report(2);
    if (!report.has_value()) {
        std::puts("no report");
        return 1;
    }
    const auto bought = report->balances.find(kBase);
    if (bought == report->balances.end() || bought->second != 5) {
        std::puts("the orders did not trade");
        return 1;
    }
    std::puts("ok: user 2 bought 5; frames, numbering and a PROXY header as they should be");
    return 0;
}
