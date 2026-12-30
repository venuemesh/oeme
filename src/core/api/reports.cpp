// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/reports.hpp"

#include "oeme/core/api/binary_transfer.hpp"

#include <algorithm>
#include <set>
#include <tuple>
#include <utility>

namespace oeme::core {
namespace {

void write_currency_map(BytesWriter& out, const std::map<std::int32_t, std::int64_t>& values) {
    out.write_i32(static_cast<std::int32_t>(values.size()));
    for (const auto& [key, value] : values) {
        out.write_i32(key);
        out.write_i64(value);
    }
}

[[nodiscard]] std::optional<std::map<std::int32_t, std::int64_t>> read_currency_map(
    BytesReader& in) {
    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 12 > in.remaining()) {
        return std::nullopt;
    }

    std::map<std::int32_t, std::int64_t> values;
    for (std::int32_t i = 0; i < *count; ++i) {
        const auto key = in.read_i32();
        const auto value = in.read_i64();
        if (!key.has_value() || !value.has_value()) {
            return std::nullopt;
        }
        values[*key] = *value;
    }
    return values;
}

void merge_into(std::map<std::int32_t, std::int64_t>& into,
                const std::map<std::int32_t, std::int64_t>& from) {
    for (const auto& [key, value] : from) {
        into[key] += value;
    }
}

} // namespace

std::vector<std::byte> serialize(const ReportQuery& query) {
    BytesWriter out;
    out.write_i32(static_cast<std::int32_t>(query.type));
    out.write_i64(query.uid);
    return out.take();
}

std::optional<ReportQuery> decode_report_query(std::span<const std::byte> payload) {
    BytesReader in{payload};
    const auto code = in.read_i32();
    const auto uid = in.read_i64();
    if (!code.has_value() || !uid.has_value()) {
        return std::nullopt;
    }

    switch (*code) {
    case static_cast<std::int32_t>(ReportType::STATE_HASH):
    case static_cast<std::int32_t>(ReportType::SINGLE_USER_REPORT):
    case static_cast<std::int32_t>(ReportType::TOTAL_CURRENCY_BALANCE):
    case static_cast<std::int32_t>(ReportType::FUTURES_RISK):
        return ReportQuery{static_cast<ReportType>(*code), *uid};
    default:
        return std::nullopt;
    }
}

void TotalCurrencyBalanceReport::merge(const TotalCurrencyBalanceReport& other) {
    merge_into(account_balances, other.account_balances);
    merge_into(positions_value, other.positions_value);
    merge_into(orders_balances, other.orders_balances);
    merge_into(fees, other.fees);
    merge_into(adjustments, other.adjustments);
    merge_into(suspends, other.suspends);
    merge_into(insurance, other.insurance);
    merge_into(withdrawal_holds, other.withdrawal_holds);
    merge_into(open_interest_long, other.open_interest_long);
    merge_into(open_interest_short, other.open_interest_short);
}

std::vector<std::int32_t> TotalCurrencyBalanceReport::currencies() const {
    std::set<std::int32_t> seen;
    for (const auto* source : {&account_balances, &positions_value, &orders_balances, &fees,
                               &adjustments, &suspends, &insurance, &withdrawal_holds}) {
        for (const auto& [currency, value] : *source) {
            seen.insert(currency);
        }
    }
    return {seen.begin(), seen.end()};
}

std::int64_t TotalCurrencyBalanceReport::imbalance(std::int32_t currency) const {
    const auto value_of = [currency](const std::map<std::int32_t, std::int64_t>& source) {
        const auto it = source.find(currency);
        return it == source.end() ? std::int64_t{0} : it->second;
    };

    return value_of(account_balances) + value_of(positions_value) + value_of(orders_balances)
           + value_of(fees) + value_of(adjustments) + value_of(suspends) + value_of(insurance)
           + value_of(withdrawal_holds);
}

bool TotalCurrencyBalanceReport::identity_holds() const {
    for (const std::int32_t currency : currencies()) {
        if (imbalance(currency) != 0) {
            return false;
        }
    }
    return true;
}

bool TotalCurrencyBalanceReport::open_interest_balances() const {
    std::set<std::int32_t> symbols;
    for (const auto& [symbol, value] : open_interest_long) {
        symbols.insert(symbol);
    }
    for (const auto& [symbol, value] : open_interest_short) {
        symbols.insert(symbol);
    }

    for (const std::int32_t symbol : symbols) {
        const auto long_it = open_interest_long.find(symbol);
        const auto short_it = open_interest_short.find(symbol);
        const std::int64_t longs = long_it == open_interest_long.end() ? 0 : long_it->second;
        const std::int64_t shorts = short_it == open_interest_short.end() ? 0 : short_it->second;
        if (longs != shorts) {
            return false;
        }
    }
    return true;
}

std::vector<std::byte> serialize(const TotalCurrencyBalanceReport& report) {
    BytesWriter out;
    write_currency_map(out, report.account_balances);
    write_currency_map(out, report.positions_value);
    write_currency_map(out, report.orders_balances);
    write_currency_map(out, report.fees);
    write_currency_map(out, report.adjustments);
    write_currency_map(out, report.suspends);
    write_currency_map(out, report.insurance);
    write_currency_map(out, report.open_interest_long);
    write_currency_map(out, report.open_interest_short);
    write_currency_map(out, report.withdrawal_holds);
    return out.take();
}

std::optional<TotalCurrencyBalanceReport> deserialize_total_balance(
    std::span<const std::byte> payload) {
    BytesReader in{payload};
    TotalCurrencyBalanceReport report;

    std::map<std::int32_t, std::int64_t>* const targets[] = {
        &report.account_balances,    &report.positions_value,
        &report.orders_balances,     &report.fees,
        &report.adjustments,         &report.suspends,
        &report.insurance,           &report.open_interest_long,
        &report.open_interest_short, &report.withdrawal_holds};

    for (auto* target : targets) {
        auto values = read_currency_map(in);
        if (!values.has_value()) {
            return std::nullopt;
        }
        *target = std::move(*values);
    }
    return report;
}

void SingleUserReport::merge(const SingleUserReport& other) {
    // A shard that does not own the user answers `found` false, which must not erase the owner's.
    if (other.found) {
        found = true;
        uid = other.uid;
        status = other.status;
    }
    merge_into(balances, other.balances);
    positions.insert(positions.end(), other.positions.begin(), other.positions.end());
    for (const auto& [symbol, orders_here] : other.orders) {
        std::vector<Order>& into = orders[symbol];
        into.insert(into.end(), orders_here.begin(), orders_here.end());
    }
    withdrawals.insert(withdrawals.end(), other.withdrawals.begin(), other.withdrawals.end());
    std::ranges::sort(withdrawals, {}, &PendingWithdrawal::id);
}

std::vector<std::byte> serialize(const SingleUserReport& report) {
    BytesWriter out;
    out.write_i64(report.uid);
    out.write_i8(report.found ? 1 : 0);
    out.write_i8(to_code(report.status));
    write_currency_map(out, report.balances);

    out.write_i32(static_cast<std::int32_t>(report.positions.size()));
    for (const SymbolPositionRecord& position : report.positions) {
        out.write_i32(position.symbol);
        out.write_i32(position.currency);
        out.write_i8(to_code(position.direction));
        out.write_i64(position.open_volume);
        out.write_i64(position.open_price_sum);
        out.write_i64(position.profit);
        out.write_i64(position.pending_sell_size);
        out.write_i64(position.pending_buy_size);
    }

    out.write_i32(static_cast<std::int32_t>(report.orders.size()));
    for (const auto& [symbol, orders_here] : report.orders) {
        out.write_i32(symbol);
        out.write_i32(static_cast<std::int32_t>(orders_here.size()));
        for (const Order& order : orders_here) {
            out.write_i64(order.order_id);
            out.write_i64(order.price);
            out.write_i64(order.size);
            out.write_i64(order.filled);
            out.write_i64(order.reserve_bid_price);
            out.write_i8(to_code(order.action));
            out.write_i64(order.uid);
            out.write_i64(order.timestamp);
            // Bit 0 post-only, bits 1-2 the resting flags, as in the snapshot.
            out.write_i8(static_cast<std::int8_t>(
                (order.post_only ? 1U : 0U)
                | (static_cast<unsigned>(order.flags & order_flags::kResting) << 1U)));
        }
    }

    out.write_i32(static_cast<std::int32_t>(report.withdrawals.size()));
    for (const PendingWithdrawal& hold : report.withdrawals) {
        out.write_i64(hold.id);
        out.write_i32(hold.currency);
        out.write_i64(hold.amount);
    }
    return out.take();
}

std::optional<SingleUserReport> deserialize_single_user(std::span<const std::byte> payload) {
    BytesReader in{payload};
    SingleUserReport report;

    const auto uid = in.read_i64();
    const auto found = in.read_i8();
    const auto status_code = in.read_i8();
    if (!uid.has_value() || !found.has_value() || !status_code.has_value()) {
        return std::nullopt;
    }
    const auto status = from_code<UserStatus>(*status_code);
    if (!status.has_value()) {
        return std::nullopt;
    }
    report.uid = *uid;
    report.found = *found != 0;
    report.status = *status;

    auto balances = read_currency_map(in);
    if (!balances.has_value()) {
        return std::nullopt;
    }
    report.balances = std::move(*balances);

    const auto position_count = in.read_i32();
    if (!position_count.has_value() || *position_count < 0
        || static_cast<std::size_t>(*position_count) * 49 > in.remaining()) {
        return std::nullopt;
    }
    for (std::int32_t i = 0; i < *position_count; ++i) {
        SymbolPositionRecord position{};
        const auto symbol = in.read_i32();
        const auto currency = in.read_i32();
        const auto direction_code = in.read_i8();
        const auto open_volume = in.read_i64();
        const auto open_price_sum = in.read_i64();
        const auto profit = in.read_i64();
        const auto pending_sell = in.read_i64();
        const auto pending_buy = in.read_i64();
        if (!symbol || !currency || !direction_code || !open_volume || !open_price_sum || !profit
            || !pending_sell || !pending_buy) {
            return std::nullopt;
        }
        const auto direction = from_code<PositionDirection>(*direction_code);
        if (!direction.has_value()) {
            return std::nullopt;
        }
        position.symbol = *symbol;
        position.currency = *currency;
        position.direction = *direction;
        position.open_volume = *open_volume;
        position.open_price_sum = *open_price_sum;
        position.profit = *profit;
        position.pending_sell_size = *pending_sell;
        position.pending_buy_size = *pending_buy;
        report.positions.push_back(position);
    }

    const auto symbol_count = in.read_i32();
    if (!symbol_count.has_value() || *symbol_count < 0
        || static_cast<std::size_t>(*symbol_count) * 8 > in.remaining()) {
        return std::nullopt;
    }
    for (std::int32_t s = 0; s < *symbol_count; ++s) {
        const auto symbol = in.read_i32();
        const auto order_count = in.read_i32();
        if (!symbol.has_value() || !order_count.has_value() || *order_count < 0
            || static_cast<std::size_t>(*order_count) * 58 > in.remaining()) {
            return std::nullopt;
        }
        std::vector<Order> orders_here;
        for (std::int32_t o = 0; o < *order_count; ++o) {
            Order order{};
            const auto order_id = in.read_i64();
            const auto price = in.read_i64();
            const auto size = in.read_i64();
            const auto filled = in.read_i64();
            const auto reserve = in.read_i64();
            const auto action_code = in.read_i8();
            const auto owner = in.read_i64();
            const auto timestamp = in.read_i64();
            const auto post_only = in.read_i8();
            if (!order_id || !price || !size || !filled || !reserve || !action_code || !owner
                || !timestamp || !post_only) {
                return std::nullopt;
            }
            const auto action = from_code<OrderAction>(*action_code);
            if (!action.has_value()) {
                return std::nullopt;
            }
            order.order_id = *order_id;
            order.price = *price;
            order.size = *size;
            order.filled = *filled;
            order.reserve_bid_price = *reserve;
            order.action = *action;
            order.uid = *owner;
            order.timestamp = *timestamp;
            const auto instructions = static_cast<std::uint8_t>(*post_only);
            order.post_only = (instructions & 1U) != 0;
            order.flags = static_cast<std::uint8_t>((instructions >> 1U) & order_flags::kResting);
            orders_here.push_back(order);
        }
        report.orders[*symbol] = std::move(orders_here);
    }

    const auto withdrawal_count = in.read_i32();
    if (!withdrawal_count.has_value() || *withdrawal_count < 0
        || static_cast<std::size_t>(*withdrawal_count) * 20 > in.remaining()) {
        return std::nullopt;
    }
    for (std::int32_t w = 0; w < *withdrawal_count; ++w) {
        const auto id = in.read_i64();
        const auto currency = in.read_i32();
        const auto amount = in.read_i64();
        if (!id || !currency || !amount) {
            return std::nullopt;
        }
        report.withdrawals.push_back(
            PendingWithdrawal{.id = *id, .currency = *currency, .amount = *amount});
    }

    return report;
}

void FuturesRiskReport::merge(const FuturesRiskReport& other) {
    candidates.insert(candidates.end(), other.candidates.begin(), other.candidates.end());
    std::ranges::sort(candidates, {},
                      [](const Candidate& c) { return std::pair{c.uid, c.symbol}; });
    ranked.insert(ranked.end(), other.ranked.begin(), other.ranked.end());
    // Ties by account, so every merge orders alike.
    std::ranges::sort(ranked, [](const Ranked& a, const Ranked& b) {
        return std::tuple{a.symbol, to_code(a.direction), -a.score, a.uid}
               < std::tuple{b.symbol, to_code(b.direction), -b.score, b.uid};
    });
    merge_into(insurance, other.insurance);
    // Every shard holds the same marks: the first answer stands.
    for (const auto& [symbol, mark] : other.marks) {
        marks.try_emplace(symbol, mark);
    }
}

std::vector<std::byte> serialize(const FuturesRiskReport& report) {
    BytesWriter out;
    out.write_i32(static_cast<std::int32_t>(report.candidates.size()));
    for (const FuturesRiskReport::Candidate& c : report.candidates) {
        out.write_i64(c.uid);
        out.write_i32(c.symbol);
        out.write_i32(c.currency);
        out.write_i64(c.equity);
        out.write_i64(c.maintenance);
        out.write_i8(to_code(c.direction));
        out.write_i64(c.open_volume);
    }
    out.write_i32(static_cast<std::int32_t>(report.ranked.size()));
    for (const FuturesRiskReport::Ranked& r : report.ranked) {
        out.write_i64(r.uid);
        out.write_i32(r.symbol);
        out.write_i8(to_code(r.direction));
        out.write_i64(r.open_volume);
        out.write_i64(r.score);
    }
    write_currency_map(out, report.insurance);
    write_currency_map(out, report.marks); // keyed by symbol; same shape
    return out.take();
}

std::optional<FuturesRiskReport> deserialize_futures_risk(std::span<const std::byte> payload) {
    BytesReader in{payload};
    FuturesRiskReport report;
    const std::optional<std::int32_t> candidates = in.read_i32();
    if (!candidates.has_value() || *candidates < 0
        || static_cast<std::size_t>(*candidates) * 41U > in.remaining()) {
        return std::nullopt;
    }
    for (std::int32_t i = 0; i < *candidates; ++i) {
        FuturesRiskReport::Candidate& c = report.candidates.emplace_back();
        const auto uid = in.read_i64();
        const auto symbol = in.read_i32();
        const auto currency = in.read_i32();
        const auto equity = in.read_i64();
        const auto maintenance = in.read_i64();
        const auto direction = in.read_i8();
        const auto volume = in.read_i64();
        if (!uid || !symbol || !currency || !equity || !maintenance || !direction || !volume) {
            return std::nullopt;
        }
        const auto side = from_code<PositionDirection>(*direction);
        if (!side.has_value()) {
            return std::nullopt;
        }
        c = {.uid = *uid,
             .symbol = *symbol,
             .currency = *currency,
             .equity = *equity,
             .maintenance = *maintenance,
             .direction = *side,
             .open_volume = *volume};
    }
    const std::optional<std::int32_t> ranked = in.read_i32();
    if (!ranked.has_value() || *ranked < 0
        || static_cast<std::size_t>(*ranked) * 29U > in.remaining()) {
        return std::nullopt;
    }
    for (std::int32_t i = 0; i < *ranked; ++i) {
        const auto uid = in.read_i64();
        const auto symbol = in.read_i32();
        const auto direction = in.read_i8();
        const auto volume = in.read_i64();
        const auto score = in.read_i64();
        if (!uid || !symbol || !direction || !volume || !score) {
            return std::nullopt;
        }
        const auto side = from_code<PositionDirection>(*direction);
        if (!side.has_value()) {
            return std::nullopt;
        }
        report.ranked.push_back({.uid = *uid,
                                 .symbol = *symbol,
                                 .direction = *side,
                                 .open_volume = *volume,
                                 .score = *score});
    }
    std::optional<std::map<std::int32_t, std::int64_t>> insurance = read_currency_map(in);
    if (!insurance.has_value()) {
        return std::nullopt;
    }
    report.insurance = std::move(*insurance);
    std::optional<std::map<std::int32_t, std::int64_t>> marks = read_currency_map(in);
    if (!marks.has_value()) {
        return std::nullopt;
    }
    report.marks = std::move(*marks);
    if (!in.exhausted()) {
        return std::nullopt;
    }
    return report;
}

void StateHashReport::merge(const StateHashReport& other) {
    for (const auto& [key, value] : other.hashes) {
        hashes[key] = value;
    }
}

StateHash StateHashReport::combined() const {
    OrderedHash hasher;
    for (const auto& [key, value] : hashes) {
        hasher.field(key.first).field(key.second).add(value);
    }
    return hasher.finish();
}

std::vector<std::byte> serialize(const StateHashReport& report) {
    BytesWriter out;
    out.write_i32(static_cast<std::int32_t>(report.hashes.size()));
    for (const auto& [key, value] : report.hashes) {
        out.write_i32(key.first);
        out.write_i32(key.second);
        out.write_i64(static_cast<std::int64_t>(value));
    }
    return out.take();
}

std::optional<StateHashReport> deserialize_state_hash(std::span<const std::byte> payload) {
    BytesReader in{payload};
    const auto count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 16 > in.remaining()) {
        return std::nullopt;
    }

    StateHashReport report;
    for (std::int32_t i = 0; i < *count; ++i) {
        const auto module = in.read_i32();
        const auto submodule = in.read_i32();
        const auto value = in.read_i64();
        if (!module.has_value() || !submodule.has_value() || !value.has_value()) {
            return std::nullopt;
        }
        report.hashes[{*module, *submodule}] = static_cast<StateHash>(*value);
    }
    return report;
}

void append_binary_events(MatcherEventPool& pool,
                          EventChain& chain,
                          std::int32_t section,
                          std::span<const std::byte> payload) {
    const std::vector<std::int64_t> words = pack_payload(payload);

    for (std::size_t offset = 0; offset < words.size(); offset += kWordsPerFrame) {
        const EventRef ref = pool.acquire();
        MatcherTradeEvent& event = pool[ref];
        event.event_type = MatcherEventType::BINARY_EVENT;
        event.section = section;
        event.matched_order_id = words[offset];
        event.matched_order_uid = words[offset + 1];
        event.price = words[offset + 2];
        event.size = words[offset + 3];
        event.bidder_hold_price = words[offset + 4];
        chain.append(pool, ref);
    }
}

std::optional<std::map<std::int32_t, std::vector<std::byte>>> collect_report_sections(
    const EventPoolView& pool,
    EventRef head) {
    // Ordered by section, so the merge does not depend on which shard answered first.
    std::map<std::int32_t, std::vector<std::int64_t>> words_by_section;

    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        const MatcherTradeEvent& event = pool[ref];
        if (event.event_type != MatcherEventType::BINARY_EVENT) {
            continue;
        }
        std::vector<std::int64_t>& words = words_by_section[event.section];
        words.push_back(event.matched_order_id);
        words.push_back(event.matched_order_uid);
        words.push_back(event.price);
        words.push_back(event.size);
        words.push_back(event.bidder_hold_price);
    }

    std::map<std::int32_t, std::vector<std::byte>> payloads;
    for (const auto& [section, words] : words_by_section) {
        auto payload = unpack_payload(words);
        if (!payload.has_value()) {
            return std::nullopt;
        }
        payloads[section] = std::move(*payload);
    }
    return payloads;
}

} // namespace oeme::core
