// SPDX-License-Identifier: Apache-2.0
#include "oeme/journal/journal_tool.hpp"

#include "oeme/config/config_file.hpp"

#include "oeme/core/common/release.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <compare>
#include <cstdio>
#include <deque>
#include <exception>
#include <fstream>
#include <limits>
#include <memory>
#include <iterator>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace oeme::journal {
namespace {

using core::OrderAction;
using core::OrderCommand;
using core::OrderCommandType;

constexpr std::string_view kProgram = "oeme-journal";

std::optional<std::int64_t> number_of(std::string_view text) {
    std::int64_t value = 0;
    const char* const end = text.data() + text.size();
    const auto [at, error] = std::from_chars(text.data(), end, value);
    if (text.empty() || error != std::errc{} || at != end) {
        return std::nullopt;
    }
    return value;
}

std::optional<int> digits_at(std::string_view text, std::size_t at, std::size_t count) {
    if (at + count > text.size()) {
        return std::nullopt;
    }
    int value = 0;
    for (std::size_t i = at; i < at + count; ++i) {
        if (text[i] < '0' || text[i] > '9') {
            return std::nullopt;
        }
        value = value * 10 + (text[i] - '0');
    }
    return value;
}

} // namespace

std::optional<std::int64_t> parse_time(std::string_view text) {
    // Digits, signed or not, are nanoseconds; a date has its dashes after four digits.
    if (text.find_first_not_of("0123456789", text.starts_with('-') ? 1 : 0)
        == std::string_view::npos) {
        return number_of(text);
    }
    const std::optional<int> year = digits_at(text, 0, 4);
    const std::optional<int> month = digits_at(text, 5, 2);
    const std::optional<int> day = digits_at(text, 8, 2);
    if (!year || !month || !day || text[4] != '-' || text[7] != '-') {
        return std::nullopt;
    }
    std::size_t at = 10;
    int hour = 0;
    int minute = 0;
    int second = 0;
    std::int64_t fraction = 0;
    if (at < text.size() && (text[at] == 'T' || text[at] == ' ')) {
        const std::optional<int> h = digits_at(text, at + 1, 2);
        const std::optional<int> m = digits_at(text, at + 4, 2);
        if (!h || !m || text[at + 3] != ':') {
            return std::nullopt;
        }
        hour = *h;
        minute = *m;
        at += 6;
        if (at < text.size() && text[at] == ':') {
            const std::optional<int> s = digits_at(text, at + 1, 2);
            if (!s) {
                return std::nullopt;
            }
            second = *s;
            at += 3;
            if (at < text.size() && text[at] == '.') {
                ++at;
                const std::size_t first = at;
                std::int64_t scale = 100'000'000;
                for (; at < text.size() && text[at] >= '0' && text[at] <= '9'; ++at) {
                    if (scale == 0) {
                        return std::nullopt; // finer than a nanosecond
                    }
                    fraction += (text[at] - '0') * scale;
                    scale /= 10;
                }
                if (at == first) {
                    return std::nullopt;
                }
            }
        }
    }
    if (at < text.size() && text[at] == 'Z') {
        ++at;
    }
    if (at != text.size()) {
        return std::nullopt;
    }
    using namespace std::chrono;
    const year_month_day date{std::chrono::year{*year},
                              std::chrono::month{static_cast<unsigned>(*month)},
                              std::chrono::day{static_cast<unsigned>(*day)}};
    // Nanoseconds in 64 bits reach from late 1677 to early 2262.
    if (!date.ok() || *year < 1678 || *year > 2261 || hour > 23 || minute > 59 || second > 59) {
        return std::nullopt;
    }
    const nanoseconds since = sys_days{date}.time_since_epoch() + hours{hour} + minutes{minute}
                              + seconds{second} + nanoseconds{fraction};
    return since.count();
}

std::string format_time(std::int64_t nanos) {
    using namespace std::chrono;
    const sys_time<nanoseconds> at{nanoseconds{nanos}};
    const sys_days midnight = floor<days>(at);
    const year_month_day date{midnight};
    const hh_mm_ss<nanoseconds> of_day{at - midnight};
    std::array<char, 40> text{};
    std::snprintf(text.data(), text.size(), "%04d-%02u-%02uT%02d:%02d:%02d.%09lldZ",
                  static_cast<int>(date.year()), static_cast<unsigned>(date.month()),
                  static_cast<unsigned>(date.day()), static_cast<int>(of_day.hours().count()),
                  static_cast<int>(of_day.minutes().count()),
                  static_cast<int>(of_day.seconds().count()),
                  static_cast<long long>(of_day.subseconds().count()));
    return text.data();
}

namespace {

std::string partition_suffix(std::int32_t partition) {
    std::array<char, 16> text{};
    std::snprintf(text.data(), text.size(), "%04X", static_cast<unsigned>(partition));
    return text.data();
}

struct Record {
    std::int64_t base = 0;
    std::int32_t partition = 0;
    std::int64_t sequence = 0;
    OrderCommand cmd{};
};

/// Sequences restart at each node start, so a place is its base, partition and index.
struct Position {
    std::int64_t base = 0;
    std::int32_t partition = 0;
    std::int64_t index = 0;
    friend auto operator<=>(const Position&, const Position&) = default;
};

struct Field {
    std::string_view name;
    std::variant<std::int64_t, std::string> value;
};
using Fields = std::vector<Field>;

void add(Fields& fields, std::string_view name, std::int64_t value) {
    fields.push_back(Field{name, value});
}
void add(Fields& fields, std::string_view name, std::string value) {
    fields.push_back(Field{name, std::move(value)});
}
template <typename E>
void add_name(Fields& fields, std::string_view name, E value) {
    add(fields, name, std::string{core::name(value)});
}
template <typename E>
void add_code(Fields& fields, std::string_view name, std::int64_t code) {
    using Code = std::underlying_type_t<E>;
    if (code >= std::numeric_limits<Code>::min() && code <= std::numeric_limits<Code>::max()) {
        if (const std::optional<E> value = core::from_code<E>(static_cast<Code>(code))) {
            add_name(fields, name, *value);
            return;
        }
    }
    add(fields, name, code);
}

// A field means what the command type says (an adjustment's `symbol` is a currency).

std::optional<std::int64_t> uid_of(const OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::SET_ACCOUNT_CLASS:
    case OrderCommandType::BALANCE_ADJUSTMENT:
    case OrderCommandType::WITHDRAW_HOLD:
    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
    case OrderCommandType::ADD_USER:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
        return cmd.uid;
    default:
        return std::nullopt;
    }
}

std::optional<std::int64_t> order_of(const OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::LIQUIDATE:
        return cmd.order_id;
    default:
        return std::nullopt;
    }
}

std::optional<std::int64_t> symbol_of(const OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::FUNDING:
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::SET_MARK_PRICE:
    case OrderCommandType::MOVE_SYMBOL:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::SET_SYMBOL_STATUS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::END_OF_DAY:
    case OrderCommandType::UNCROSS:
    case OrderCommandType::SET_VOLATILITY_HALT:
        return cmd.symbol;
    default:
        return std::nullopt;
    }
}

Fields command_fields(const Record& record, const OrderCommand& cmd) {
    Fields f;
    add(f, "base", record.base);
    add(f, "partition", record.partition);
    add(f, "seq", record.sequence);
    add(f, "time", format_time(cmd.timestamp));
    add(f, "time_ns", cmd.timestamp);
    add_name(f, "command", cmd.command);
    add(f, "session", cmd.session_id);
    add(f, "client_seq", cmd.client_seq);
    add(f, "group", cmd.events_group);
    if (cmd.service_flags != 0) {
        add(f, "service_flags", cmd.service_flags);
    }
    if (const std::uint32_t operator_id = core::command_operator(cmd); operator_id != 0) {
        add(f, "operator", static_cast<std::int64_t>(operator_id));
    }
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "order_id", cmd.order_id);
        add(f, "price", cmd.price);
        add(f, "reserve_bid_price", cmd.reserve_bid_price);
        add(f, "size", cmd.size);
        add_name(f, "action", cmd.action);
        add_name(f, "order_type", cmd.order_type);
        add(f, "user_cookie", cmd.user_cookie);
        if (cmd.display_size != 0 || cmd.stop_price != 0) {
            add(f, "display_size", cmd.display_size);
            add(f, "stop_price", cmd.stop_price);
        }
        if (cmd.expire_time != 0) {
            add(f, "expire_time", cmd.expire_time);
        }
        if (cmd.post_only || cmd.stp != core::SelfTradePrevention::VENUE) {
            add(f, "post_only", cmd.post_only ? 1 : 0);
            add_name(f, "stp", cmd.stp);
        }
        if (cmd.order_flags != 0) {
            add(f, "order_flags", cmd.order_flags);
        }
        break;
    case OrderCommandType::CANCEL_ORDER:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "order_id", cmd.order_id);
        break;
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::LIQUIDATE:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "order_id", cmd.order_id);
        add(f, "price", cmd.price);
        break;
    case OrderCommandType::REDUCE_ORDER:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "order_id", cmd.order_id);
        add(f, "size", cmd.size);
        break;
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "order_id", cmd.order_id);
        add(f, "price", cmd.price);
        add(f, "size", cmd.size);
        add(f, "reserve_bid_price", cmd.reserve_bid_price);
        add_name(f, "action", cmd.action);
        break;
    case OrderCommandType::CANCEL_ALL_ORDERS:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        break;
    case OrderCommandType::SET_MARK_PRICE:
    case OrderCommandType::SETTLE_SYMBOL:
        add(f, "symbol", cmd.symbol);
        add(f, "price", cmd.price);
        break;
    case OrderCommandType::DELEVERAGE:
        add(f, "uid", cmd.uid);
        add(f, "symbol", cmd.symbol);
        add(f, "counterparty", cmd.order_id);
        break;
    case OrderCommandType::FUNDING:
        add(f, "symbol", cmd.symbol);
        add(f, "rate", cmd.price);
        add(f, "funding", cmd.order_id);
        break;
    case OrderCommandType::MOVE_SYMBOL:
        add(f, "symbol", cmd.symbol);
        add(f, "shard", cmd.size);
        break;
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        add(f, "symbol", cmd.symbol);
        break;
    case OrderCommandType::END_OF_DAY:
        add(f, "symbol", cmd.symbol);
        add(f, "every_symbol", cmd.size == 1 ? 1 : 0);
        break;
    case OrderCommandType::SET_SYMBOL_STATUS:
        add(f, "symbol", cmd.symbol);
        add_code<core::SymbolStatus>(f, "status", cmd.size);
        break;
    case OrderCommandType::UNCROSS:
        add(f, "symbol", cmd.symbol);
        add_code<core::SymbolStatus>(f, "after", cmd.size);
        break;
    case OrderCommandType::SET_VOLATILITY_HALT:
        add(f, "symbol", cmd.symbol);
        add(f, "halt_bps", cmd.price);
        add(f, "auction_ns", cmd.size);
        add(f, "reference_every_ns", cmd.order_id);
        break;
    case OrderCommandType::SET_ACCOUNT_CLASS:
        add(f, "uid", cmd.uid);
        add(f, "class", cmd.size);
        break;
    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
        add(f, "class", cmd.symbol);
        add(f, "groups", cmd.order_id);
        add(f, "max_orders", cmd.size);
        add(f, "max_position", cmd.price);
        add_code<core::AccountMode>(f, "mode", cmd.reserve_bid_price & 0xFF);
        if ((cmd.reserve_bid_price >> 8) != 0) {
            add(f, "fee_discount_bps", cmd.reserve_bid_price >> 8);
        }
        break;
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
    case OrderCommandType::ADD_USER:
    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
        add(f, "uid", cmd.uid);
        break;
    case OrderCommandType::BALANCE_ADJUSTMENT:
        add(f, "uid", cmd.uid);
        add(f, "currency", cmd.symbol);
        add(f, "transaction", cmd.order_id);
        add(f, "amount", cmd.price);
        add_code<core::BalanceAdjustmentType>(f, "adjustment", core::to_code(cmd.order_type));
        break;
    case OrderCommandType::WITHDRAW_HOLD:
        add(f, "uid", cmd.uid);
        add(f, "currency", cmd.symbol);
        add(f, "withdrawal", cmd.order_id);
        add(f, "amount", cmd.price);
        break;
    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
        add(f, "uid", cmd.uid);
        add(f, "withdrawal", cmd.order_id);
        break;
    case OrderCommandType::BINARY_DATA_COMMAND:
        add(f, "transfer", cmd.user_cookie);
        add(f, "last", cmd.symbol == -1 ? 1 : 0);
        add(f, "word0", cmd.order_id);
        add(f, "word1", cmd.price);
        add(f, "word2", cmd.reserve_bid_price);
        add(f, "word3", cmd.size);
        add(f, "word4", cmd.uid);
        break;
    case OrderCommandType::PERSIST_STATE_RISK:
        add(f, "snapshot", cmd.order_id);
        break;
    default:
        break;
    }
    return f;
}

struct Involved {
    std::vector<std::int64_t> uids;
    std::vector<std::int64_t> orders;
    std::vector<std::int64_t> symbols;
};

struct Taker {
    std::int64_t order = 0;
    std::int64_t uid = 0;
    OrderAction side = OrderAction::ASK;
};

std::optional<Fields> event_fields(const core::MatcherTradeEvent& event,
                                   std::int32_t symbol,
                                   Taker& taker,
                                   Involved& involved) {
    using core::MatcherEventType;
    Fields f;
    add_name(f, "event", event.event_type);
    add(f, "symbol", symbol);
    involved.symbols.push_back(symbol);
    const auto other = [&](OrderAction side) {
        add(f, "order_id", event.matched_order_id);
        add(f, "uid", event.matched_order_uid);
        add_name(f, "side", side);
        add(f, "price", event.price);
        add(f, "size", event.size);
        involved.orders.push_back(event.matched_order_id);
        involved.uids.push_back(event.matched_order_uid);
    };
    const auto own = [&] {
        add(f, "order_id", taker.order);
        add(f, "uid", taker.uid);
        add_name(f, "side", taker.side);
        add(f, "price", event.price);
        add(f, "size", event.size);
        involved.orders.push_back(taker.order);
        involved.uids.push_back(taker.uid);
    };
    switch (event.event_type) {
    case MatcherEventType::TRADE:
        add(f, "trade_id", event.trade_id);
        add(f, "price", event.price);
        add(f, "size", event.size);
        add(f, "taker_order_id", taker.order);
        add(f, "taker_uid", taker.uid);
        add_name(f, "taker_side", taker.side);
        add(f, "taker_done", event.active_order_completed ? 1 : 0);
        add(f, "maker_order_id", event.matched_order_id);
        add(f, "maker_uid", event.matched_order_uid);
        add_name(f, "maker_side", core::opposite(taker.side));
        add(f, "maker_done", event.matched_order_completed ? 1 : 0);
        add(f, "maker_state", std::string{event.matched_order_completed ? "filled" : "resting"});
        involved.orders.insert(involved.orders.end(), {taker.order, event.matched_order_id});
        involved.uids.insert(involved.uids.end(), {taker.uid, event.matched_order_uid});
        return f;
    case MatcherEventType::REDUCE:
        own();
        add(f, "done", event.active_order_completed ? 1 : 0);
        add(f, "state", std::string{event.active_order_completed ? "removed" : "resting"});
        return f;
    case MatcherEventType::REJECT:
        own();
        add_name(f, "reason", event.reason);
        return f;
    case MatcherEventType::SELF_TRADE_CANCEL:
        other(core::opposite(taker.side));
        return f;
    case MatcherEventType::MASS_CANCEL_ASK:
    case MatcherEventType::EXPIRED_ASK:
        other(OrderAction::ASK);
        return f;
    case MatcherEventType::MASS_CANCEL_BID:
    case MatcherEventType::EXPIRED_BID:
        other(OrderAction::BID);
        return f;
    case MatcherEventType::STOP_ACTIVATED_ASK:
    case MatcherEventType::STOP_ACTIVATED_BID:
        taker = Taker{.order = event.matched_order_id,
                      .uid = event.matched_order_uid,
                      .side = event.event_type == MatcherEventType::STOP_ACTIVATED_BID
                                  ? OrderAction::BID
                                  : OrderAction::ASK};
        add(f, "order_id", taker.order);
        add(f, "uid", taker.uid);
        add_name(f, "side", taker.side);
        involved.orders.push_back(taker.order);
        involved.uids.push_back(taker.uid);
        return f;
    case MatcherEventType::UNCROSS_ASK:
    case MatcherEventType::UNCROSS_BID:
        taker = Taker{.order = event.matched_order_id,
                      .uid = event.matched_order_uid,
                      .side = core::marker_side(event.event_type)};
        add(f, "order_id", taker.order);
        add(f, "uid", taker.uid);
        add_name(f, "side", taker.side);
        add(f, "price", event.price);
        add(f, "size", event.size);
        involved.orders.push_back(taker.order);
        involved.uids.push_back(taker.uid);
        return f;
    case MatcherEventType::STATUS_CHANGED:
        add_code<core::SymbolStatus>(f, "status", event.size);
        return f;
    case MatcherEventType::BINARY_EVENT:
        return std::nullopt;
    }
    return std::nullopt;
}

bool contains(const std::vector<std::int64_t>& values, std::int64_t value) {
    return std::ranges::find(values, value) != values.end();
}

bool passes(const Filter& filter,
            const Record& record,
            const OrderCommand& cmd,
            const Involved& involved) {
    const auto named = [](const std::optional<std::int64_t>& want,
                          const std::optional<std::int64_t>& field,
                          const std::vector<std::int64_t>& more) {
        return !want || (field && *field == *want) || contains(more, *want);
    };
    return named(filter.uid, uid_of(cmd), involved.uids)
           && named(filter.order, order_of(cmd), involved.orders)
           && named(filter.symbol, symbol_of(cmd), involved.symbols)
           && (!filter.session || cmd.session_id == *filter.session)
           && (!filter.operator_id
               || static_cast<std::int64_t>(core::command_operator(cmd)) == *filter.operator_id)
           && (!filter.base || record.base == *filter.base)
           && (!filter.partition || record.partition == *filter.partition)
           && (!filter.from_seq || record.sequence >= *filter.from_seq)
           && (!filter.to_seq || record.sequence <= *filter.to_seq)
           && (!filter.since || cmd.timestamp >= *filter.since)
           && (!filter.until || cmd.timestamp <= *filter.until);
}

void write_text(std::ostream& out, const Fields& fields) {
    bool first = true;
    for (const Field& field : fields) {
        out << (first ? "" : " ") << field.name << '=';
        first = false;
        if (const auto* number = std::get_if<std::int64_t>(&field.value)) {
            out << *number;
        } else {
            out << std::get<std::string>(field.value);
        }
    }
}

void write_json_string(std::ostream& out, std::string_view text) {
    out << '"';
    for (const char c : text) {
        if (c == '"' || c == '\\') {
            out << '\\' << c;
        } else if (static_cast<unsigned char>(c) < 0x20) {
            std::array<char, 8> escaped{};
            std::snprintf(escaped.data(), escaped.size(), "\\u%04x", static_cast<unsigned>(c));
            out << escaped.data();
        } else {
            out << c;
        }
    }
    out << '"';
}

void write_json_members(std::ostream& out, const Fields& fields) {
    bool first = true;
    for (const Field& field : fields) {
        out << (first ? "" : ",");
        first = false;
        write_json_string(out, field.name);
        out << ':';
        if (const auto* number = std::get_if<std::int64_t>(&field.value)) {
            out << *number;
        } else {
            write_json_string(out, std::get<std::string>(field.value));
        }
    }
}

void write_json_array(std::ostream& out, std::string_view name, const std::vector<Fields>& items) {
    out << ',';
    write_json_string(out, name);
    out << ":[";
    for (std::size_t i = 0; i < items.size(); ++i) {
        out << (i == 0 ? "{" : ",{");
        write_json_members(out, items[i]);
        out << '}';
    }
    out << ']';
}

void write_entry(std::ostream& out,
                 bool json,
                 const Fields& command,
                 const std::vector<Fields>& events,
                 bool replayed) {
    if (json) {
        out << '{';
        write_json_members(out, command);
        if (replayed) {
            write_json_array(out, "events", events);
        }
        out << "}\n";
        return;
    }
    write_text(out, command);
    out << '\n';
    for (const Fields& event : events) {
        out << "  ";
        write_text(out, event);
        out << '\n';
    }
}

std::optional<std::vector<std::byte>> read_file(const std::filesystem::path& path) {
    std::ifstream in{path, std::ios::binary};
    if (!in) {
        return std::nullopt;
    }
    std::vector<std::byte> bytes;
    std::array<char, 1 << 16> chunk{};
    while (in.read(chunk.data(), static_cast<std::streamsize>(chunk.size())) || in.gcount() > 0) {
        const auto* const begin = reinterpret_cast<const std::byte*>(chunk.data());
        bytes.insert(bytes.end(), begin, begin + in.gcount());
    }
    if (in.bad()) {
        return std::nullopt;
    }
    return bytes;
}

/// A torn tail is not damage.
bool tell_end(std::ostream& err,
              const JournalFile& file,
              core::JournalEnd end,
              std::size_t at,
              std::size_t size) {
    switch (end) {
    case core::JournalEnd::CLEAN:
        return true;
    case core::JournalEnd::TORN_TAIL:
        // Never acknowledged: a crash leaves one, as does a partition appended to while read.
        err << kProgram << ": note: " << file.path.string() << ": a torn tail at byte " << at
            << " of " << size << ", never acknowledged; what precedes it is whole\n";
        return true;
    case core::JournalEnd::CORRUPT:
        err << kProgram << ": error: " << file.path.string() << ": damage at byte " << at << " of "
            << size << "; the rest of the partition is not read\n";
        return false;
    case core::JournalEnd::WRONG_VERSION:
        err << kProgram << ": error: " << file.path.string() << ": a frame of another journal "
            << "version at byte " << at << "; this tool reads versions "
            << core::kOldestJournalVersion << " to " << core::kJournalVersion << '\n';
        return false;
    }
    return false;
}

/// A front trimmed away is no hole in a dump, but a replay needs a base from its first partition.
bool partitions_whole(std::ostream& err, std::span<const JournalFile> files, bool from_first) {
    bool whole = true;
    for (std::size_t i = 0; i < files.size(); ++i) {
        const JournalFile& file = files[i];
        const bool begins = i == 0 || files[i - 1].exchange_id != file.exchange_id
                            || files[i - 1].base != file.base;
        const std::int32_t expected = begins ? 1 : files[i - 1].partition + 1;
        if (file.partition == expected || (begins && !from_first)) {
            continue;
        }
        err << kProgram << ": error: journal " << file.exchange_id << " base " << file.base
            << " lacks partition " << expected << " before " << file.partition << '\n';
        whole = false;
    }
    return whole;
}

struct Options {
    std::string command;
    std::filesystem::path folder;
    Filter filter;
    bool json = false;
    std::filesystem::path config;
    std::vector<std::string> sets;
    std::optional<std::int64_t> until_seq;
    std::optional<std::int64_t> report;
};

constexpr std::string_view kUsage =
    "usage: oeme-journal dump RUN_FOLDER [--json] [filters]\n"
    "       oeme-journal replay --config NODE_TOML [--set path=value ...] RUN_FOLDER\n"
    "                        [--until-seq N | --until TIME] [--report UID] [--json] [filters]\n"
    "       oeme-journal --version\n"
    "  RUN_FOLDER: a node's journal.dir/run-<epoch>; nothing in it is written\n"
    "  filters: --uid N --order N --symbol N --session N --operator N --base N --partition N\n"
    "           --from-seq N --to-seq N --since TIME --until TIME\n"
    "  TIME: nanoseconds since the epoch, or ISO-8601 UTC such as 2026-12-25T10:03:00.5Z\n"
    "  replay begins at the newest whole snapshot before the first command --from-seq or\n"
    "  --since asks for, or at the oldest without them, and stops after --until-seq N or before\n"
    "  the first command stamped after --until TIME; --base and --partition say where N is\n";

int usage(std::ostream& err, std::string_view why) {
    err << kProgram << ": " << why << '\n' << kUsage;
    return kExitUsage;
}

std::optional<Options> parse(std::span<const std::string> args, std::ostream& err) {
    Options o;
    if (args.empty() || (args[0] != "dump" && args[0] != "replay")) {
        usage(err, args.empty() ? "no command" : "unknown command " + args[0]);
        return std::nullopt;
    }
    o.command = args[0];
    const bool replay = o.command == "replay";
    for (std::size_t i = 1; i < args.size(); ++i) {
        const std::string_view arg = args[i];
        if (arg == "--json") {
            o.json = true;
            continue;
        }
        if (!arg.starts_with("--")) {
            if (!o.folder.empty()) {
                usage(err, "one run folder only");
                return std::nullopt;
            }
            o.folder = args[i];
            continue;
        }
        if (i + 1 >= args.size()) {
            usage(err, std::string{arg} + " needs a value");
            return std::nullopt;
        }
        const std::string& value = args[++i];
        std::optional<std::int64_t>* number = nullptr;
        std::optional<std::int64_t>* time = nullptr;
        if (arg == "--uid") {
            number = &o.filter.uid;
        } else if (arg == "--order") {
            number = &o.filter.order;
        } else if (arg == "--symbol") {
            number = &o.filter.symbol;
        } else if (arg == "--session") {
            number = &o.filter.session;
        } else if (arg == "--operator") {
            number = &o.filter.operator_id;
        } else if (arg == "--base") {
            number = &o.filter.base;
        } else if (arg == "--partition") {
            number = &o.filter.partition;
        } else if (arg == "--from-seq") {
            number = &o.filter.from_seq;
        } else if (arg == "--to-seq") {
            number = &o.filter.to_seq;
        } else if (arg == "--since") {
            time = &o.filter.since;
        } else if (arg == "--until") {
            time = &o.filter.until;
        } else if (replay && arg == "--until-seq") {
            number = &o.until_seq;
        } else if (replay && arg == "--report") {
            number = &o.report;
        } else if (replay && arg == "--config") {
            o.config = value;
        } else if (replay && arg == "--set") {
            o.sets.push_back(value);
        } else {
            usage(err, "unknown option " + std::string{arg} + " for " + o.command);
            return std::nullopt;
        }
        if (number != nullptr) {
            *number = number_of(value);
            if (!number->has_value()) {
                usage(err, std::string{arg} + " takes a number, not " + value);
                return std::nullopt;
            }
        } else if (time != nullptr) {
            *time = parse_time(value);
            if (!time->has_value()) {
                usage(err, std::string{arg} + " takes nanoseconds or ISO-8601 UTC, not " + value);
                return std::nullopt;
            }
        }
    }
    if (o.folder.empty()) {
        usage(err, "no run folder");
        return std::nullopt;
    }
    if (replay && o.config.empty()) {
        usage(err, "replay needs the node's --config");
        return std::nullopt;
    }
    if (o.until_seq && o.filter.until) {
        usage(err, "one stopping point: --until-seq or --until");
        return std::nullopt;
    }
    return o;
}

int dump(const Options& o, std::ostream& out, std::ostream& err) {
    const std::vector<JournalFile> files = journal_files(o.folder);
    if (files.empty()) {
        err << kProgram << ": no journal partitions in " << o.folder.string()
            << " (a node writes them in journal.dir/run-<epoch>)\n";
        return kExitUsage;
    }
    int status = partitions_whole(err, files, false) ? kExitOk : kExitDamage;
    for (const JournalFile& file : files) {
        const std::optional<std::vector<std::byte>> bytes = read_file(file.path);
        if (!bytes) {
            err << kProgram << ": error: " << file.path.string() << " cannot be read\n";
            status = kExitDamage;
            continue;
        }
        std::size_t at = 0;
        const core::JournalEnd end = core::read_journal(
            *bytes,
            [&](const OrderCommand& cmd, std::int64_t sequence) {
                const Record record{file.base, file.partition, sequence, cmd};
                if (passes(o.filter, record, cmd, {})) {
                    write_entry(out, o.json, command_fields(record, cmd), {}, false);
                }
            },
            &at);
        if (!tell_end(err, file, end, at, bytes->size())) {
            status = kExitDamage;
        }
    }
    return status;
}

struct Bounds {
    std::optional<Position> stop; ///< the first record not replayed
    std::optional<Position> first;
};

Bounds bounds_of(const Options& o, std::span<const JournalFile> files) {
    Bounds bounds;
    const bool ask_first = o.filter.from_seq || o.filter.since;
    if (!o.until_seq && !o.filter.until && !ask_first) {
        return bounds;
    }
    for (const JournalFile& file : files) {
        const std::optional<std::vector<std::byte>> bytes = read_file(file.path);
        if (!bytes) {
            continue; // the replay says so when it gets there
        }
        std::int64_t index = 0;
        static_cast<void>(core::read_journal(*bytes, [&](const OrderCommand& cmd,
                                                         std::int64_t sequence) {
            const Position here{file.base, file.partition, index++};
            // Sequences restart at each node start: look where --base and --partition say.
            const bool placed = (!o.filter.base || file.base == *o.filter.base)
                                && (!o.filter.partition || file.partition == *o.filter.partition);
            if (!bounds.stop) {
                if (o.until_seq && placed && sequence >= *o.until_seq) {
                    // A number no record has (queries take numbers too) stops before the next.
                    bounds.stop = sequence == *o.until_seq
                                      ? Position{here.base, here.partition, here.index + 1}
                                      : here;
                } else if (o.filter.until && cmd.timestamp > *o.filter.until) {
                    bounds.stop = here;
                }
            }
            if (ask_first && !bounds.first
                && (!o.filter.from_seq || (placed && sequence >= *o.filter.from_seq))
                && (!o.filter.since || cmd.timestamp >= *o.filter.since)) {
                bounds.first = here;
            }
        }));
    }
    return bounds;
}

/// The core writes a withdrawal's currency into `symbol` as it runs one: not compared there.
bool same_command(const OrderCommand& a, const OrderCommand& b) {
    const bool symbol_is_the_cores = a.command == OrderCommandType::WITHDRAW_SETTLE
                                     || a.command == OrderCommandType::WITHDRAW_CANCEL;
    return a.command == b.command && a.timestamp == b.timestamp && a.session_id == b.session_id
           && a.client_seq == b.client_seq && a.uid == b.uid && a.order_id == b.order_id
           && (symbol_is_the_cores || a.symbol == b.symbol);
}

void print_replayed(std::ostream& out,
                    const Options& o,
                    const Record& record,
                    const OrderCommand& cmd,
                    const core::EventPoolView* events) {
    Involved involved;
    std::vector<Fields> event_lines;
    Fields fields = command_fields(record, cmd);
    if (events == nullptr) {
        add(fields, "result", std::string{"DUPLICATE"});
    } else {
        add_name(fields, "result", cmd.result_code);
        add(fields, "shard", cmd.matching_shard);
        add(fields, "shard_seq", cmd.shard_sequence());
        Taker taker{.order = cmd.order_id, .uid = cmd.uid, .side = cmd.action};
        const bool every_symbol = cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS
                                  || cmd.command == OrderCommandType::END_OF_DAY;
        for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent;
             ref = (*events)[ref].next) {
            const core::MatcherTradeEvent& event = (*events)[ref];
            if (std::optional<Fields> line = event_fields(
                    event, every_symbol ? event.section : cmd.symbol, taker, involved)) {
                event_lines.push_back(std::move(*line));
            }
        }
    }
    if (passes(o.filter, record, cmd, involved)) {
        write_entry(out, o.json, fields, event_lines, true);
    }
}

void print_report(std::ostream& out, bool json, const core::SingleUserReport& report) {
    Fields head;
    add(head, "uid", report.uid);
    add(head, "found", report.found ? 1 : 0);
    add_name(head, "status", report.status);
    std::vector<Fields> balances;
    for (const auto& [currency, amount] : report.balances) {
        Fields f;
        add(f, "currency", currency);
        add(f, "amount", amount);
        balances.push_back(std::move(f));
    }
    std::vector<Fields> positions;
    for (const core::SymbolPositionRecord& position : report.positions) {
        Fields f;
        add(f, "symbol", position.symbol);
        add(f, "currency", position.currency);
        add_name(f, "direction", position.direction);
        add(f, "open_volume", position.open_volume);
        add(f, "open_price_sum", position.open_price_sum);
        add(f, "profit", position.profit);
        add(f, "pending_buy_size", position.pending_buy_size);
        add(f, "pending_sell_size", position.pending_sell_size);
        positions.push_back(std::move(f));
    }
    std::vector<Fields> orders;
    for (const auto& [symbol, list] : report.orders) {
        for (const core::Order& order : list) {
            Fields f;
            add(f, "symbol", symbol);
            add(f, "order_id", order.order_id);
            add_name(f, "side", order.action);
            add(f, "price", order.price);
            add(f, "size", order.size);
            add(f, "filled", order.filled);
            add(f, "remaining", order.remaining());
            add(f, "reserve_bid_price", order.reserve_bid_price);
            add(f, "time", format_time(order.timestamp));
            add(f, "time_ns", order.timestamp);
            orders.push_back(std::move(f));
        }
    }
    std::vector<Fields> withdrawals;
    for (const core::PendingWithdrawal& hold : report.withdrawals) {
        Fields f;
        add(f, "withdrawal", hold.id);
        add(f, "currency", hold.currency);
        add(f, "amount", hold.amount);
        withdrawals.push_back(std::move(f));
    }
    if (json) {
        out << "{\"report\":{";
        write_json_members(out, head);
        write_json_array(out, "balances", balances);
        write_json_array(out, "positions", positions);
        write_json_array(out, "orders", orders);
        write_json_array(out, "withdrawals", withdrawals);
        out << "}}\n";
        return;
    }
    out << "report ";
    write_text(out, head);
    out << '\n';
    const auto lines = [&out](std::string_view kind, const std::vector<Fields>& items) {
        for (const Fields& item : items) {
            out << "  " << kind << ' ';
            write_text(out, item);
            out << '\n';
        }
    };
    lines("balance", balances);
    lines("position", positions);
    lines("order", orders);
    lines("withdrawal", withdrawals);
}

std::optional<std::uint64_t> epoch_of(const std::filesystem::path& folder) {
    std::string name = folder.filename().string();
    if (name.empty()) {
        name = folder.parent_path().filename().string(); // a path that ends in a slash
    }
    if (!name.starts_with("run-")) {
        return std::nullopt;
    }
    const std::optional<std::int64_t> epoch = number_of(std::string_view{name}.substr(4));
    if (!epoch || *epoch < 0) {
        return std::nullopt;
    }
    return static_cast<std::uint64_t>(*epoch);
}

int replay(const Options& o, std::ostream& out, std::ostream& err, const Environment& environment) {
    config::ConfigSources sources;
    sources.file = o.config;
    sources.environment = environment;
    sources.sets = o.sets;
    const config::LoadedConfig loaded = config::load_config(sources);
    if (!loaded.ok()) {
        for (const std::string& error : loaded.errors) {
            err << kProgram << ": " << error << '\n';
        }
        return kExitUsage;
    }
    const config::NodeConfig& config = loaded.config;
    const std::vector<JournalFile> files = journal_files(o.folder, config.name);
    const Bounds bounds = bounds_of(o, files);
    if (o.until_seq && !bounds.stop) {
        err << kProgram << ": note: no record numbered " << *o.until_seq
            << " or above where asked; the replay goes to the journal's end\n";
    }

    // The folder exists, so the store creates nothing; the tool only loads from it.
    core::FileSnapshotStorage store{o.folder, config.name};
    struct Whole {
        std::int64_t id = 0;
        core::PipelinedExchangeCore::SnapshotDescriptor descriptor;
    };
    std::vector<Whole> candidates;
    for (const std::int64_t id : store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0)) {
        // A snapshot holds every base before its own, so it precedes a place in its base or later.
        if (bounds.stop && id > bounds.stop->base) {
            continue;
        }
        if (const auto descriptor = core::PipelinedExchangeCore::read_descriptor(store, id)) {
            candidates.push_back(Whole{id, *descriptor});
        }
    }
    if (candidates.empty()) {
        err << kProgram << ": no whole snapshot of " << config.name << " in " << o.folder.string()
            << (bounds.stop ? " before the stopping point" : "") << '\n';
        return kExitUsage;
    }
    const Whole* from = &candidates.front();
    if (bounds.first) {
        const auto before = std::ranges::find_if(
            candidates, [&](const Whole& whole) { return whole.id > bounds.first->base; });
        if (before == candidates.begin()) {
            err << kProgram << ": note: no snapshot precedes the first command asked for; "
                << "the replay begins at the oldest\n";
        } else {
            from = &*std::prev(before);
        }
    } else if (o.filter.from_seq || o.filter.since) {
        from = &candidates.back(); // nothing asked for is in the journal: only --report is left
    }

    core::PipelineConfig pipeline = config.pipeline;
    pipeline.replica_epoch = epoch_of(o.folder).value_or(static_cast<std::uint64_t>(config.epoch));
    auto core = std::make_unique<core::PipelinedExchangeCore>(config.core, pipeline);
    if (from->descriptor.fingerprint != core->fingerprint()) {
        err << kProgram << ": snapshot " << from->id << " was taken under other rules than "
            << o.config.string() << " gives\n";
        return kExitUsage;
    }
    if (!core->recover_stopped(store, from->id)) {
        err << kProgram << ": error: snapshot " << from->id << " cannot be loaded\n";
        return kExitDamage;
    }
    err << kProgram << ": replaying from snapshot " << from->id << '\n';

    // Commands come once their group settles, duplicates left out.
    std::deque<Record> pending;
    core->set_replay_handler([&](const OrderCommand& cmd, const core::EventPoolView& events) {
        while (!pending.empty()) {
            const Record record = pending.front();
            pending.pop_front();
            if (same_command(record.cmd, cmd)) {
                print_replayed(out, o, record, cmd, &events);
                return;
            }
            print_replayed(out, o, record, record.cmd, nullptr);
        }
    });

    int status = kExitOk;
    bool stopped = false;
    bool refused = false;
    std::int64_t replayed = 0;
    std::vector<std::int64_t> visited;
    // Recovery's chain: a base ending with a snapshot's persist goes on in that snapshot's base.
    for (std::int64_t base = from->id;;) {
        visited.push_back(base);
        std::vector<JournalFile> parts;
        std::ranges::copy_if(files, std::back_inserter(parts),
                             [base](const JournalFile& file) { return file.base == base; });
        if (!partitions_whole(err, parts, true)) {
            status = kExitDamage;
            break;
        }
        bool ends_with_persist = false;
        std::int64_t persisted = 0;
        bool damaged = false;
        for (const JournalFile& part : parts) {
            const std::optional<std::vector<std::byte>> bytes = read_file(part.path);
            if (!bytes) {
                err << kProgram << ": error: " << part.path.string() << " cannot be read\n";
                damaged = true;
                break;
            }
            std::int64_t index = 0;
            std::size_t at = 0;
            const core::JournalEnd end = core::read_journal(
                *bytes,
                [&](const OrderCommand& cmd, std::int64_t sequence) {
                    const Position here{part.base, part.partition, index++};
                    if (stopped || refused) {
                        return;
                    }
                    if (bounds.stop && here >= *bounds.stop) {
                        stopped = true;
                        return;
                    }
                    ends_with_persist = cmd.command == OrderCommandType::PERSIST_STATE_RISK;
                    persisted = cmd.order_id;
                    if (!ends_with_persist) {
                        pending.push_back(Record{part.base, part.partition, sequence, cmd});
                    }
                    if (!core->replay_journal_record(cmd, sequence)) {
                        err << kProgram << ": error: the core refused sequence " << sequence
                            << " of " << part.path.string() << '\n';
                        refused = true;
                        return;
                    }
                    ++replayed;
                },
                &at);
            if (!tell_end(err, part, end, at, bytes->size())) {
                damaged = true;
                break;
            }
            if (stopped || refused) {
                break;
            }
        }
        if (damaged || refused) {
            status = kExitDamage;
        }
        if (damaged || refused || stopped || !ends_with_persist || contains(visited, persisted)
            || std::ranges::none_of(
                files, [persisted](const JournalFile& file) { return file.base == persisted; })) {
            break;
        }
        base = persisted;
    }
    core->settle_replay();
    for (const Record& record : pending) {
        print_replayed(out, o, record, record.cmd, nullptr);
    }
    pending.clear();
    err << kProgram << ": replayed " << replayed << " records" << (stopped ? ", then stopped" : "")
        << '\n';

    if (o.report) {
        const std::optional<core::SingleUserReport> report =
            core->single_user_report_stopped(*o.report);
        if (!report) {
            err << kProgram << ": error: the report of account " << *o.report
                << " cannot be read\n";
            return kExitDamage;
        }
        print_report(out, o.json, *report);
    }
    return status;
}

} // namespace

std::vector<JournalFile> journal_files(const std::filesystem::path& folder,
                                       std::string_view exchange_id) {
    constexpr std::string_view kSuffix = core::kJournalExtension;
    std::vector<JournalFile> files;
    // `increment(ec)`: a range-for throws on a listing error; a partial listing is unreadable.
    std::error_code listing;
    std::filesystem::directory_iterator at{folder, listing};
    const std::filesystem::directory_iterator done;
    for (; !listing && at != done; at.increment(listing)) {
        const std::filesystem::directory_entry& entry = *at;
        const std::string name = entry.path().filename().string();
        // `{exchange}_{base}_{partition}.journal`, read from the right: an id may hold '_'.
        if (!name.ends_with(kSuffix)) {
            continue;
        }
        const std::string_view stem =
            std::string_view{name}.substr(0, name.size() - kSuffix.size());
        const std::size_t last = stem.rfind('_');
        const std::size_t middle =
            last == std::string_view::npos || last == 0 ? last : stem.rfind('_', last - 1);
        if (middle == std::string_view::npos || middle == 0) {
            continue;
        }
        const std::string id{stem.substr(0, middle)};
        const std::string_view numbers = stem.substr(middle + 1);
        const std::size_t split = numbers.find('_');
        if ((!exchange_id.empty() && id != exchange_id) || split == std::string_view::npos) {
            continue;
        }
        const std::optional<std::int64_t> base = number_of(numbers.substr(0, split));
        std::uint32_t partition = 0;
        const std::string_view hex = numbers.substr(split + 1);
        const auto [end, error] =
            std::from_chars(hex.data(), hex.data() + hex.size(), partition, 16);
        if (!base || error != std::errc{} || end != hex.data() + hex.size() || partition < 1
            || partition > static_cast<std::uint32_t>(std::numeric_limits<std::int32_t>::max())) {
            continue;
        }
        const auto number = static_cast<std::int32_t>(partition);
        // Only names a node writes: "0001a" or "+5" only look like one.
        if (name
            != id + "_" + std::to_string(*base) + "_" + partition_suffix(number)
                   + std::string{kSuffix}) {
            continue;
        }
        files.push_back(JournalFile{id, *base, number, entry.path()});
    }
    if (listing) {
        throw core::JournalUnreadable{listing, "folder " + folder.string() + " cannot be listed"};
    }
    std::ranges::sort(files, [](const JournalFile& a, const JournalFile& b) {
        return std::tie(a.exchange_id, a.base, a.partition)
               < std::tie(b.exchange_id, b.base, b.partition);
    });
    return files;
}

int run(std::span<const std::string> args,
        std::ostream& out,
        std::ostream& err,
        const Environment& environment) {
    if (args.size() == 1 && (args[0] == "--help" || args[0] == "help")) {
        out << kUsage;
        return kExitOk;
    }
    if (args.size() == 1 && args[0] == "--version") {
        out << core::release_line(kProgram) << '\n';
        return kExitOk;
    }
    const std::optional<Options> options = parse(args, err);
    if (!options) {
        return kExitUsage;
    }
    // Checked first: the snapshot store makes a folder it does not find.
    if (!std::filesystem::is_directory(options->folder)) {
        err << kProgram << ": no folder " << options->folder.string() << '\n';
        return kExitUsage;
    }
    try {
        return options->command == "dump" ? dump(*options, out, err)
                                          : replay(*options, out, err, environment);
    } catch (const core::JournalUnreadable& error) {
        err << kProgram << ": error: " << error.what() << '\n';
        return kExitDamage;
    } catch (const std::exception& error) {
        err << kProgram << ": " << error.what() << '\n';
        return kExitUsage;
    }
}

} // namespace oeme::journal
