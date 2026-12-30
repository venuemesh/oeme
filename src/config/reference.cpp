// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/reference.hpp"

#include "oeme/config/document.hpp"
#include "oeme/config/row_builders.hpp"

#include <array>
#include <charconv>
#include <limits>
#include <map>
#include <set>

namespace oeme::config {

namespace {

using core::CoreSymbolSpecification;
using core::SymbolType;
using RS = ReferenceSymbol;
using Spec = CoreSymbolSpecification;
using RC = ReferenceAccountClass;
using RA = ReferenceAccounts;
using RD = ReferenceDeposit;

constexpr std::int64_t kMaxI64 = std::numeric_limits<std::int64_t>::max();
constexpr std::int64_t kMaxI32 = std::numeric_limits<std::int32_t>::max();
constexpr std::int64_t kMaxUid = kMaxI64;

constexpr std::array<std::string_view, 3> kTypes{"CURRENCY_EXCHANGE_PAIR", "FUTURES_CONTRACT",
                                                 "OPTION"};
constexpr std::array<std::string_view, 5> kStatuses{"TRADING", "HALTED", "CLOSED", "AUCTION",
                                                    "DELISTED"};
constexpr std::array<std::string_view, 3> kModes{"TRADE", "CLOSE_ONLY", "CANCEL_ONLY"};
constexpr std::array<std::string_view, 2> kFeeModes{"PER_LOT", "BPS"};

template <typename C, auto... Ms>
constexpr Row<C> whole(std::string_view path,
                       std::string_view unit,
                       std::int64_t min,
                       std::int64_t max,
                       std::string_view description) {
    return rows::integer<C, Ms...>(path, SettingClass::STATE, unit, min, max, Constraint::NONE,
                                   description);
}

const std::array kSymbolRows{
    whole<RS, &RS::spec, &Spec::symbol_id>("symbol.id",
                                           {},
                                           1,
                                           kMaxI32,
                                           "The symbol's number, unique."),
    rows::choice<RS, SymbolType, kTypes, &RS::spec, &Spec::type>(
        "symbol.type",
        SettingClass::STATE,
        "A spot pair or a futures contract."),
    whole<RS, &RS::spec, &Spec::base_currency>("symbol.base_currency",
                                               {},
                                               1,
                                               kMaxI32,
                                               "The currency of the base asset."),
    whole<RS, &RS::spec, &Spec::quote_currency>(
        "symbol.quote_currency",
        {},
        1,
        kMaxI32,
        "The currency of the quote asset, and of settlement."),
    whole<RS, &RS::spec, &Spec::base_scale_k>("symbol.base_scale",
                                              "units",
                                              1,
                                              kMaxI64,
                                              "Base-currency units in one lot."),
    whole<RS, &RS::spec, &Spec::quote_scale_k>("symbol.quote_scale",
                                               "units",
                                               1,
                                               kMaxI64,
                                               "Quote-currency units in one price step."),
    whole<RS, &RS::spec, &Spec::taker_fee>(
        "symbol.taker_fee",
        "units",
        0,
        kMaxI64,
        "Quote units a lot, or bps of its value under fee_mode BPS, charged to the taker; at "
        "least the maker's."),
    whole<RS, &RS::spec, &Spec::maker_fee>(
        "symbol.maker_fee",
        "units",
        0,
        kMaxI64,
        "Quote units a lot, or bps of its value under fee_mode BPS, charged to the maker."),
    rows::choice<RS, core::FeeMode, kFeeModes, &RS::spec, &Spec::fee_mode>(
        "symbol.fee_mode",
        SettingClass::STATE,
        "How the fees count: quote units a lot, or basis points of its value (at most 10000)."),
    whole<RS, &RS::spec, &Spec::margin_buy>("symbol.margin_buy",
                                            "units",
                                            0,
                                            kMaxI64,
                                            "Quote units a lot of long exposure; futures only."),
    whole<RS, &RS::spec, &Spec::margin_sell>("symbol.margin_sell",
                                             "units",
                                             0,
                                             kMaxI64,
                                             "Quote units a lot of short exposure; futures only."),
    whole<RS, &RS::spec, &Spec::maintenance_margin_bps>(
        "symbol.maintenance_margin_bps",
        "bps",
        0,
        10'000,
        "The maintenance margin, of the initial; futures only."),
    whole<RS, &RS::spec, &Spec::initial_margin_bps>(
        "symbol.initial_margin_bps",
        "bps",
        0,
        10'000,
        "The initial margin, of the mark times the size, when above margin_buy or margin_sell; "
        "futures only."),
    whole<RS, &RS::spec, &Spec::liquidation_fee_bps>(
        "symbol.liquidation_fee_bps",
        "bps",
        0,
        10'000,
        "Of what a liquidation closes, into the insurance fund; futures only."),
    whole<RS, &RS::spec, &Spec::expiry_time>(
        "symbol.expiry_time",
        "ns",
        0,
        kMaxI64,
        "Book time since the epoch at which the contract stops trading; 0, a perpetual; futures "
        "only."),
    whole<RS, &RS::spec, &Spec::max_order_size>("symbol.max_order_size",
                                                "lots",
                                                0,
                                                kMaxI64,
                                                "The largest order; 0, no limit."),
    whole<RS, &RS::spec, &Spec::max_order_notional>(
        "symbol.max_order_notional",
        "units",
        0,
        kMaxI64,
        "The largest order's price times size; 0, no limit."),
    whole<RS, &RS::spec, &Spec::min_price>("symbol.min_price",
                                           "steps",
                                           0,
                                           kMaxI64,
                                           "The lowest price; 0, none."),
    whole<RS, &RS::spec, &Spec::max_price>("symbol.max_price",
                                           "steps",
                                           0,
                                           kMaxI64,
                                           "The highest price; 0, none."),
    whole<RS, &RS::spec, &Spec::band_bps>(
        "symbol.band_bps",
        "bps",
        0,
        10'000,
        "How far from the last trade an order may be priced; 0, any."),
    whole<RS, &RS::spec, &Spec::max_orders>("symbol.max_orders",
                                            "orders",
                                            0,
                                            kMaxI32,
                                            "The most orders resting in the book; 0, no limit."),
    whole<RS, &RS::spec, &Spec::price_tick>("symbol.price_tick",
                                            "steps",
                                            0,
                                            kMaxI64,
                                            "Prices are a multiple of this; 0 or 1, any."),
    whole<RS, &RS::spec, &Spec::group>("symbol.group",
                                       {},
                                       0,
                                       63,
                                       "Its group, which account classes name."),
    rows::word<RS, kStatuses, &RS::status>(
        "symbol.status",
        SettingClass::STATE,
        "Its status to begin with (SET_SYMBOL_STATUS): AUCTION opens with an auction; DELISTED, "
        "read again by reload-reference, delists it."),
    whole<RS, &RS::halt_bps>("symbol.halt_bps",
                             "bps",
                             0,
                             10'000,
                             "A trade further than this from the reference price halts the symbol "
                             "into an auction instead; 0, never."),
    whole<RS, &RS::halt_auction_s>(
        "symbol.halt_auction_s",
        "s",
        0,
        86'400,
        "How long the auction of a volatility halt lasts, in book time."),
    whole<RS, &RS::halt_reference_s>(
        "symbol.halt_reference_s",
        "s",
        0,
        86'400,
        "How often the halt's reference price follows the last trade; 0, only at an uncross."),
    rows::integer<RS, &RS::shard>(
        "symbol.shard",
        SettingClass::RESTART,
        {},
        -1,
        127,
        Constraint::NONE,
        "The matching shard its book goes to (MOVE_SYMBOL); -1, the core's choice."),
};

const std::array kClassRows{
    whole<RC, &RC::id>("account_class.id",
                       {},
                       1,
                       255,
                       "The class's number; class 0 has no limits."),
    whole<RC, &RC::groups>("account_class.groups",
                           {},
                           -1,
                           kMaxI64,
                           "The symbol groups its users may add to, a bit each; -1, every group."),
    whole<RC, &RC::max_orders>(
        "account_class.max_orders",
        "orders",
        0,
        kMaxI64,
        "The most open orders and pending stops a user may have; 0, no limit."),
    whole<RC, &RC::max_position>(
        "account_class.max_position",
        "lots",
        0,
        kMaxI64,
        "The most lots a futures position may reach on either side; 0, no limit."),
    rows::word<RC, kModes, &RC::mode>(
        "account_class.mode",
        SettingClass::STATE,
        "What its users may do: trade, close positions only, or cancel only."),
    whole<RC, &RC::fee_discount_bps>(
        "account_class.fee_discount_bps",
        "bps",
        0,
        10'000,
        "Taken off its users' positive fees when charged, rounded down; 0, none."),
};

const std::array kAccountRows{
    whole<RA, &RA::uid>("account.uid", {}, 1, kMaxUid, "The first account's user id."),
    whole<RA, &RA::count>("account.count", "accounts", 1, 100'000'000, "How many, from uid on."),
    whole<RA, &RA::account_class>("account.class",
                                  {},
                                  0,
                                  255,
                                  "The account class they are put in; 0, none."),
};

const std::array kDepositRows{
    whole<RD, &RD::uid>("deposit.uid", {}, 1, kMaxUid, "The first account's user id."),
    whole<RD, &RD::count>("deposit.count",
                          "accounts",
                          1,
                          100'000'000,
                          "How many accounts, from uid on."),
    whole<RD, &RD::currency>("deposit.currency", {}, 1, kMaxI32, "The currency."),
    whole<RD, &RD::amount>("deposit.amount", "units", 1, kMaxI64, "What each account is given."),
};

constexpr std::array<std::string_view, 1> kSymbolSection{"symbol"};
constexpr std::array<std::string_view, 1> kClassSection{"account_class"};
constexpr std::array<std::string_view, 1> kAccountSection{"account"};
constexpr std::array<std::string_view, 1> kDepositSection{"deposit"};

/// A table where an array of tables is wanted ("symbol.id") gets index max.
bool split(std::string_view path,
           std::string_view section,
           std::size_t& index,
           std::string& row_path) {
    if (!path.starts_with(section)
        || (path.size() > section.size() && path[section.size()] != '.')) {
        return false;
    }
    if (path.size() == section.size()) {
        row_path = std::string{path};
        index = std::numeric_limits<std::size_t>::max();
        return true;
    }
    const std::string_view rest = path.substr(section.size() + 1);
    const std::size_t dot = rest.find('.');
    const std::string_view digits = rest.substr(0, dot);
    const auto [end, error] = std::from_chars(digits.data(), digits.data() + digits.size(), index);
    if (error != std::errc{} || end != digits.data() + digits.size() || digits.empty()) {
        row_path = std::string{path};
        index = std::numeric_limits<std::size_t>::max();
        return true;
    }
    row_path = std::string{section};
    if (dot != std::string_view::npos) {
        row_path += rest.substr(dot);
    }
    return true;
}

template <typename C, std::size_t N>
bool take(const Entry& entry,
          std::string_view section,
          const std::array<Row<C>, N>& rows,
          std::span<const std::string_view> sections,
          std::map<std::size_t, C>& into,
          ErrorList& errors) {
    std::size_t index = 0;
    std::string row_path;
    if (!split(entry.path, section, index, row_path)) {
        return false;
    }
    if (index == std::numeric_limits<std::size_t>::max()) {
        errors.add(entry, entry.path, "wants an array of tables, [[" + std::string{section} + "]]");
        return true;
    }
    Entry inner = entry;
    inner.path = row_path;
    static_cast<void>(
        apply_entry(std::span<const Row<C>>{rows}, sections, into[index], inner, errors));
    return true;
}

template <typename C>
std::vector<C> in_order(const std::map<std::size_t, C>& tables) {
    std::vector<C> out;
    out.reserve(tables.size());
    for (const auto& [index, table] : tables) {
        out.push_back(table);
    }
    return out;
}

void check(const ReferenceData& data, std::string_view source, std::vector<std::string>& errors) {
    const auto error = [&](std::string text) {
        errors.push_back(std::string{source} + ": " + std::move(text));
    };
    std::set<std::int32_t> symbols;
    std::set<std::int64_t> groups_used;
    for (std::size_t i = 0; i < data.symbols.size(); ++i) {
        const Spec& s = data.symbols[i].spec;
        const std::string at = "symbol " + std::to_string(i + 1);
        if (s.symbol_id == 0) {
            error(at + ": needs id");
            continue;
        }
        if (!symbols.insert(s.symbol_id).second) {
            error(at + ": symbol " + std::to_string(s.symbol_id) + " is given twice");
        }
        if (s.base_currency == 0 || s.quote_currency == 0) {
            error(at + ": needs base_currency and quote_currency");
        }
        if (s.base_scale_k == 0 || s.quote_scale_k == 0) {
            error(at + ": needs base_scale and quote_scale");
        } else if (s.type == SymbolType::FUTURES_CONTRACT && s.quote_scale_k != 1) {
            error(at + ": a futures contract's quote_scale is 1, as its profit is counted");
        }
        if (!s.fees_are_consistent()) {
            error(at + ": taker_fee is less than maker_fee, or above 10000 under fee_mode BPS");
        }
        if (!s.rules_are_consistent()) {
            error(at + ": min_price is above max_price");
        }
        if (s.type == SymbolType::OPTION) {
            error(at + ": options are not traded");
        }
        if (s.type == SymbolType::CURRENCY_EXCHANGE_PAIR
            && (s.margin_buy != 0 || s.margin_sell != 0 || s.maintenance_margin_bps != 0
                || s.initial_margin_bps != 0 || s.liquidation_fee_bps != 0 || s.expiry_time != 0)) {
            error(at + ": a spot pair has no margin, liquidation or expiry");
        }
    }
    std::set<std::int64_t> classes;
    for (std::size_t i = 0; i < data.account_classes.size(); ++i) {
        const RC& c = data.account_classes[i];
        if (c.id == 0) {
            error("account_class " + std::to_string(i + 1) + ": needs id");
        } else if (!classes.insert(c.id).second) {
            error("account_class " + std::to_string(i + 1) + ": class " + std::to_string(c.id)
                  + " is given twice");
        }
    }
    // Accounts as ranges, none overlapping, so that a deposit's can be found in them.
    std::map<std::int64_t, std::int64_t> ranges; // first uid -> one past the last
    for (std::size_t i = 0; i < data.accounts.size(); ++i) {
        const RA& a = data.accounts[i];
        const std::string at = "account " + std::to_string(i + 1);
        if (a.uid == 0) {
            error(at + ": needs uid");
            continue;
        }
        if (a.count > kMaxI64 - a.uid) {
            error(at + ": runs past the largest user id");
            continue;
        }
        const std::int64_t end = a.uid + a.count;
        const auto next = ranges.lower_bound(a.uid);
        const bool clash = (next != ranges.end() && next->first < end)
                           || (next != ranges.begin() && std::prev(next)->second > a.uid);
        if (clash) {
            error(at + ": its accounts are given twice");
            continue;
        }
        ranges.emplace(a.uid, end);
        if (a.account_class != 0 && !classes.contains(a.account_class)) {
            error(at + ": class " + std::to_string(a.account_class) + " is not an account_class");
        }
    }
    const auto covered = [&](std::int64_t uid, std::int64_t count) {
        auto at = ranges.upper_bound(uid);
        if (at == ranges.begin()) {
            return false;
        }
        --at;
        return at->first <= uid && count <= at->second - uid;
    };
    for (std::size_t i = 0; i < data.deposits.size(); ++i) {
        const RD& d = data.deposits[i];
        const std::string at = "deposit " + std::to_string(i + 1);
        if (d.uid == 0 || d.currency == 0 || d.amount == 0) {
            error(at + ": needs uid, currency and amount");
            continue;
        }
        if (d.count > kMaxI64 - d.uid || !covered(d.uid, d.count)) {
            error(at + ": its accounts are not all in one [[account]]");
        }
    }
}

} // namespace

LoadedReference parse_reference(std::string_view text, std::string_view source) {
    LoadedReference loaded;
    const Document document = parse_document(text, source);
    if (!document.errors.empty()) {
        loaded.errors = document.errors;
        return loaded;
    }
    std::map<std::size_t, RS> symbols;
    std::map<std::size_t, RC> classes;
    std::map<std::size_t, RA> accounts;
    std::map<std::size_t, RD> deposits;
    ErrorList errors;
    for (const Entry& entry : document.entries) {
        if (!take(entry, "symbol", kSymbolRows, kSymbolSection, symbols, errors)
            && !take(entry, "account_class", kClassRows, kClassSection, classes, errors)
            && !take(entry, "account", kAccountRows, kAccountSection, accounts, errors)
            && !take(entry, "deposit", kDepositRows, kDepositSection, deposits, errors)) {
            errors.add_at_key(
                entry, entry.path.substr(0, entry.path.find('.')),
                "no such table; reference data has [[symbol]], [[account_class]], [[account]] and "
                "[[deposit]]");
        }
    }
    errors.move_to(loaded.errors);
    loaded.data.symbols = in_order(symbols);
    loaded.data.account_classes = in_order(classes);
    loaded.data.accounts = in_order(accounts);
    loaded.data.deposits = in_order(deposits);
    if (loaded.errors.empty()) {
        check(loaded.data, source, loaded.errors);
    }
    return loaded;
}

LoadedReference load_reference(const std::string& path) {
    std::string text;
    std::string error;
    if (!read_file(path, text, error)) {
        LoadedReference failed;
        failed.errors.push_back(error);
        return failed;
    }
    return parse_reference(text, path);
}

std::string reference_markdown() {
    std::string out;
    const auto table = [&]<typename C, std::size_t N>(std::string_view heading,
                                                      const std::array<Row<C>, N>& rows,
                                                      const C& defaults) {
        out.append("### [[").append(heading).append("]]\n\n");
        out += markdown_rows(std::span<const Row<C>>{rows}, defaults, false);
        out += '\n';
    };
    table("symbol", kSymbolRows, RS{});
    table("account_class", kClassRows, RC{});
    table("account", kAccountRows, RA{});
    table("deposit", kDepositRows, RD{});
    return out;
}

} // namespace oeme::config
