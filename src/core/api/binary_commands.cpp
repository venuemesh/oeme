// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/binary_commands.hpp"

#include <algorithm>
#include <span>
#include <vector>

namespace oeme::core {
namespace {

// Refuses a count the remaining bytes cannot hold, before anything is reserved.
[[nodiscard]] std::optional<std::int32_t> read_count(BytesReader& in, std::size_t bytes_each) {
    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0) {
        return std::nullopt;
    }
    if (static_cast<std::size_t>(*count) * bytes_each > in.remaining()) {
        return std::nullopt;
    }
    return count;
}

} // namespace

void write_symbol_spec(BytesWriter& out, const CoreSymbolSpecification& spec) {
    out.write_i32(spec.symbol_id);
    out.write_i8(to_code(spec.type));
    out.write_i32(spec.base_currency);
    out.write_i32(spec.quote_currency);
    out.write_i64(spec.base_scale_k);
    out.write_i64(spec.quote_scale_k);
    out.write_i64(spec.taker_fee);
    out.write_i64(spec.maker_fee);
    out.write_i64(spec.margin_buy);
    out.write_i64(spec.margin_sell);
    out.write_i32(spec.maintenance_margin_bps);
    out.write_i64(spec.max_order_size);
    out.write_i64(spec.max_order_notional);
    out.write_i64(spec.min_price);
    out.write_i64(spec.max_price);
    out.write_i32(spec.band_bps);
    out.write_i32(spec.max_orders);
    out.write_i64(spec.price_tick);
    out.write_i8(static_cast<std::int8_t>(spec.group));
}

std::optional<CoreSymbolSpecification> read_symbol_spec(BytesReader& in) {
    CoreSymbolSpecification spec{};

    const auto symbol_id = in.read_i32();
    const auto type_code = in.read_i8();
    const auto base_currency = in.read_i32();
    const auto quote_currency = in.read_i32();
    const auto base_scale_k = in.read_i64();
    const auto quote_scale_k = in.read_i64();
    const auto taker_fee = in.read_i64();
    const auto maker_fee = in.read_i64();
    const auto margin_buy = in.read_i64();
    const auto margin_sell = in.read_i64();
    const auto maintenance_margin_bps = in.read_i32();
    const auto max_order_size = in.read_i64();
    const auto max_order_notional = in.read_i64();
    const auto min_price = in.read_i64();
    const auto max_price = in.read_i64();
    const auto band_bps = in.read_i32();
    const auto max_orders = in.read_i32();
    const auto price_tick = in.read_i64();
    const auto group = in.read_i8();

    if (!symbol_id || !type_code || !base_currency || !quote_currency || !base_scale_k
        || !quote_scale_k || !taker_fee || !maker_fee || !margin_buy || !margin_sell
        || !maintenance_margin_bps || *maintenance_margin_bps < 0
        || *maintenance_margin_bps > 10'000 || !max_order_size || !max_order_notional || !min_price
        || !max_price || !band_bps || !max_orders || !price_tick || !group || *group < 0) {
        return std::nullopt;
    }

    const std::optional<SymbolType> type = from_code<SymbolType>(*type_code);
    if (!type.has_value()) {
        return std::nullopt;
    }

    spec.symbol_id = *symbol_id;
    spec.type = *type;
    spec.base_currency = *base_currency;
    spec.quote_currency = *quote_currency;
    spec.base_scale_k = *base_scale_k;
    spec.quote_scale_k = *quote_scale_k;
    spec.taker_fee = *taker_fee;
    spec.maker_fee = *maker_fee;
    spec.margin_buy = *margin_buy;
    spec.margin_sell = *margin_sell;
    spec.maintenance_margin_bps = static_cast<std::int16_t>(*maintenance_margin_bps);
    spec.max_order_size = *max_order_size;
    spec.max_order_notional = *max_order_notional;
    spec.min_price = *min_price;
    spec.max_price = *max_price;
    spec.band_bps = *band_bps;
    spec.max_orders = *max_orders;
    spec.price_tick = *price_tick;
    spec.group = static_cast<std::uint8_t>(*group);
    if (!spec.rules_are_consistent()) {
        return std::nullopt;
    }
    return spec;
}

std::vector<std::byte> serialize(const AddSymbolsCommand& command) {
    BytesWriter out;
    out.write_i32(static_cast<std::int32_t>(BinaryCommandType::ADD_SYMBOLS));
    out.write_i32(static_cast<std::int32_t>(command.symbols.size()));
    for (const CoreSymbolSpecification& spec : command.symbols) {
        write_symbol_spec(out, spec);
    }
    // Optional tails keep a spot command short; fee modes force the futures one (count 0).
    const bool futures = std::ranges::any_of(command.symbols, [](const auto& spec) {
        return spec.initial_margin_bps != 0 || spec.liquidation_fee_bps != 0
               || spec.expiry_time != 0;
    });
    const bool fee_modes = std::ranges::any_of(
        command.symbols, [](const auto& spec) { return spec.fee_mode != FeeMode::PER_LOT; });
    if (futures) {
        out.write_i32(static_cast<std::int32_t>(command.symbols.size()));
        for (const CoreSymbolSpecification& spec : command.symbols) {
            out.write_i32(spec.initial_margin_bps);
            out.write_i32(spec.liquidation_fee_bps);
            out.write_i64(spec.expiry_time);
        }
    } else if (fee_modes) {
        out.write_i32(0);
    }
    if (fee_modes) {
        out.write_i32(static_cast<std::int32_t>(command.symbols.size()));
        for (const CoreSymbolSpecification& spec : command.symbols) {
            out.write_i8(to_code(spec.fee_mode));
        }
    }
    return out.take();
}

std::vector<std::byte> serialize(const AddAccountsCommand& command) {
    BytesWriter out;
    out.write_i32(static_cast<std::int32_t>(BinaryCommandType::ADD_ACCOUNTS));
    out.write_i32(static_cast<std::int32_t>(command.accounts.size()));
    for (const AddAccountsCommand::Account& account : command.accounts) {
        out.write_i64(account.uid);
        out.write_i32(static_cast<std::int32_t>(account.balances.size()));
        for (const auto& [currency, balance] : account.balances) {
            out.write_i32(currency);
            out.write_i64(balance);
        }
    }
    return out.take();
}

std::optional<DecodedBinaryCommand> decode_binary_command(std::span<const std::byte> payload) {
    BytesReader in{payload};

    const std::optional<std::int32_t> class_code = in.read_i32();
    if (!class_code.has_value()) {
        return std::nullopt;
    }

    DecodedBinaryCommand decoded{};

    switch (*class_code) {
    case static_cast<std::int32_t>(BinaryCommandType::ADD_SYMBOLS): {
        decoded.type = BinaryCommandType::ADD_SYMBOLS;
        // 114 bytes: 3 i32 ids, i8 type, 6 i64, i32 maintenance, 5 i64 + 2 i32 rules, i8 group.
        const std::optional<std::int32_t> count = read_count(in, 114);
        if (!count.has_value()) {
            return std::nullopt;
        }
        decoded.add_symbols.symbols.reserve(static_cast<std::size_t>(*count));
        for (std::int32_t i = 0; i < *count; ++i) {
            std::optional<CoreSymbolSpecification> spec = read_symbol_spec(in);
            if (!spec.has_value()) {
                return std::nullopt;
            }
            decoded.add_symbols.symbols.push_back(*spec);
        }
        // Transfer padding is zeros, which read as no futures fields and no fee modes.
        if (in.remaining() >= 4) {
            const std::optional<std::int32_t> futures = in.read_i32();
            if (*futures != 0 && *futures != *count) {
                return std::nullopt;
            }
            for (CoreSymbolSpecification& spec :
                 std::span{decoded.add_symbols.symbols}.first(static_cast<std::size_t>(*futures))) {
                const std::optional<std::int32_t> initial = in.read_i32();
                const std::optional<std::int32_t> fee = in.read_i32();
                const std::optional<std::int64_t> expiry = in.read_i64();
                if (!initial || !fee || !expiry || *initial < 0 || *initial > 10'000 || *fee < 0
                    || *fee > 10'000) {
                    return std::nullopt;
                }
                spec.initial_margin_bps = static_cast<std::int16_t>(*initial);
                spec.liquidation_fee_bps = static_cast<std::int16_t>(*fee);
                spec.expiry_time = *expiry;
                if (!spec.margins_are_consistent()) {
                    return std::nullopt;
                }
            }
        }
        if (in.remaining() >= 4) {
            const std::optional<std::int32_t> modes = in.read_i32();
            if (*modes != 0 && *modes != *count) {
                return std::nullopt;
            }
            for (CoreSymbolSpecification& spec :
                 std::span{decoded.add_symbols.symbols}.first(static_cast<std::size_t>(*modes))) {
                const std::optional<std::int8_t> code = in.read_i8();
                if (!code.has_value()) {
                    return std::nullopt;
                }
                const std::optional<FeeMode> mode = from_code<FeeMode>(*code);
                if (!mode.has_value()) {
                    return std::nullopt;
                }
                spec.fee_mode = *mode;
                if (!spec.fees_are_consistent()) {
                    return std::nullopt;
                }
            }
        }
        break;
    }

    case static_cast<std::int32_t>(BinaryCommandType::ADD_ACCOUNTS): {
        decoded.type = BinaryCommandType::ADD_ACCOUNTS;
        // At least the uid and a zero currency count.
        const std::optional<std::int32_t> user_count = read_count(in, 12);
        if (!user_count.has_value()) {
            return std::nullopt;
        }
        decoded.add_accounts.accounts.reserve(static_cast<std::size_t>(*user_count));

        for (std::int32_t u = 0; u < *user_count; ++u) {
            AddAccountsCommand::Account account{};
            const std::optional<std::int64_t> uid = in.read_i64();
            if (!uid.has_value()) {
                return std::nullopt;
            }
            account.uid = *uid;

            const std::optional<std::int32_t> currency_count = read_count(in, 12);
            if (!currency_count.has_value()) {
                return std::nullopt;
            }
            account.balances.reserve(static_cast<std::size_t>(*currency_count));

            for (std::int32_t c = 0; c < *currency_count; ++c) {
                const std::optional<std::int32_t> currency = in.read_i32();
                const std::optional<std::int64_t> balance = in.read_i64();
                if (!currency.has_value() || !balance.has_value()) {
                    return std::nullopt;
                }
                // The whole load is refused: risk would drop the balance yet create the user.
                if (*balance < 0) {
                    return std::nullopt;
                }
                account.balances.emplace_back(*currency, *balance);
            }
            // A duplicate currency is ambiguous.
            std::vector<std::int32_t> currencies;
            currencies.reserve(account.balances.size());
            for (const auto& [currency, balance] : account.balances) {
                currencies.push_back(currency);
            }
            std::ranges::sort(currencies);
            if (std::ranges::adjacent_find(currencies) != currencies.end()) {
                return std::nullopt;
            }
            decoded.add_accounts.accounts.push_back(std::move(account));
        }
        break;
    }

    default:
        return std::nullopt;
    }

    return decoded;
}

} // namespace oeme::core
