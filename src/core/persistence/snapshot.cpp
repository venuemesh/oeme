// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/snapshot.hpp"

#include <algorithm>
#include <optional>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

// Every field goes through `take`, so a truncated file stops at the first missing byte.
template <typename T>
bool take(std::optional<T> value, T& out) noexcept {
    if (!value.has_value()) {
        return false;
    }
    out = *value;
    return true;
}

template <typename E>
bool take_enum(std::optional<std::int8_t> code, E& out) noexcept {
    if (!code.has_value()) {
        return false;
    }
    const std::optional<E> value = from_code<E>(*code);
    if (!value.has_value()) {
        return false;
    }
    out = *value;
    return true;
}

bool take_bps(std::optional<std::int32_t> value, std::int16_t& out) noexcept {
    if (!value.has_value() || *value < 0 || *value > 10'000) {
        return false;
    }
    out = static_cast<std::int16_t>(*value);
    return true;
}

// The count is checked against what is left, so a corrupt length cannot force a huge allocation.
bool read_count(BytesReader& in, std::size_t bytes_per_entry, std::size_t& out) noexcept {
    std::int32_t count = 0;
    if (!take(in.read_i32(), count) || count < 0) {
        return false;
    }
    if (static_cast<std::size_t>(count) * bytes_per_entry > in.remaining()) {
        return false;
    }
    out = static_cast<std::size_t>(count);
    return true;
}

} // namespace

void write_snapshot(BytesWriter& out, const SymbolPositionRecord& position) {
    out.write_i64(position.uid);
    out.write_i32(position.symbol);
    out.write_i32(position.currency);
    out.write_i8(to_code(position.direction));
    out.write_i64(position.open_volume);
    out.write_i64(position.open_price_sum);
    out.write_i64(position.profit);
    out.write_i64(position.pending_sell_size);
    out.write_i64(position.pending_buy_size);
}

bool read_snapshot(BytesReader& in, SymbolPositionRecord& position) {
    return take(in.read_i64(), position.uid) && take(in.read_i32(), position.symbol)
           && take(in.read_i32(), position.currency) && take_enum(in.read_i8(), position.direction)
           && take(in.read_i64(), position.open_volume)
           && take(in.read_i64(), position.open_price_sum) && take(in.read_i64(), position.profit)
           && take(in.read_i64(), position.pending_sell_size)
           && take(in.read_i64(), position.pending_buy_size) && position.validate_internal_state();
}

void write_snapshot(BytesWriter& out, const CoreSymbolSpecification& spec) {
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
    out.write_i32(spec.initial_margin_bps);
    out.write_i32(spec.liquidation_fee_bps);
    out.write_i64(spec.expiry_time);
    out.write_i8(to_code(spec.fee_mode));
}

bool read_snapshot(BytesReader& in,
                   CoreSymbolSpecification& spec,
                   [[maybe_unused]] std::int32_t version) {
    std::int8_t group = 0;
    const bool read =
        take(in.read_i32(), spec.symbol_id) && take_enum(in.read_i8(), spec.type)
        && take(in.read_i32(), spec.base_currency) && take(in.read_i32(), spec.quote_currency)
        && take(in.read_i64(), spec.base_scale_k) && take(in.read_i64(), spec.quote_scale_k)
        && take(in.read_i64(), spec.taker_fee) && take(in.read_i64(), spec.maker_fee)
        && take(in.read_i64(), spec.margin_buy) && take(in.read_i64(), spec.margin_sell)
        && take_bps(in.read_i32(), spec.maintenance_margin_bps)
        && take(in.read_i64(), spec.max_order_size) && take(in.read_i64(), spec.max_order_notional)
        && take(in.read_i64(), spec.min_price) && take(in.read_i64(), spec.max_price)
        && take(in.read_i32(), spec.band_bps) && take(in.read_i32(), spec.max_orders)
        && take(in.read_i64(), spec.price_tick) && take(in.read_i8(), group);
    if (!read || group < 0) {
        return false;
    }
    spec.group = static_cast<std::uint8_t>(group);
    if (!(take_bps(in.read_i32(), spec.initial_margin_bps)
          && take_bps(in.read_i32(), spec.liquidation_fee_bps)
          && take(in.read_i64(), spec.expiry_time))) {
        return false;
    }
    if (!take_enum(in.read_i8(), spec.fee_mode)) {
        return false;
    }
    // The registration checks, so a snapshot is no way around them.
    return spec.is_consistent();
}

void write_snapshot(BytesWriter& out, const Order& order) {
    out.write_i64(order.order_id);
    out.write_i64(order.uid);
    out.write_i8(to_code(order.action));
    out.write_i64(order.price);
    out.write_i64(order.size);
    out.write_i64(order.filled);
    out.write_i64(order.reserve_bid_price);
    out.write_i64(order.timestamp);
    // Post-only in bit 0, the resting order flags above it.
    out.write_i8(static_cast<std::int8_t>((order.post_only ? 1 : 0)
                                          | ((order.flags & order_flags::kResting) << 1)));
    out.write_i8(to_code(order.stp));
}

bool read_snapshot(BytesReader& in, Order& order) {
    std::int8_t instructions = 0;
    const bool read = take(in.read_i64(), order.order_id) && take(in.read_i64(), order.uid)
                      && take_enum(in.read_i8(), order.action) && take(in.read_i64(), order.price)
                      && take(in.read_i64(), order.size) && take(in.read_i64(), order.filled)
                      && take(in.read_i64(), order.reserve_bid_price)
                      && take(in.read_i64(), order.timestamp) && take(in.read_i8(), instructions)
                      && instructions >= 0 && instructions <= (1 | (order_flags::kResting << 1));
    if (!read) {
        return false;
    }
    order.post_only = (instructions & 1) != 0;
    order.flags = static_cast<std::uint8_t>(instructions >> 1);
    return take_enum(in.read_i8(), order.stp)
           // An order that arrives complete would never be removed from the book.
           && order.size > 0 && order.filled >= 0 && order.filled < order.size;
}

namespace {

template <typename ForEach>
bool keys_ascend(const ForEach& for_each) {
    bool ascending = true;
    bool first = true;
    std::int32_t last = 0;
    for_each([&](std::int32_t key, const auto&) {
        ascending = ascending && (first || last < key);
        first = false;
        last = key;
    });
    return ascending;
}

} // namespace

void write_snapshot(BytesWriter& out, const UserProfile& profile) {
    out.write_i64(profile.uid());
    out.write_i8(to_code(profile.status()));
    out.write_i64(profile.adjustments_counter());
    out.write_i8(static_cast<std::int8_t>(profile.account_class()));
    out.write_i64(profile.open_orders());

    // Sorted by key, so the bytes do not depend on the order accounts were opened in.
    out.write_i32(static_cast<std::int32_t>(profile.account_count()));
    if (keys_ascend([&profile](const auto& fn) { profile.for_each_account(fn); })) {
        profile.for_each_account([&out](std::int32_t currency, std::int64_t amount) {
            out.write_i32(currency);
            out.write_i64(amount);
        });
    } else {
        std::vector<std::pair<std::int32_t, std::int64_t>> accounts;
        accounts.reserve(profile.account_count());
        profile.for_each_account([&accounts](std::int32_t currency, std::int64_t amount) {
            accounts.emplace_back(currency, amount);
        });
        std::ranges::sort(accounts);
        for (const auto& [currency, amount] : accounts) {
            out.write_i32(currency);
            out.write_i64(amount);
        }
    }

    out.write_i32(static_cast<std::int32_t>(profile.position_count()));
    if (keys_ascend([&profile](const auto& fn) { profile.for_each_position(fn); })) {
        profile.for_each_position(
            [&out](std::int32_t symbol, const SymbolPositionRecord& position) {
                out.write_i32(symbol);
                write_snapshot(out, position);
            });
    } else {
        std::vector<std::pair<std::int32_t, const SymbolPositionRecord*>> positions;
        positions.reserve(profile.position_count());
        profile.for_each_position(
            [&positions](std::int32_t symbol, const SymbolPositionRecord& position) {
                positions.emplace_back(symbol, &position);
            });
        std::ranges::sort(positions, {},
                          &std::pair<std::int32_t, const SymbolPositionRecord*>::first);
        for (const auto& [symbol, position] : positions) {
            out.write_i32(symbol);
            write_snapshot(out, *position);
        }
    }
}

bool read_snapshot(BytesReader& in, UserProfile& profile) {
    std::int64_t uid = 0;
    UserStatus status = UserStatus::ACTIVE;
    std::int64_t adjustments = 0;
    std::int8_t account_class = 0;
    std::int64_t open_orders = 0;
    if (!take(in.read_i64(), uid) || !take_enum(in.read_i8(), status)
        || !take(in.read_i64(), adjustments) || !take(in.read_i8(), account_class)
        || !take(in.read_i64(), open_orders) || open_orders < 0) {
        return false;
    }

    profile = UserProfile{uid};
    profile.set_status(status);
    profile.set_adjustments_counter(adjustments);
    profile.set_account_class(static_cast<std::uint8_t>(account_class));
    profile.add_open_orders(open_orders);

    std::size_t accounts = 0;
    if (!read_count(in, 12, accounts)) {
        return false;
    }
    for (std::size_t i = 0; i < accounts; ++i) {
        std::int32_t currency = 0;
        std::int64_t amount = 0;
        if (!take(in.read_i32(), currency) || !take(in.read_i64(), amount)) {
            return false;
        }
        profile.set_balance(currency, amount);
    }

    std::size_t positions = 0;
    if (!read_count(in, 4, positions)) {
        return false;
    }
    for (std::size_t i = 0; i < positions; ++i) {
        std::int32_t symbol = 0;
        SymbolPositionRecord record;
        if (!take(in.read_i32(), symbol) || !read_snapshot(in, record)) {
            return false;
        }
        if (record.symbol != symbol || record.uid != uid) {
            return false;
        }
        SymbolPositionRecord& stored = profile.open_position(symbol, record.currency);
        stored = record;
    }

    return profile.validate_internal_state();
}

void write_snapshot(BytesWriter& out, const OrderBook& book) {
    write_snapshot(out, book.symbol_spec());
    // Status first too: a book out of continuous trading may be crossed, so its orders are
    // restored into an auction, which takes them as they stand.
    out.write_i8(to_code(book.status()));

    // Asks then bids, best price first, oldest first; each order is followed by its iceberg slice.
    const std::size_t count_at = out.size();
    out.write_i32(0);
    std::int32_t count = 0;
    book.for_each_resting([&](const Order& order, const IcebergSlice& slice) {
        write_snapshot(out, order);
        out.write_i64(slice.display_size);
        out.write_i64(slice.visible);
        ++count;
    });
    out.patch_i32(count_at, count);

    // Stops oldest first.
    out.write_i64(book.last_trade_price());
    const std::vector<StopOrder> stops = book.stop_orders();
    out.write_i32(static_cast<std::int32_t>(stops.size()));
    for (const StopOrder& stop : stops) {
        out.write_i64(stop.order_id);
        out.write_i64(stop.uid);
        out.write_i8(to_code(stop.action));
        out.write_i8(to_code(stop.type));
        out.write_i64(stop.stop_price);
        out.write_i64(stop.price);
        out.write_i64(stop.size);
        out.write_i64(stop.reserve_bid_price);
        out.write_i64(stop.timestamp);
        out.write_i8(to_code(stop.stp));
        out.write_i8(static_cast<std::int8_t>(stop.flags));
        out.write_i64(stop.trail);
    }

    // Expiries in the order a tick removes them.
    out.write_i64(book.now());
    const std::vector<OrderExpiry> expiries = book.expiries();
    out.write_i32(static_cast<std::int32_t>(expiries.size()));
    for (const OrderExpiry& expiry : expiries) {
        out.write_i64(expiry.order_id);
        out.write_i64(expiry.expire_time);
    }

    // The status last, so the orders above are restored into a book that takes them.
    out.write_i8(to_code(book.status()));
    out.write_i64(book.trade_seq());
    out.write_i64(book.mark_price());

    const AuctionState& auction = book.auction();
    out.write_i32(auction.halt_bps);
    out.write_i64(auction.halt_auction_ns);
    out.write_i64(auction.reference_every_ns);
    out.write_i64(auction.reference_price);
    out.write_i64(auction.reference_time);
    out.write_i64(auction.auction_end);
}

void write_snapshot(BytesWriter& out, const SnapshotHeader& header) {
    out.write_i32(kSnapshotMagic);
    out.write_i32(header.version);
    out.write_i8(static_cast<std::int8_t>(header.module));
    out.write_i32(header.shard_id);
    out.write_i32(header.shard_mask);
}

bool read_snapshot(BytesReader& in, SnapshotHeader& header) {
    std::int32_t magic = 0;
    std::int8_t module = 0;
    if (!take(in.read_i32(), magic) || magic != kSnapshotMagic) {
        return false;
    }
    if (!take(in.read_i32(), header.version) || header.version < kOldestSnapshotFormatVersion
        || header.version > kSnapshotFormatVersion) {
        return false;
    }
    if (!take(in.read_i8(), module) || module < 0 || module > 2) {
        return false;
    }
    header.module = static_cast<SnapshotModule>(module);
    return take(in.read_i32(), header.shard_id) && take(in.read_i32(), header.shard_mask);
}

bool read_snapshot(BytesReader& in, OrderBook& book, std::int32_t version) {
    CoreSymbolSpecification spec;
    if (!read_snapshot(in, spec, version)) {
        return false;
    }
    // Checked, not applied: a book whose scales or fees changed under it would settle wrongly.
    if (spec.state_hash() != book.symbol_spec().state_hash()) {
        return false;
    }
    return read_book_orders(in, book, version);
}

bool read_book_orders(BytesReader& in, OrderBook& book, [[maybe_unused]] std::int32_t version) {
    const CoreSymbolSpecification& spec = book.symbol_spec();

    SymbolStatus early = SymbolStatus::TRADING;
    if (!take_enum(in.read_i8(), early)) {
        return false;
    }
    if (early != SymbolStatus::TRADING) {
        // Restored as an auction rests orders: nothing matches, and a crossed book stays so.
        book.restore_status(SymbolStatus::AUCTION);
    }

    std::size_t count = 0;
    if (!read_count(in, 59 + 16, count)) { // an order's 59 bytes and its slice
        return false;
    }

    for (std::size_t i = 0; i < count; ++i) {
        Order order;
        IcebergSlice slice;
        if (!read_snapshot(in, order) || !take(in.read_i64(), slice.display_size)
            || !take(in.read_i64(), slice.visible)) {
            return false;
        }

        // The ordinary placement path: in the written order nothing can cross unless the stored
        // book was crossed.
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_type = OrderType::GTC;
        cmd.symbol = spec.symbol_id;
        cmd.order_id = order.order_id;
        cmd.uid = order.uid;
        cmd.action = order.action;
        cmd.price = order.price;
        cmd.size = order.remaining();
        cmd.reserve_bid_price = order.reserve_bid_price;
        cmd.timestamp = order.timestamp;
        cmd.post_only = order.post_only;
        cmd.stp = order.stp;
        cmd.order_flags = order.flags;

        book.process(cmd);
        if (cmd.result_code != CommandResultCode::SUCCESS) {
            return false;
        }
        if (cmd.matcher_event != kNoEvent) {
            return false;
        }

        // Insertion carries only the remaining size; restore `filled` so the state hash matches.
        if (order.filled != 0
            && !book.restore_partial_fill(order.order_id, order.size, order.filled)) {
            return false;
        }
        if (slice != IcebergSlice{} && !book.restore_iceberg(order.order_id, slice)) {
            return false;
        }
    }

    // The price before the stops: a stop it has already reached cannot be pending.
    std::int64_t last_trade_price = 0;
    if (!take(in.read_i64(), last_trade_price) || last_trade_price < 0) {
        return false;
    }
    book.restore_last_trade_price(last_trade_price);

    std::size_t stops = 0;
    if (!read_count(in, 59, stops)) { // seven words and three bytes
        return false;
    }
    for (std::size_t i = 0; i < stops; ++i) {
        StopOrder stop;
        if (!take(in.read_i64(), stop.order_id) || !take(in.read_i64(), stop.uid)
            || !take_enum(in.read_i8(), stop.action) || !take_enum(in.read_i8(), stop.type)
            || !take(in.read_i64(), stop.stop_price) || !take(in.read_i64(), stop.price)
            || !take(in.read_i64(), stop.size) || !take(in.read_i64(), stop.reserve_bid_price)
            || !take(in.read_i64(), stop.timestamp) || !take_enum(in.read_i8(), stop.stp)) {
            return false;
        }
        std::int8_t flags = 0;
        if (!take(in.read_i8(), flags) || flags < 0 || !take(in.read_i64(), stop.trail)) {
            return false;
        }
        stop.flags = static_cast<std::uint8_t>(flags);
        if (!book.restore_stop(stop)) {
            return false;
        }
    }

    // The time before the expiries: one already passed is refused, as a tick would have removed it.
    std::int64_t now = 0;
    if (!take(in.read_i64(), now) || now < 0) {
        return false;
    }
    book.restore_now(now);

    std::size_t expiries = 0;
    if (!read_count(in, 16, expiries)) {
        return false;
    }
    for (std::size_t i = 0; i < expiries; ++i) {
        OrderExpiry expiry;
        if (!take(in.read_i64(), expiry.order_id) || !take(in.read_i64(), expiry.expire_time)
            || !book.restore_expiry(expiry)) {
            return false;
        }
    }

    SymbolStatus status = SymbolStatus::TRADING;
    if (!take_enum(in.read_i8(), status)) {
        return false;
    }
    book.restore_status(status);

    std::int64_t trade_seq = 0;
    if (!take(in.read_i64(), trade_seq) || trade_seq < 0) {
        return false;
    }
    book.restore_trade_seq(trade_seq);

    std::int64_t mark = 0;
    if (!take(in.read_i64(), mark) || mark < 0) {
        return false;
    }
    book.restore_mark_price(mark);
    AuctionState auction;
    if (!take(in.read_i32(), auction.halt_bps) || !take(in.read_i64(), auction.halt_auction_ns)
        || !take(in.read_i64(), auction.reference_every_ns)
        || !take(in.read_i64(), auction.reference_price)
        || !take(in.read_i64(), auction.reference_time) || !take(in.read_i64(), auction.auction_end)
        || auction.halt_bps < 0 || auction.halt_bps > 10'000 || auction.halt_auction_ns < 0
        || auction.reference_every_ns < 0 || auction.reference_price < 0) {
        return false;
    }
    book.restore_auction(auction);

    return book.validate_internal_state();
}

} // namespace oeme::core
