// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/matching/matching_engine_router.hpp"

#include "oeme/core/model/arithmetic.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <algorithm>
#include <atomic>
#include <random>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::core {

namespace {

/// An unreadable `random_device` throws rather than allow chosen ids.
std::uint64_t drawn_order_id_hash_key() {
    std::random_device device;
    std::uint64_t key = 0;
    while (key == 0) {
        key = (static_cast<std::uint64_t>(device()) << 32U) ^ static_cast<std::uint64_t>(device());
    }
    return key;
}

MatchingEngineConfig with_order_id_hash_key(MatchingEngineConfig config) {
    if (config.order_id_hash_key == 0) {
        config.order_id_hash_key = drawn_order_id_hash_key();
    }
    return config;
}

} // namespace

MatchingEngineRouter::MatchingEngineRouter(MatcherEventPool& pool,
                                           MatchingEngineConfig config,
                                           ShardSpec shard)
    : pool_{&pool},
      shard_{shard},
      symbols_{shard.shard_mask},
      config_{with_order_id_hash_key(std::move(config))},
      restrictions_{config_.risk_processing_enabled} {}

void BookHandover::give(std::size_t from, std::size_t to, std::int64_t sequence, Node node) {
    Box& box = this->box(from, to);
    while (box.sequence.load(std::memory_order_acquire) != kFree) {
        if (halted_.load(std::memory_order_acquire)) {
            return; // the book goes with the core that is stopping
        }
        std::this_thread::yield();
    }
    box.node = std::move(node);
    box.sequence.store(sequence, std::memory_order_release);
}

BookHandover::Node BookHandover::take(std::size_t from, std::size_t to, std::int64_t sequence) {
    Box& box = this->box(from, to);
    while (box.sequence.load(std::memory_order_acquire) != sequence) {
        if (halted_.load(std::memory_order_acquire)) {
            return {};
        }
        std::this_thread::yield();
    }
    Node node = std::move(box.node);
    box.sequence.store(kFree, std::memory_order_release);
    return node;
}

std::size_t MatchingEngineRouter::expected_resting_orders(std::int32_t symbol_id) const {
    const auto it = config_.expected_resting_orders.find(symbol_id);
    return it == config_.expected_resting_orders.end() ? OrderBook::kExpectedRestingOrders
                                                       : it->second;
}

void MatchingEngineRouter::add_symbol(const CoreSymbolSpecification& spec) {
    if (!owns_symbol(spec.symbol_id)) {
        return;
    }
    const auto [it, inserted] =
        books_.try_emplace(spec.symbol_id, spec, *pool_, expected_resting_orders(spec.symbol_id),
                           config_.order_id_hash_key);
    if (inserted) {
        it->second.set_self_trade_prevention(config_.self_trade_prevention);
        it->second.set_size_increase(config_.size_increase);
        index_book(spec.symbol_id, it->second);
    }
}

OrderBook* MatchingEngineRouter::find_book_in_index(std::int32_t symbol_id) const noexcept {
    if (symbol_id == decltype(index_)::kEmptyKey) {
        const auto it = books_.find(symbol_id);
        return it == books_.end() ? nullptr : const_cast<OrderBook*>(&it->second);
    }
    OrderBook* const* found = index_.find(symbol_id);
    return found == nullptr ? nullptr : *found;
}

void MatchingEngineRouter::index_book(std::int32_t symbol_id, OrderBook& book) {
    if (symbol_id != decltype(index_)::kEmptyKey) {
        static_cast<void>(index_.insert_or_assign(symbol_id, &book));
    }
    const auto at = static_cast<std::uint32_t>(symbol_id);
    if (at < kDenseBooks) {
        if (at >= dense_.size()) {
            dense_.resize(static_cast<std::size_t>(at) + 1, nullptr);
        }
        dense_[at] = &book;
    }
}

void MatchingEngineRouter::unindex_book(std::int32_t symbol_id) {
    static_cast<void>(index_.erase(symbol_id));
    const auto at = static_cast<std::uint32_t>(symbol_id);
    if (at < dense_.size()) {
        dense_[at] = nullptr;
    }
}

void MatchingEngineRouter::process(std::int64_t sequence, CoreCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::DELEVERAGE:
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::SET_SYMBOL_STATUS:
    case OrderCommandType::UNCROSS:
    case OrderCommandType::SET_VOLATILITY_HALT:
    case OrderCommandType::ORDER_BOOK_REQUEST:
        break;

    case OrderCommandType::NOP:
        // Only the leader answers, so the result code has one writer.
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::SUCCESS;
        }
        return;

    case OrderCommandType::RESET:
        reset();
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::SUCCESS;
        }
        return;

    case OrderCommandType::MOVE_SYMBOL:
        move_symbol(sequence, cmd);
        return;

    case OrderCommandType::SUSPEND_USER:
    case OrderCommandType::RESUME_USER:
    case OrderCommandType::SET_ACCOUNT_CLASS:
    case OrderCommandType::SET_ACCOUNT_CLASS_RULES:
        // The result code is R1's and stays.
        restrictions_.apply(cmd);
        return;

    case OrderCommandType::CANCEL_ACCOUNT_ORDERS: {
        // Events carry their symbol so R2 knows what to give back. R1's word is in `size`, which no
        // shard writes: the leader may already have written the code.
        std::atomic_ref result{cmd.result_code};
        if (cmd.size == kNothingOpenSize) {
            if (shard_.is_leader()) {
                result.store(CommandResultCode::SUCCESS, std::memory_order_relaxed);
            }
            return;
        }
        EventChain section;
        for (auto& [symbol, book] : books_) {
            EventChain removed;
            book.cancel_user_orders(cmd.uid, removed);
            for (EventRef ref = removed.head(); ref != kNoEvent; ref = (*pool_)[ref].next) {
                (*pool_)[ref].section = symbol;
            }
            section.splice(*pool_, removed);
        }
        if (section.head() != kNoEvent) {
            attach_section(cmd, *pool_, section);
        }
        if (shard_.is_leader()) {
            result.store(CommandResultCode::SUCCESS, std::memory_order_relaxed);
        }
        return;
    }

    case OrderCommandType::END_OF_DAY: {
        EventChain section;
        for (auto& [symbol, book] : books_) {
            if (cmd.size != 1 && symbol != cmd.symbol) {
                continue;
            }
            EventChain removed;
            book.end_of_day(removed);
            for (EventRef ref = removed.head(); ref != kNoEvent; ref = (*pool_)[ref].next) {
                (*pool_)[ref].section = symbol;
            }
            section.splice(*pool_, removed);
        }
        if (section.head() != kNoEvent) {
            attach_section(cmd, *pool_, section);
        }
        if (shard_.is_leader()) {
            std::atomic_ref{cmd.result_code}.store(CommandResultCode::SUCCESS,
                                                   std::memory_order_relaxed);
        }
        return;
    }

    case OrderCommandType::SET_MARK_PRICE: {
        // No L2 refresh rides along a mark.
        if (cmd.result_code != CommandResultCode::SUCCESS) {
            return;
        }
        if (OrderBook* const marked = find_book(cmd.symbol); marked != nullptr) {
            marked->process(cmd);
        }
        return;
    }

    case OrderCommandType::BINARY_DATA_COMMAND: {
        const bool last = cmd.symbol == -1;
        const FrameWords words{cmd.order_id, cmd.price, cmd.reserve_bid_price, cmd.size, cmd.uid};
        const auto payload = assembler_.accept(cmd.user_cookie(), words, last);

        CommandResultCode code = CommandResultCode::ACCEPTED;
        if (last) {
            code = payload.has_value() ? apply_binary_command(*payload)
                                       : CommandResultCode::BINARY_COMMAND_FAILED;
        }
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        return;
    }

    case OrderCommandType::BINARY_DATA_QUERY: {
        const bool last = cmd.symbol == -1;
        const FrameWords words{cmd.order_id, cmd.price, cmd.reserve_bid_price, cmd.size, cmd.uid};
        const auto payload = query_assembler_.accept(cmd.user_cookie(), words, last);

        CommandResultCode code = CommandResultCode::ACCEPTED;
        if (last) {
            code = answer_query(cmd, payload);
        }
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        return;
    }

    case OrderCommandType::PERSIST_STATE_MATCHING:
        // ACCEPTED, not SUCCESS: only half the pair is done; the halves merge as "first failed".
        cas_result(cmd, persist(cmd.order_id, sequence, cmd.timestamp), CommandResultCode::ACCEPTED,
                   CommandResultCode::STATE_PERSIST_MATCHING_ENGINE_FAILED);
        return;

    default:
        // Not a matching-engine command: its result code belongs to another stage.
        return;
    }

    OrderBook* const found = find_book(cmd.symbol);
    if (found == nullptr) {
        if (owns_symbol(cmd.symbol)) {
            cmd.result_code = CommandResultCode::MATCHING_INVALID_ORDER_BOOK_ID;
        } // else another shard owns this symbol and will answer for it
        return;
    }

    // R1 does not see moves, which can trade, so the order's shard refuses restricted users.
    if (cmd.command == OrderCommandType::MOVE_ORDER) {
        if (const CommandResultCode refused = restrictions_.refusal(cmd.uid);
            refused != CommandResultCode::SUCCESS) [[unlikely]] {
            cmd.result_code = refused;
            return;
        }
    }

    OrderBook& book = *found;
    if (cmd.command == OrderCommandType::DELEVERAGE
        || cmd.command == OrderCommandType::SETTLE_SYMBOL) [[unlikely]] {
        settle_off_book(cmd, book);
        return;
    }
    book.process(cmd);

    // An L2 refresh rides along when the grouping stage asks; a book request carries its own.
    const bool refresh_requested =
        config_.send_l2_for_every_command || (cmd.service_flags() & 1) != 0;
    if (refresh_requested && cmd.command != OrderCommandType::ORDER_BOOK_REQUEST
        && cmd.result_code == CommandResultCode::SUCCESS) {
        cmd.set_market_data(&book.refresh_l2_snapshot(config_.l2_refresh_depth, cmd.l2_buffer()));
    }
}

void MatchingEngineRouter::settle_off_book(CoreCommand& cmd, OrderBook& book) {
    if (cmd.result_code != CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
        return;
    }
    if (cmd.command == OrderCommandType::SETTLE_SYMBOL) {
        // A delisting is for good.
        static_cast<void>(book.cancel_symbol_orders(cmd));
        if (book.status() != SymbolStatus::DELISTED) {
            book.restore_status(SymbolStatus::CLOSED);
        }
        cmd.result_code = CommandResultCode::SUCCESS;
        return;
    }
    // DELEVERAGE: the counterparty's signed size, in `reserve_bid_price`, must oppose the side.
    const std::int64_t against = cmd.reserve_bid_price;
    const std::int64_t opposing = cmd.action == OrderAction::ASK ? -against : against;
    const std::int64_t size = std::min(cmd.size, opposing);
    if (size <= 0) {
        cmd.result_code = CommandResultCode::RISK_NO_COUNTERPARTY;
        return;
    }
    // Off the book: no order id or trade number, as it is not a market trade.
    EventChain chain;
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& trade = (*pool_)[ref];
    trade = MatcherTradeEvent{};
    trade.event_type = MatcherEventType::TRADE;
    trade.size = size;
    trade.price = cmd.price;
    trade.matched_order_uid = cmd.order_id;
    trade.active_order_completed = size == cmd.size;
    chain.prepend(*pool_, ref);
    cmd.matcher_event = chain.head();
    cmd.result_code = CommandResultCode::SUCCESS;
}

namespace {

[[nodiscard]] bool reaches_a_book(OrderCommandType type) noexcept {
    switch (type) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
        return true;
    default:
        return false;
    }
}

} // namespace

bool MatchingEngineRouter::prefetch_far(const CoreCommand& cmd) const noexcept {
    if (!reaches_a_book(cmd.command)) {
        return false;
    }
    const OrderBook* found = find_book(cmd.symbol);
    if (found == nullptr) {
        return false;
    }
    found->prefetch_header();
    return true;
}

bool MatchingEngineRouter::prefetch_near(const CoreCommand& cmd) const noexcept {
    if (!reaches_a_book(cmd.command)) {
        return false;
    }
    const OrderBook* found = find_book(cmd.symbol);
    if (found == nullptr) {
        return false;
    }
    static_cast<void>(found->prefetch_for(cmd));
    return true;
}

bool MatchingEngineRouter::prefetch_close(const CoreCommand& cmd) const noexcept {
    if (!reaches_a_book(cmd.command)) {
        return false;
    }
    const OrderBook* found = find_book(cmd.symbol);
    if (found == nullptr) {
        return false;
    }
    static_cast<void>(found->prefetch_order(cmd));
    return true;
}

bool MatchingEngineRouter::prefetch_closest(const CoreCommand& cmd) const noexcept {
    if (!reaches_a_book(cmd.command)) {
        return false;
    }
    const OrderBook* found = find_book(cmd.symbol);
    if (found == nullptr) {
        return false;
    }
    static_cast<void>(found->prefetch_links(cmd));
    return true;
}

OrderBook* MatchingEngineRouter::book(std::int32_t symbol_id) noexcept {
    return find_book(symbol_id);
}

const OrderBook* MatchingEngineRouter::book(std::int32_t symbol_id) const noexcept {
    return find_book(symbol_id);
}

CommandResultCode MatchingEngineRouter::apply_binary_command(std::span<const std::byte> payload) {
    const std::optional<DecodedBinaryCommand> decoded = decode_binary_command(payload);
    if (!decoded.has_value()) {
        return CommandResultCode::BINARY_COMMAND_FAILED;
    }
    if (decoded->type != BinaryCommandType::ADD_SYMBOLS) {
        return CommandResultCode::SUCCESS; // ADD_ACCOUNTS is the risk engine's
    }

    for (const CoreSymbolSpecification& spec : decoded->add_symbols.symbols) {
        if (spec.type == SymbolType::OPTION) {
            continue;
        }
        if (spec.is_futures() && !config_.margin_trading_enabled) {
            // In step with the risk engine, so no book exists for a symbol it has not registered.
            continue;
        }
        if (!spec.is_consistent()) {
            continue;
        }
        add_symbol(spec);
    }
    return CommandResultCode::SUCCESS;
}

bool MatchingEngineRouter::persist(std::int64_t snapshot_id,
                                   std::int64_t sequence,
                                   std::int64_t timestamp) {
    if (snapshots_ == nullptr) {
        return false;
    }
    // Into memory only: the thread that asked for the snapshot stores it.
    return snapshots_->capture(snapshot_id, sequence, timestamp, SnapshotModule::MATCHING_ENGINE,
                               shard_.shard_id,
                               [this](BytesWriter& body) { write_snapshot(body); });
}

CommandResultCode MatchingEngineRouter::answer_query(
    CoreCommand& cmd,
    const std::optional<std::vector<std::byte>>& payload) {
    if (!payload.has_value()) {
        return CommandResultCode::BINARY_COMMAND_FAILED;
    }

    const std::optional<ReportQuery> query = decode_report_query(*payload);
    if (!query.has_value()) {
        return CommandResultCode::REPORT_QUERY_UNKNOWN_TYPE;
    }

    if (const std::optional<std::vector<std::byte>> partial = process_report(*query)) {
        // Spliced on with a compare-and-swap: every other shard is attaching its section too.
        EventChain section;
        append_binary_events(*pool_, section, kMatchingSectionBase + shard_.shard_id, *partial);
        attach_section(cmd, *pool_, section);
    }
    return CommandResultCode::SUCCESS;
}

std::optional<std::vector<std::byte>> MatchingEngineRouter::process_report(
    const ReportQuery& query) const {
    switch (query.type) {
    case ReportType::STATE_HASH: {
        StateHashReport report;
        report.hashes[{kMatchingSectionBase + shard_.shard_id, 0}] = state_hash();
        return serialize(report);
    }

    case ReportType::SINGLE_USER_REPORT: {
        SingleUserReport report;
        report.uid = query.uid;
        // `found` stays false: only the risk engine knows whether the user exists.
        for (const auto& [symbol_id, book] : books_) {
            std::vector<Order> orders = book.find_user_orders(query.uid);
            // A pending stop is the user's working order too, unfilled.
            for (const StopOrder& stop : book.stop_orders()) {
                if (stop.uid == query.uid) {
                    orders.push_back(stop.as_order());
                }
            }
            if (!orders.empty()) {
                report.orders[symbol_id] = std::move(orders);
            }
        }
        return serialize(report);
    }

    case ReportType::TOTAL_CURRENCY_BALANCE: {
        TotalCurrencyBalanceReport report;
        for (const auto& [symbol_id, book] : books_) {
            const CoreSymbolSpecification& spec = book.symbol_spec();
            if (!spec.is_spot()) {
                continue;
            }
            for (const Order& order : book.ask_orders()) {
                report.orders_balances[spec.base_currency] += order.remaining() * spec.base_scale_k;
            }
            // Each lot's fee as it was held: at the reserve price.
            for (const Order& order : book.bid_orders()) {
                report.orders_balances[spec.quote_currency] +=
                    amount_bid_taker_fee(order.remaining(), order.reserve_bid_price, spec);
            }
            // A pending stop holds what it will hold once it rests.
            for (const StopOrder& stop : book.stop_orders()) {
                if (stop.action == OrderAction::ASK) {
                    report.orders_balances[spec.base_currency] += stop.size * spec.base_scale_k;
                } else {
                    report.orders_balances[spec.quote_currency] +=
                        amount_bid_taker_fee(stop.size, stop.reserve_bid_price, spec);
                }
            }
        }
        return serialize(report);
    }

    case ReportType::FUTURES_RISK:
        return std::nullopt;
    }
    return std::nullopt;
}

void MatchingEngineRouter::reset() {
    index_.clear();
    dense_.clear();
    books_.clear();
    symbols_.clear();
    assembler_.reset();
    query_assembler_.reset();
    routed_ = 0;
    restrictions_.clear();
}

void MatchingEngineRouter::move_symbol(std::int64_t sequence, CoreCommand& cmd) {
    const CommandResultCode verdict =
        SymbolShards::check_move(cmd.symbol, cmd.size, shard_.shard_mask);
    if (verdict != CommandResultCode::SUCCESS) {
        if (shard_.is_leader()) {
            cmd.result_code = verdict;
        }
        return;
    }
    const std::int32_t symbol = cmd.symbol;
    const auto to = static_cast<std::int32_t>(cmd.size);
    const std::int32_t from = symbols_.owner(symbol);
    symbols_.assign(symbol, to);

    if (from != to && handover_ != nullptr) {
        if (shard_.shard_id == from) {
            BookHandover::Node node = books_.extract(symbol);
            if (!node.empty()) {
                unindex_book(symbol);
            }
            handover_->give(static_cast<std::size_t>(from), static_cast<std::size_t>(to), sequence,
                            std::move(node));
        } else if (shard_.shard_id == to) {
            BookHandover::Node node = handover_->take(static_cast<std::size_t>(from),
                                                      static_cast<std::size_t>(to), sequence);
            if (!node.empty()) {
                node.mapped().rebind_pool(*pool_);
                // This shard's reader has not seen the book before and counts from its arrival.
                node.mapped().restart_commands();
                const auto placed = books_.insert(std::move(node));
                index_book(symbol, placed.position->second);
            }
        }
    }
    if (shard_.shard_id == to) {
        cmd.result_code = CommandResultCode::SUCCESS;
    }
}

StateHash MatchingEngineRouter::state_hash() const {
    UnorderedHash hasher;
    for (const auto& [symbol_id, book] : books_) {
        hasher.entry(symbol_id, book.state_hash());
    }
    // `routed_` is left out: it is stream position, not state.
    return OrderedHash{}.add(hasher.finish()).add(assembler_.state_hash()).finish();
}

bool MatchingEngineRouter::validate_internal_state() const {
    for (const auto& [symbol_id, book] : books_) {
        if (book.symbol_spec().symbol_id != symbol_id) {
            return false;
        }
        if (!book.validate_internal_state()) {
            return false;
        }
    }
    return true;
}

void MatchingEngineRouter::write_snapshot(BytesWriter& out) const {
    oeme::core::write_snapshot(out, SnapshotHeader{.module = SnapshotModule::MATCHING_ENGINE,
                                                   .shard_id = shard_.shard_id,
                                                   .shard_mask = shard_.shard_mask});
    assembler_.write_snapshot(out);
    out.write_i64(routed_);

    // Moved symbols go before the books, as the reader needs them to check ownership.
    out.write_i32(static_cast<std::int32_t>(symbols_.moved_count()));
    std::vector<std::pair<std::int32_t, std::int32_t>> moved;
    symbols_.for_each_moved(
        [&moved](std::int32_t symbol, std::int32_t shard) { moved.emplace_back(symbol, shard); });
    std::ranges::sort(moved);
    for (const auto& [symbol, shard] : moved) {
        out.write_i32(symbol);
        out.write_i32(shard);
    }

    out.write_i32(static_cast<std::int32_t>(books_.size()));
    for (const auto& [symbol_id, book] : books_) {
        oeme::core::write_snapshot(out, book);
    }
}

bool MatchingEngineRouter::read_snapshot(BytesReader& in) {
    SnapshotHeader header;
    if (!oeme::core::read_snapshot(in, header)) {
        return false;
    }
    if (header.module != SnapshotModule::MATCHING_ENGINE || header.shard_id != shard_.shard_id
        || header.shard_mask != shard_.shard_mask) {
        return false;
    }
    const std::optional<std::int64_t> routed =
        assembler_.read_snapshot(in) ? in.read_i64() : std::nullopt;
    if (!routed.has_value() || *routed < 0) {
        return false;
    }
    routed_ = *routed;

    index_.clear();
    dense_.clear();
    books_.clear();
    symbols_.clear();
    const std::optional<std::int32_t> moved = in.read_i32();
    if (!moved.has_value() || *moved < 0
        || static_cast<std::size_t>(*moved) * 8U > in.remaining()) {
        return false;
    }
    for (std::int32_t i = 0; i < *moved; ++i) {
        const std::optional<std::int32_t> symbol = in.read_i32();
        const std::optional<std::int32_t> shard = in.read_i32();
        if (!symbol.has_value() || !shard.has_value()
            || SymbolShards::check_move(*symbol, *shard, shard_.shard_mask)
                   != CommandResultCode::SUCCESS) {
            return false;
        }
        symbols_.assign(*symbol, *shard);
    }

    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 49U > in.remaining()) {
        return false;
    }

    for (std::int32_t i = 0; i < *count; ++i) {
        CoreSymbolSpecification spec;
        if (!oeme::core::read_snapshot(in, spec, header.version) || !owns_symbol(spec.symbol_id)) {
            return false;
        }
        const auto [it, inserted] =
            books_.try_emplace(spec.symbol_id, spec, *pool_,
                               expected_resting_orders(spec.symbol_id), config_.order_id_hash_key);
        if (!inserted || !read_book_orders(in, it->second, header.version)) {
            return false;
        }
        it->second.set_self_trade_prevention(config_.self_trade_prevention);
        it->second.set_size_increase(config_.size_increase);
        index_book(spec.symbol_id, it->second);
    }
    return true;
}

} // namespace oeme::core
