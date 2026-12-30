// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/marketdata/market_data_engine.hpp"

#include "oeme/core/model/order_validation.hpp"

#include <algorithm>
#include <iterator>
#include <utility>

namespace oeme::core {

MarketDataEngine::MarketDataEngine(Sink sink) : sink_{std::move(sink)} {}

void MarketDataEngine::add_symbol(const CoreSymbolSpecification& spec) {
    books_[spec.symbol_id].spec = spec;
}

MarketDataEngine::Book* MarketDataEngine::find(std::int32_t symbol) {
    const auto it = books_.find(symbol);
    return it == books_.end() ? nullptr : &it->second;
}

const MarketDataEngine::Book* MarketDataEngine::find(std::int32_t symbol) const {
    const auto it = books_.find(symbol);
    return it == books_.end() ? nullptr : &it->second;
}

void MarketDataEngine::on_result(const OrderCommand& cmd, const EventPoolView& events) {
    if (cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS
        || cmd.command == OrderCommandType::END_OF_DAY) {
        // Spans every book; each event names its symbol in `section`.
        std::vector<std::int32_t> begun;
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = events[ref].next) {
            const MatcherTradeEvent& event = events[ref];
            Book* book = find(event.section);
            if (book == nullptr) {
                continue;
            }
            if (std::ranges::find(begun, event.section) == begun.end()) {
                begin(*book);
                begun.push_back(event.section);
            }
            remove_any(*book, event.section, event.matched_order_id);
        }
        for (const std::int32_t symbol : begun) {
            finish(*find(symbol), symbol);
        }
        return;
    }

    if (cmd.command == OrderCommandType::RESET) {
        if (cmd.result_code == CommandResultCode::SUCCESS) {
            books_.clear();
        }
        return;
    }

    Book* found = find(cmd.symbol);
    if (found == nullptr) {
        return;
    }
    Book& book = *found;
    const std::int32_t symbol = cmd.symbol;
    begin(book);
    const bool applied = cmd.result_code == CommandResultCode::SUCCESS;

    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        if (applied) {
            const bool iceberg = cmd.display_size > 0 && cmd.display_size < cmd.size;
            walk(book, symbol, cmd, events,
                 Taker{.kind = Taker::Kind::PLACE,
                       .order_id = cmd.order_id,
                       .side = cmd.action,
                       .type = cmd.order_type,
                       .price = cmd.price,
                       .size = cmd.size,
                       .display = iceberg ? cmd.display_size : 0});
        }
        break;

    case OrderCommandType::MOVE_ORDER:
        if (applied) {
            if (const auto stop = book.stops.find(cmd.order_id); stop != book.stops.end()) {
                stop->second.price = cmd.price;
                walk(book, symbol, cmd, events, Taker{});
            } else if (const Node* order = node_of(book, cmd.order_id); order != nullptr) {
                move(book, symbol, cmd, events, order->remaining);
            }
        }
        break;

    case OrderCommandType::CANCEL_ORDER:
        if (applied) {
            remove_any(book, symbol, cmd.order_id);
        }
        break;

    case OrderCommandType::REDUCE_ORDER:
        if (applied && cmd.matcher_event != kNoEvent) {
            const MatcherTradeEvent& reduced = events[cmd.matcher_event];
            if (const auto stop = book.stops.find(cmd.order_id); stop != book.stops.end()) {
                if (reduced.active_order_completed) {
                    book.stops.erase(stop);
                } else {
                    stop->second.size -= reduced.size;
                }
            } else if (Node* order = node_of(book, cmd.order_id); order != nullptr) {
                if (reduced.active_order_completed) {
                    remove(book, symbol, cmd.order_id);
                } else {
                    Node& resting = *order;
                    const std::int64_t shown = resting.shown();
                    resting.remaining -= reduced.size;
                    resting.visible = std::min(resting.visible, resting.remaining);
                    book_reshow(book, symbol, cmd.order_id, shown);
                }
            }
        }
        break;

    case OrderCommandType::INCREASE_ORDER:
        if (applied) {
            if (const auto stop = book.stops.find(cmd.order_id); stop != book.stops.end()) {
                stop->second.size += cmd.size;
            } else if (const Node* order = node_of(book, cmd.order_id); order != nullptr) {
                const Node was = *order;
                remove(book, symbol, cmd.order_id);
                add(book, symbol, cmd.order_id, was.side, was.price, was.remaining + cmd.size,
                    was.display);
            }
        }
        break;

    case OrderCommandType::REPLACE_ORDER:
        if (applied) {
            const std::int64_t change = cmd.size;
            if (const auto stop = book.stops.find(cmd.order_id); stop != book.stops.end()) {
                stop->second.size += change;
                stop->second.price = cmd.price;
            } else if (Node* order = node_of(book, cmd.order_id); order != nullptr) {
                Node& resting = *order;
                if (cmd.price == resting.price && change == 0) {
                    // Nothing changes.
                } else if (cmd.price == resting.price && change < 0) {
                    const std::int64_t shown = resting.shown();
                    resting.remaining += change;
                    resting.visible = std::min(resting.visible, resting.remaining);
                    book_reshow(book, symbol, cmd.order_id, shown);
                } else if (cmd.price == resting.price) {
                    const Node was = resting;
                    remove(book, symbol, cmd.order_id);
                    add(book, symbol, cmd.order_id, was.side, was.price, was.remaining + change,
                        was.display);
                } else {
                    move(book, symbol, cmd, events, resting.remaining + change);
                    break;
                }
            }
            walk(book, symbol, cmd, events, Taker{});
        }
        break;

    case OrderCommandType::SET_SYMBOL_STATUS:
        if (applied && cmd.size >= INT8_MIN && cmd.size <= INT8_MAX) {
            const std::optional<SymbolStatus> status =
                from_code<SymbolStatus>(static_cast<std::int8_t>(cmd.size));
            if (status.has_value()) {
                set_status(book, symbol, *status);
            }
            // Back in continuous trading, a stop the auction price reached goes off.
            walk(book, symbol, cmd, events, Taker{});
        }
        break;

    case OrderCommandType::UNCROSS:
        if (applied) {
            walk(book, symbol, cmd, events, Taker{});
        }
        break;

    case OrderCommandType::LIQUIDATE:
        // Its orders go first, then it trades; nothing rests.
        walk(book, symbol, cmd, events,
             Taker{.kind = Taker::Kind::NONE, .order_id = cmd.order_id, .side = cmd.action});
        break;

    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::SET_MARK_PRICE: // mark stops released
        walk(book, symbol, cmd, events, Taker{});
        break;

    case OrderCommandType::SETTLE_SYMBOL:
        // A delisted book stays delisted.
        if (applied) {
            walk(book, symbol, cmd, events, Taker{});
            if (book.status != SymbolStatus::CLOSED && book.status != SymbolStatus::DELISTED) {
                book.status = SymbolStatus::CLOSED;
                emit(book, symbol,
                     MarketDataMessage{.size =
                                           static_cast<std::int64_t>(to_code(SymbolStatus::CLOSED)),
                                       .type = MarketDataType::STATUS});
            }
        }
        break;

    default:
        break;
    }

    finish(book, symbol);
}

void MarketDataEngine::seed(const CoreSymbolSpecification& spec,
                            std::span<const SeedOrder> orders,
                            std::span<const SeedStop> stops,
                            SymbolStatus status,
                            std::int64_t last_trade_price) {
    books_.erase(spec.symbol_id);
    add_symbol(spec);
    Book& book = *find(spec.symbol_id);
    for (const SeedOrder& order : orders) {
        const auto at = static_cast<std::uint32_t>(book.nodes.size());
        book.nodes.push_back(Node{.order_id = order.order_id,
                                  .price = order.price,
                                  .remaining = order.remaining,
                                  .display = order.display,
                                  .visible = order.display > 0 ? order.visible : 0,
                                  .level = &level(book, order.side, order.price),
                                  .prev = kNil,
                                  .next = kNil,
                                  .side = order.side});
        link_back(book, at);
        book.index.insert(order.order_id, at);
    }
    for (const SeedStop& stop : stops) {
        book.stops[stop.order_id] =
            Pending{.price = stop.price, .size = stop.size, .side = stop.side, .type = stop.type};
    }
    book.status = status;
    book.last_trade_price = last_trade_price;
}

void MarketDataEngine::move(Book& book,
                            std::int32_t symbol,
                            const OrderCommand& cmd,
                            const EventPoolView& events,
                            std::int64_t new_remaining) {
    const Node was = *node_of(book, cmd.order_id);
    remove(book, symbol, cmd.order_id);
    walk(book, symbol, cmd, events,
         Taker{.kind = Taker::Kind::MOVE,
               .order_id = cmd.order_id,
               .side = was.side,
               .type = OrderType::GTC,
               .price = cmd.price,
               .size = new_remaining,
               .display = was.display});
}

void MarketDataEngine::walk(Book& book,
                            std::int32_t symbol,
                            const OrderCommand& cmd,
                            const EventPoolView& events,
                            Taker first) {
    Taker taker = first;
    for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = events[ref].next) {
        const MatcherTradeEvent& event = events[ref];
        switch (event.event_type) {
        case MatcherEventType::TRADE:
            // The trade is published before its effect on the maker.
            taker.traded += event.size;
            book.last_trade_price = event.price;
            emit(book, symbol,
                 MarketDataMessage{.order_id = event.matched_order_id,
                                   .price = event.price,
                                   .size = event.size,
                                   .trade_id = event.trade_id,
                                   .taker_order_id = taker.order_id,
                                   .type = MarketDataType::TRADE,
                                   .side = taker.side});
            if (taker.kind == Taker::Kind::UNCROSS) [[unlikely]] {
                execute_in_place(book, symbol, event.matched_order_id, event.size);
            } else {
                execute(book, symbol, event.matched_order_id, event.size);
            }
            break;
        case MatcherEventType::REJECT:
            taker.rejected = true;
            taker.self_traded = taker.self_traded || event.reason == RejectReason::SELF_TRADE;
            break;
        case MatcherEventType::SELF_TRADE_CANCEL:
        case MatcherEventType::MASS_CANCEL_ASK:
        case MatcherEventType::MASS_CANCEL_BID:
        case MatcherEventType::EXPIRED_ASK:
        case MatcherEventType::EXPIRED_BID:
            remove_any(book, symbol, event.matched_order_id);
            break;
        case MatcherEventType::STOP_ACTIVATED_ASK:
        case MatcherEventType::STOP_ACTIVATED_BID: {
            // Its limit is clamped to the band at the current price.
            settle(book, symbol, taker);
            const OrderAction side = event.event_type == MatcherEventType::STOP_ACTIVATED_ASK
                                         ? OrderAction::ASK
                                         : OrderAction::BID;
            OrderType type = OrderType::STOP_MARKET;
            if (const auto stop = book.stops.find(event.matched_order_id);
                stop != book.stops.end()) {
                type = stop->second.type;
                book.stops.erase(stop);
            }
            taker = Taker{.kind = Taker::Kind::STOP,
                          .order_id = event.matched_order_id,
                          .side = side,
                          .type = type,
                          .price = dynamic_band(book.spec.band_bps, book.last_trade_price,
                                                book.spec.price_tick)
                                       .clamp(side, event.price),
                          .size = event.size};
            break;
        }
        case MatcherEventType::UNCROSS_ASK:
        case MatcherEventType::UNCROSS_BID:
            settle(book, symbol, taker);
            taker = Taker{.kind = Taker::Kind::UNCROSS,
                          .order_id = event.matched_order_id,
                          .side = marker_side(event.event_type),
                          .price = event.price,
                          .size = event.size};
            break;
        case MatcherEventType::STATUS_CHANGED:
            // The previous taker rests or is filled first.
            settle(book, symbol, taker);
            taker = Taker{};
            if (event.size >= INT8_MIN && event.size <= INT8_MAX) {
                if (const std::optional<SymbolStatus> status =
                        from_code<SymbolStatus>(static_cast<std::int8_t>(event.size))) {
                    set_status(book, symbol, *status);
                }
            }
            break;
        case MatcherEventType::REDUCE: // handled by the command's own case
        case MatcherEventType::BINARY_EVENT:
            break;
        }
    }
    settle(book, symbol, taker);
}

void MarketDataEngine::set_status(Book& book, std::int32_t symbol, SymbolStatus status) {
    if (status == book.status) {
        return;
    }
    book.status = status;
    emit(book, symbol,
         MarketDataMessage{.size = static_cast<std::int64_t>(to_code(status)),
                           .type = MarketDataType::STATUS});
}

void MarketDataEngine::settle(Book& book, std::int32_t symbol, const Taker& taker) {
    const std::int64_t left = taker.size - taker.traded;
    switch (taker.kind) {
    case Taker::Kind::PLACE:
        if (taker.type == OrderType::GTC && !taker.rejected && left > 0) {
            add(book, symbol, taker.order_id, taker.side, taker.price, left, taker.display);
        } else if (is_stop(taker.type) && !taker.rejected) {
            book.stops[taker.order_id] = Pending{
                .price = taker.price, .size = taker.size, .side = taker.side, .type = taker.type};
        }
        break;
    case Taker::Kind::MOVE:
        if (!taker.self_traded && left > 0) {
            add(book, symbol, taker.order_id, taker.side, taker.price, left, taker.display);
        }
        break;
    case Taker::Kind::STOP:
        // A stop-market's remainder is always rejected, so no type test is needed.
        if (!taker.rejected && left > 0) {
            add(book, symbol, taker.order_id, taker.side, taker.price, left, 0);
        }
        break;
    case Taker::Kind::UNCROSS:
        execute_in_place(book, symbol, taker.order_id, taker.traded);
        break;
    case Taker::Kind::NONE:
        break;
    }
}

void MarketDataEngine::begin(Book& book) {
    book.touched.clear();
    book.top_before = top_of(book);
}

void MarketDataEngine::finish(Book& book, std::int32_t symbol) {
    for (const Touched& touched : book.touched) {
        emit(book, symbol,
             MarketDataMessage{.price = touched.price,
                               .size = touched.level == nullptr ? 0 : touched.level->volume,
                               .orders = touched.level == nullptr ? 0 : touched.level->count,
                               .type = MarketDataType::LEVEL,
                               .side = touched.side});
    }
    const TopOfBook now = top_of(book);
    if (now != book.top_before) {
        emit(book, symbol,
             MarketDataMessage{.price = now.bid_price,
                               .size = now.bid_size,
                               .ask_price = now.ask_price,
                               .ask_size = now.ask_size,
                               .type = MarketDataType::TOP});
    }
    book.touched.clear();
}

void MarketDataEngine::emit(Book& book, std::int32_t symbol, MarketDataMessage message) {
    message.seq = ++book.seq;
    message.symbol = symbol;
    if (sink_) {
        sink_(message);
    }
}

void MarketDataEngine::touch(Book& book, OrderAction side, std::int64_t price, Level* level) {
    for (Touched& touched : book.touched) {
        if (touched.side == side && touched.price == price) {
            touched.level = level;
            return;
        }
    }
    book.touched.push_back(Touched{.side = side, .price = price, .level = level});
}

MarketDataEngine::Level& MarketDataEngine::level(Book& book, OrderAction side, std::int64_t price) {
    return side == OrderAction::ASK ? book.asks[price] : book.bids[price];
}

void MarketDataEngine::drop_level_if_empty(Book& book,
                                           OrderAction side,
                                           std::int64_t price,
                                           const Level* level) {
    if (level->count != 0) {
        return;
    }
    if (side == OrderAction::ASK) {
        book.asks.erase(price);
    } else {
        book.bids.erase(price);
    }
    for (Touched& touched : book.touched) {
        if (touched.side == side && touched.price == price) {
            touched.level = nullptr;
        }
    }
}

MarketDataEngine::Node* MarketDataEngine::node_of(Book& book, std::int64_t order_id) noexcept {
    const std::uint32_t at = book.index.find(order_id);
    return at == kNil ? nullptr : &book.nodes[at];
}

void MarketDataEngine::link_back(Book& book, std::uint32_t at) {
    Node& node = book.nodes[at];
    Level& level = *node.level;
    node.prev = level.tail;
    node.next = kNil;
    if (level.tail == kNil) {
        level.head = at;
    } else {
        book.nodes[level.tail].next = at;
    }
    level.tail = at;
    ++level.count;
    level.volume += node.shown();
}

void MarketDataEngine::unlink(Book& book, std::uint32_t at) {
    Node& node = book.nodes[at];
    Level& level = *node.level;
    if (node.prev == kNil) {
        level.head = node.next;
    } else {
        book.nodes[node.prev].next = node.next;
    }
    if (node.next == kNil) {
        level.tail = node.prev;
    } else {
        book.nodes[node.next].prev = node.prev;
    }
    --level.count;
    level.volume -= node.shown();
}

TopOfBook MarketDataEngine::top_of(const Book& book) {
    TopOfBook top;
    if (!book.bids.empty()) {
        top.bid_price = book.bids.begin()->first;
        top.bid_size = book.bids.begin()->second.volume;
    }
    if (!book.asks.empty()) {
        top.ask_price = book.asks.begin()->first;
        top.ask_size = book.asks.begin()->second.volume;
    }
    return top;
}

void MarketDataEngine::add(Book& book,
                           std::int32_t symbol,
                           std::int64_t order_id,
                           OrderAction side,
                           std::int64_t price,
                           std::int64_t remaining,
                           std::int64_t display) {
    std::uint32_t at = kNil;
    if (book.free.empty()) {
        at = static_cast<std::uint32_t>(book.nodes.size());
        book.nodes.emplace_back();
    } else {
        at = book.free.back();
        book.free.pop_back();
    }
    Node& node = book.nodes[at];
    node = Node{.order_id = order_id,
                .price = price,
                .remaining = remaining,
                .display = display,
                .visible = display > 0 ? std::min(display, remaining) : 0,
                .level = &level(book, side, price),
                .prev = kNil,
                .next = kNil,
                .side = side};
    link_back(book, at);
    book.index.insert(order_id, at);
    emit(book, symbol,
         MarketDataMessage{.order_id = order_id,
                           .price = price,
                           .size = node.shown(),
                           .type = MarketDataType::ORDER_ADDED,
                           .side = side});
    touch(book, side, price, node.level);
}

void MarketDataEngine::remove(Book& book, std::int32_t symbol, std::int64_t order_id) {
    const std::uint32_t at = book.index.find(order_id);
    if (at == kNil) {
        return;
    }
    unlink(book, at);
    book.index.erase(order_id);
    book.free.push_back(at);
    const Node& node = book.nodes[at];
    emit(book, symbol,
         MarketDataMessage{.order_id = order_id,
                           .price = node.price,
                           .type = MarketDataType::ORDER_DELETED,
                           .side = node.side});
    touch(book, node.side, node.price, node.level);
    drop_level_if_empty(book, node.side, node.price, node.level);
}

void MarketDataEngine::book_reshow(Book& book,
                                   std::int32_t symbol,
                                   std::int64_t order_id,
                                   std::int64_t was_shown) {
    Node& node = *node_of(book, order_id);
    if (node.shown() == was_shown) {
        return; // only the hidden part changed
    }
    node.level->volume += node.shown() - was_shown;
    emit(book, symbol,
         MarketDataMessage{.order_id = order_id,
                           .price = node.price,
                           .size = node.shown(),
                           .type = MarketDataType::ORDER_CHANGED,
                           .side = node.side});
    touch(book, node.side, node.price, node.level);
}

void MarketDataEngine::execute_in_place(Book& book,
                                        std::int32_t symbol,
                                        std::int64_t order_id,
                                        std::int64_t size) {
    const std::uint32_t at = book.index.find(order_id);
    if (at == kNil || size <= 0) {
        return;
    }
    Node& node = book.nodes[at];
    if (size >= node.remaining) {
        remove(book, symbol, order_id);
        return;
    }
    const std::int64_t shown_before = node.shown();
    node.remaining -= size;
    if (node.display > 0) {
        node.visible =
            node.visible > size ? node.visible - size : std::min(node.display, node.remaining);
    }
    node.level->volume += node.shown() - shown_before;
    emit(book, symbol,
         MarketDataMessage{.order_id = order_id,
                           .price = node.price,
                           .size = node.shown(),
                           .type = MarketDataType::ORDER_CHANGED,
                           .side = node.side});
    touch(book, node.side, node.price, node.level);
}

void MarketDataEngine::execute(Book& book,
                               std::int32_t symbol,
                               std::int64_t order_id,
                               std::int64_t size) {
    const std::uint32_t at = book.index.find(order_id);
    if (at == kNil) {
        return;
    }
    Node& node = book.nodes[at];
    // A taker only takes what the maker shows.
    node.level->volume -= size;
    node.remaining -= size;
    if (node.display > 0) {
        node.visible -= size;
    }
    if (node.remaining == 0) {
        remove(book, symbol, order_id);
        return;
    }
    if (node.display > 0 && node.visible == 0) {
        // To the back with a fresh slice, published as a delete and an add.
        unlink(book, at);
        node.visible = std::min(node.display, node.remaining);
        link_back(book, at);
        emit(book, symbol,
             MarketDataMessage{.order_id = order_id,
                               .price = node.price,
                               .type = MarketDataType::ORDER_DELETED,
                               .side = node.side});
        emit(book, symbol,
             MarketDataMessage{.order_id = order_id,
                               .price = node.price,
                               .size = node.visible,
                               .type = MarketDataType::ORDER_ADDED,
                               .side = node.side});
        touch(book, node.side, node.price, node.level);
        return;
    }
    emit(book, symbol,
         MarketDataMessage{.order_id = order_id,
                           .price = node.price,
                           .size = node.shown(),
                           .type = MarketDataType::ORDER_CHANGED,
                           .side = node.side});
    touch(book, node.side, node.price, node.level);
}

void MarketDataEngine::remove_any(Book& book, std::int32_t symbol, std::int64_t order_id) {
    if (book.index.find(order_id) != kNil) {
        remove(book, symbol, order_id);
    } else {
        book.stops.erase(order_id);
    }
}

std::int64_t MarketDataEngine::sequence(std::int32_t symbol) const {
    const Book* book = find(symbol);
    return book == nullptr ? 0 : book->seq;
}

SymbolStatus MarketDataEngine::status(std::int32_t symbol) const {
    const Book* book = find(symbol);
    return book == nullptr ? SymbolStatus::TRADING : book->status;
}

TopOfBook MarketDataEngine::top(std::int32_t symbol) const {
    const Book* book = find(symbol);
    return book == nullptr ? TopOfBook{} : top_of(*book);
}

void MarketDataEngine::fill_l2(std::int32_t symbol, std::int32_t depth, L2MarketData& out) const {
    out.clear();
    const Book* book = find(symbol);
    if (book == nullptr) {
        return;
    }
    const auto limit = depth < 0 ? SIZE_MAX : static_cast<std::size_t>(depth);
    std::size_t count = 0;
    for (const auto& [price, at] : book->asks) {
        if (count++ >= limit) {
            break;
        }
        out.add_ask({.price = price, .volume = at.volume, .orders = at.count});
    }
    count = 0;
    for (const auto& [price, at] : book->bids) {
        if (count++ >= limit) {
            break;
        }
        out.add_bid({.price = price, .volume = at.volume, .orders = at.count});
    }
}

std::vector<ShownOrder> MarketDataEngine::orders(std::int32_t symbol, OrderAction side) const {
    std::vector<ShownOrder> out;
    const Book* book = find(symbol);
    if (book == nullptr) {
        return out;
    }
    const auto collect = [&](const auto& levels) {
        for (const auto& [price, at] : levels) {
            for (std::uint32_t i = at.head; i != kNil; i = book->nodes[i].next) {
                const Node& node = book->nodes[i];
                out.push_back(ShownOrder{.order_id = node.order_id,
                                         .price = price,
                                         .shown = node.shown(),
                                         .remaining = node.remaining});
            }
        }
    };
    if (side == OrderAction::ASK) {
        collect(book->asks);
    } else {
        collect(book->bids);
    }
    return out;
}

std::size_t MarketDataEngine::pending_stops(std::int32_t symbol) const {
    const Book* book = find(symbol);
    return book == nullptr ? 0 : book->stops.size();
}

StateHash MarketDataEngine::state_hash() const {
    std::map<std::int32_t, const Book*> ordered;
    for (const auto& [symbol, book] : books_) {
        ordered.emplace(symbol, &book);
    }
    OrderedHash all;
    for (const auto& [symbol, held] : ordered) {
        const Book& book = *held;
        OrderedHash one;
        one.field(symbol).field(book.seq).field(book.status).field(book.last_trade_price);
        for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
            for (const ShownOrder& order : orders(symbol, side)) {
                one.field(order.order_id)
                    .field(order.price)
                    .field(order.shown)
                    .field(order.remaining);
            }
        }
        for (const auto& [order_id, stop] : book.stops) {
            one.field(order_id)
                .field(stop.price)
                .field(stop.size)
                .field(stop.side)
                .field(stop.type);
        }
        all.add(one.finish());
    }
    return all.finish();
}

} // namespace oeme::core
