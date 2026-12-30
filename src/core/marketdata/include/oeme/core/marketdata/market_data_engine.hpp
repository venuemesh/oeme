// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/marketdata/feed_id_map.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/state_hash.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

namespace oeme::core {

enum class MarketDataType : std::int8_t {
    ORDER_ADDED = 0,
    ORDER_CHANGED = 1, ///< keeps its place
    ORDER_DELETED = 2, ///< also sent before a re-add at the back
    TRADE = 3,
    LEVEL = 4, ///< no orders means it is gone
    TOP = 5,
    STATUS = 6,
};

// TRADE: side is the taker's, order_id the maker's. LEVEL: orders is the level's order count.
// TOP: price/size best bid, ask_price/ask_size best ask, 0 if empty. STATUS: size is the code.
struct MarketDataMessage {
    std::int64_t seq = 0;
    std::int64_t order_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t orders = 0;
    std::int64_t trade_id = 0;
    std::int64_t taker_order_id = 0;
    std::int64_t ask_price = 0;
    std::int64_t ask_size = 0;
    std::int32_t symbol = 0;
    MarketDataType type = MarketDataType::ORDER_ADDED;
    OrderAction side = OrderAction::ASK;
};

struct ShownOrder {
    std::int64_t order_id = 0;
    std::int64_t price = 0;
    std::int64_t shown = 0;
    /// Not published: includes an iceberg's hidden part.
    std::int64_t remaining = 0;
};

struct SeedOrder {
    std::int64_t order_id = 0;
    std::int64_t price = 0;
    std::int64_t remaining = 0;
    std::int64_t display = 0;
    std::int64_t visible = 0;
    OrderAction side = OrderAction::ASK;
};

struct SeedStop {
    std::int64_t order_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    OrderAction side = OrderAction::ASK;
    OrderType type = OrderType::STOP_LIMIT;
};

/// 0 for an empty side.
struct TopOfBook {
    std::int64_t bid_price = 0;
    std::int64_t bid_size = 0;
    std::int64_t ask_price = 0;
    std::int64_t ask_size = 0;
    friend bool operator==(const TopOfBook&, const TopOfBook&) = default;
};

/// Rebuilds its own books from the results stage; stops and hidden parts are never shown.
class MarketDataEngine {
public:
    using Sink = std::function<void(const MarketDataMessage&)>;

    explicit MarketDataEngine(Sink sink = {});

    void add_symbol(const CoreSymbolSpecification& spec);

    void on_result(const OrderCommand& cmd, const EventPoolView& events);

    /// Silent; `orders` in matching priority.
    void seed(const CoreSymbolSpecification& spec,
              std::span<const SeedOrder> orders,
              std::span<const SeedStop> stops,
              SymbolStatus status,
              std::int64_t last_trade_price);

    [[nodiscard]] bool follows(std::int32_t symbol) const { return find(symbol) != nullptr; }

    /// A snapshot now is the book after this message.
    [[nodiscard]] std::int64_t sequence(std::int32_t symbol) const;
    [[nodiscard]] SymbolStatus status(std::int32_t symbol) const;
    [[nodiscard]] TopOfBook top(std::int32_t symbol) const;
    void fill_l2(std::int32_t symbol, std::int32_t depth, L2MarketData& out) const;
    [[nodiscard]] std::vector<ShownOrder> orders(std::int32_t symbol, OrderAction side) const;
    [[nodiscard]] std::size_t pending_stops(std::int32_t symbol) const;

    [[nodiscard]] StateHash state_hash() const;

private:
    static constexpr std::uint32_t kNil = UINT32_MAX;

    using IdMap = FeedIdMap;

    struct Level;
    struct Node {
        std::int64_t order_id = 0;
        std::int64_t price = 0;
        std::int64_t remaining = 0;
        std::int64_t display = 0;
        std::int64_t visible = 0;
        Level* level = nullptr; ///< stable: a map's node
        std::uint32_t prev = kNil;
        std::uint32_t next = kNil;
        OrderAction side = OrderAction::ASK;
        [[nodiscard]] std::int64_t shown() const noexcept {
            return display > 0 ? visible : remaining;
        }
    };
    struct Level {
        std::int64_t volume = 0;
        std::uint32_t head = kNil;
        std::uint32_t tail = kNil;
        std::uint32_t count = 0;
    };
    // Kept so the LEVEL message needs no tree walk.
    struct Touched {
        OrderAction side = OrderAction::ASK;
        std::int64_t price = 0;
        Level* level = nullptr;
    };
    struct Pending {
        std::int64_t price = 0;
        std::int64_t size = 0;
        OrderAction side = OrderAction::ASK;
        OrderType type = OrderType::STOP_LIMIT;
    };
    struct Book {
        CoreSymbolSpecification spec;
        std::map<std::int64_t, Level, std::less<>> asks;
        std::map<std::int64_t, Level, std::greater<>> bids;
        std::vector<Node> nodes;
        std::vector<std::uint32_t> free;
        IdMap index;
        std::map<std::int64_t, Pending> stops;
        std::int64_t last_trade_price = 0;
        std::int64_t seq = 0;
        SymbolStatus status = SymbolStatus::TRADING;
        std::vector<Touched> touched;
        TopOfBook top_before;
    };
    struct Taker {
        enum class Kind { NONE, PLACE, MOVE, STOP, UNCROSS };
        Kind kind = Kind::NONE;
        std::int64_t order_id = 0;
        OrderAction side = OrderAction::ASK;
        OrderType type = OrderType::GTC;
        std::int64_t price = 0;
        std::int64_t size = 0;
        std::int64_t display = 0;
        std::int64_t traded = 0;
        bool rejected = false;
        bool self_traded = false;
    };

    [[nodiscard]] Book* find(std::int32_t symbol);
    [[nodiscard]] const Book* find(std::int32_t symbol) const;

    void begin(Book& book);
    void finish(Book& book, std::int32_t symbol);
    void emit(Book& book, std::int32_t symbol, MarketDataMessage message);
    void touch(Book& book, OrderAction side, std::int64_t price, Level* level);
    [[nodiscard]] Level& level(Book& book, OrderAction side, std::int64_t price);
    void drop_level_if_empty(Book& book, OrderAction side, std::int64_t price, const Level* level);
    [[nodiscard]] static TopOfBook top_of(const Book& book);

    [[nodiscard]] static Node* node_of(Book& book, std::int64_t order_id) noexcept;
    void link_back(Book& book, std::uint32_t at);
    void unlink(Book& book, std::uint32_t at);
    void add(Book& book,
             std::int32_t symbol,
             std::int64_t order_id,
             OrderAction side,
             std::int64_t price,
             std::int64_t remaining,
             std::int64_t display);
    void remove(Book& book, std::int32_t symbol, std::int64_t order_id);
    void book_reshow(Book& book,
                     std::int32_t symbol,
                     std::int64_t order_id,
                     std::int64_t was_shown);
    void execute(Book& book, std::int32_t symbol, std::int64_t order_id, std::int64_t size);
    /// Hidden lots trade too, and a partly filled order keeps its place.
    void execute_in_place(Book& book,
                          std::int32_t symbol,
                          std::int64_t order_id,
                          std::int64_t size);
    void set_status(Book& book, std::int32_t symbol, SymbolStatus status);
    void remove_any(Book& book, std::int32_t symbol, std::int64_t order_id);

    void walk(Book& book,
              std::int32_t symbol,
              const OrderCommand& cmd,
              const EventPoolView& events,
              Taker first);
    void settle(Book& book, std::int32_t symbol, const Taker& taker);
    void move(Book& book,
              std::int32_t symbol,
              const OrderCommand& cmd,
              const EventPoolView& events,
              std::int64_t new_remaining);

    Sink sink_;
    std::unordered_map<std::int32_t, Book> books_;
};

} // namespace oeme::core
