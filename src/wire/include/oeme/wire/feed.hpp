// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <array>
#include <cstdint>
#include <span>

namespace oeme::wire {

inline constexpr std::uint16_t kFeedVersion = 1;
inline constexpr std::uint16_t kOldestFeedVersion = 1;
static_assert(kOldestFeedVersion <= kFeedVersion);

/// kOrderSnapshot: the ORDER_ADDED batch after BOOK_SNAPSHOT; kConflated: commands summed.
inline constexpr std::uint16_t kRetransmitted = 4;
inline constexpr std::uint16_t kOrderSnapshot = 8;
inline constexpr std::uint16_t kConflated = 16;

enum class FeedResult : std::int32_t {
    FULL = -7101, ///< the connection is closed after it
    BUFFER_BUDGET = -7102,
    TOO_OLD = -7103, ///< subscribe again for a snapshot
};

struct Subscribe {
    static constexpr Type kType = Type::SUBSCRIBE;
    std::uint16_t version = kFeedVersion;
    std::uint16_t depth = 10; ///< levels per side
    std::int32_t symbol = 0;
    std::uint8_t trades = 1;
    std::uint8_t top = 0;
    std::uint8_t orders = 0;
    /// Book updates are summed while the connection lags; trades never are. Not with `orders`.
    std::uint8_t conflate = 0;
    std::uint8_t stats = 0;
    std::array<std::uint8_t, 3> reserved{};
};

struct Unsubscribe {
    static constexpr Type kType = Type::UNSUBSCRIBE;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
};

struct SubscribeRejected {
    static constexpr Type kType = Type::SUBSCRIBE_REJECTED;
    std::int32_t symbol = 0;
    std::int32_t result = 0;
};

/// Followed by `bids + asks` levels: bids best first, then asks best first.
struct BookSnapshot {
    static constexpr Type kType = Type::BOOK_SNAPSHOT;
    std::int32_t symbol = 0;
    std::uint16_t bids = 0;
    std::uint16_t asks = 0;
    std::int64_t seq = 0; ///< the book as of the symbol's message `seq`
    std::int64_t time = 0; ///< last applied command's time, ns since the Unix epoch
};

struct Level {
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t orders = 0;
};

/// Followed by `count` items.
struct Batch {
    static constexpr Type kType = Type::BATCH;
    std::int32_t symbol = 0;
    std::uint16_t count = 0;
    std::uint16_t reserved = 0;
    std::int64_t first_seq = 0;
    std::int64_t last_seq = 0;
    std::int64_t time = 0; ///< the gateway's journaled stamp; a clock tick's own book time
};

/// A new epoch (restart, failover) restarts message numbers, not trade numbers.
struct FeedHello {
    static constexpr Type kType = Type::FEED_HELLO;
    std::uint64_t epoch = 0;
    std::int64_t started = 0; ///< ns since the Unix epoch
};

struct ReplayTrades {
    static constexpr Type kType = Type::REPLAY_TRADES;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
    std::int64_t from = 0;
};

struct TradeRecord {
    std::int64_t trade_id = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t time = 0;
    std::uint8_t side = 0; ///< the taker's
    std::array<std::uint8_t, 7> reserved{};
};

/// Followed by `count` trades, oldest first.
struct TradeReplay {
    static constexpr Type kType = Type::TRADE_REPLAY;
    std::int32_t symbol = 0;
    std::uint16_t count = 0;
    std::uint16_t reserved = 0;
};

/// `first` above `from`: older trades are gone; a cut replay's `next` is where to ask again.
struct ReplayDone {
    static constexpr Type kType = Type::REPLAY_DONE;
    std::int32_t symbol = 0;
    std::int32_t result = 0;
    std::int64_t first = 0;
    std::int64_t next = 0;
};

/// `to` 0: up to the latest.
struct Retransmit {
    static constexpr Type kType = Type::RETRANSMIT;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
    std::int64_t from = 0;
    std::int64_t to = 0;
};

/// On TOO_OLD nothing was resent and `first` is the oldest held.
struct RetransmitDone {
    static constexpr Type kType = Type::RETRANSMIT_DONE;
    std::int32_t symbol = 0;
    std::int32_t result = 0;
    std::int64_t first = 0;
    std::int64_t last = 0;
};

/// Prices in price steps, sizes in lots; `turnover` saturates; `open_interest` is always 0.
struct Statistics {
    static constexpr Type kType = Type::STATISTICS;
    std::int32_t symbol = 0;
    std::uint32_t reserved = 0;
    std::int64_t seq = 0;
    std::int64_t time = 0;
    std::int64_t open = 0;
    std::int64_t high = 0;
    std::int64_t low = 0;
    std::int64_t last = 0;
    std::int64_t volume = 0;
    std::int64_t turnover = 0;
    std::int64_t trades = 0;
    std::int64_t open_interest = 0;
};

/// Numbered as the engine numbers them.
enum class ItemKind : std::uint8_t {
    ORDER_ADDED = 0, ///< side, price, size shown, orders: the feed id
    ORDER_CHANGED = 1, ///< as ORDER_ADDED
    ORDER_DELETED = 2, ///< side, price, orders: the feed id
    TRADE = 3, ///< side: the taker's, price, size, orders: the trade's number
    LEVEL = 4, ///< side, price, size shown (0: gone), orders
    TOP = 5, ///< price, size: the best bid; ask_price, ask_size: the best ask
    STATUS = 6, ///< size: the symbol's status
};

/// A feed id hides the order id, which would reveal its session; a moved order gets a new one.
struct Item {
    ItemKind kind = ItemKind::LEVEL;
    std::uint8_t side = 0;
    std::array<std::uint8_t, 6> reserved{};
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t orders = 0;
    std::int64_t ask_price = 0;
    std::int64_t ask_size = 0;
};

static_assert(sizeof(Subscribe) == 16);
static_assert(sizeof(Unsubscribe) == 8);
static_assert(sizeof(SubscribeRejected) == 8);
static_assert(sizeof(BookSnapshot) == 24);
static_assert(sizeof(Level) == 24);
static_assert(sizeof(Batch) == 32);
static_assert(sizeof(Item) == 48);
static_assert(sizeof(FeedHello) == 16);
static_assert(sizeof(ReplayTrades) == 16);
static_assert(sizeof(TradeRecord) == 40);
static_assert(sizeof(TradeReplay) == 8);
static_assert(sizeof(ReplayDone) == 24);
static_assert(sizeof(Retransmit) == 24);
static_assert(sizeof(RetransmitDone) == 24);
static_assert(sizeof(Statistics) == 88);

inline constexpr std::size_t kMaxSnapshotLevels =
    (kMaxFrame - sizeof(Header) - sizeof(BookSnapshot)) / sizeof(Level) / 2;
inline constexpr std::size_t kMaxBatchItems =
    (kMaxFrame - sizeof(Header) - sizeof(Batch)) / sizeof(Item);

[[nodiscard]] constexpr std::uint32_t snapshot_length(std::size_t levels) noexcept {
    return static_cast<std::uint32_t>(sizeof(Header) + sizeof(BookSnapshot)
                                      + levels * sizeof(Level));
}
[[nodiscard]] constexpr std::uint32_t batch_length(std::size_t items) noexcept {
    return static_cast<std::uint32_t>(sizeof(Header) + sizeof(Batch) + items * sizeof(Item));
}

inline constexpr std::size_t kMaxReplayTrades =
    (kMaxFrame - sizeof(Header) - sizeof(TradeReplay)) / sizeof(TradeRecord);

[[nodiscard]] constexpr std::uint32_t trade_replay_length(std::size_t trades) noexcept {
    return static_cast<std::uint32_t>(sizeof(Header) + sizeof(TradeReplay)
                                      + trades * sizeof(TradeRecord));
}

inline std::size_t put_trade_replay(std::byte* out,
                                    std::int32_t symbol,
                                    std::span<const TradeRecord> trades) noexcept {
    const Header header{.length = trade_replay_length(trades.size()),
                        .type = static_cast<std::uint16_t>(Type::TRADE_REPLAY)};
    const TradeReplay head{.symbol = symbol, .count = static_cast<std::uint16_t>(trades.size())};
    std::memcpy(out, &header, sizeof(header));
    std::memcpy(out + sizeof(header), &head, sizeof(head));
    if (!trades.empty()) {
        std::memcpy(out + sizeof(header) + sizeof(head), trades.data(), trades.size_bytes());
    }
    return header.length;
}

struct TradeReplayView {
    TradeReplay head;
    std::span<const std::byte> trades;
    [[nodiscard]] TradeRecord trade(std::size_t i) const noexcept {
        TradeRecord t;
        std::memcpy(&t, trades.data() + i * sizeof(TradeRecord), sizeof(TradeRecord));
        return t;
    }
};
[[nodiscard]] inline std::optional<TradeReplayView> as_trade_replay(
    std::span<const std::byte> frame) noexcept {
    if (frame.size() < trade_replay_length(0)
        || header_of(frame.data()).type != static_cast<std::uint16_t>(Type::TRADE_REPLAY)) {
        return std::nullopt;
    }
    TradeReplayView view;
    std::memcpy(&view.head, frame.data() + sizeof(Header), sizeof(TradeReplay));
    if (frame.size() != trade_replay_length(view.head.count)) {
        return std::nullopt;
    }
    view.trades = frame.subspan(trade_replay_length(0));
    return view;
}

inline std::size_t put_snapshot(std::byte* out,
                                const BookSnapshot& head,
                                std::span<const Level> bids,
                                std::span<const Level> asks) noexcept {
    const std::size_t levels = bids.size() + asks.size();
    const Header header{.length = snapshot_length(levels),
                        .type = static_cast<std::uint16_t>(Type::BOOK_SNAPSHOT)};
    BookSnapshot fixed = head;
    fixed.bids = static_cast<std::uint16_t>(bids.size());
    fixed.asks = static_cast<std::uint16_t>(asks.size());
    std::byte* at = out;
    std::memcpy(at, &header, sizeof(header));
    at += sizeof(header);
    std::memcpy(at, &fixed, sizeof(fixed));
    at += sizeof(fixed);
    if (!bids.empty()) {
        std::memcpy(at, bids.data(), bids.size_bytes());
        at += bids.size_bytes();
    }
    if (!asks.empty()) {
        std::memcpy(at, asks.data(), asks.size_bytes());
        at += asks.size_bytes();
    }
    return static_cast<std::size_t>(at - out);
}

struct SnapshotView {
    BookSnapshot head;
    std::span<const std::byte> levels; ///< bids then asks
    [[nodiscard]] Level level(std::size_t i) const noexcept {
        Level l;
        std::memcpy(&l, levels.data() + i * sizeof(Level), sizeof(Level));
        return l;
    }
};
[[nodiscard]] inline std::optional<SnapshotView> as_snapshot(
    std::span<const std::byte> frame) noexcept {
    if (frame.size() < snapshot_length(0)
        || header_of(frame.data()).type != static_cast<std::uint16_t>(Type::BOOK_SNAPSHOT)) {
        return std::nullopt;
    }
    SnapshotView view;
    std::memcpy(&view.head, frame.data() + sizeof(Header), sizeof(BookSnapshot));
    const std::size_t levels = std::size_t{view.head.bids} + view.head.asks;
    if (frame.size() != snapshot_length(levels)) {
        return std::nullopt;
    }
    view.levels = frame.subspan(snapshot_length(0));
    return view;
}

struct BatchView {
    Batch head;
    std::span<const std::byte> items;
    [[nodiscard]] Item item(std::size_t i) const noexcept {
        Item it;
        std::memcpy(&it, items.data() + i * sizeof(Item), sizeof(Item));
        return it;
    }
};
[[nodiscard]] inline std::optional<BatchView> as_batch(std::span<const std::byte> frame) noexcept {
    if (frame.size() < batch_length(0)
        || header_of(frame.data()).type != static_cast<std::uint16_t>(Type::BATCH)) {
        return std::nullopt;
    }
    BatchView view;
    std::memcpy(&view.head, frame.data() + sizeof(Header), sizeof(Batch));
    if (frame.size() != batch_length(view.head.count)) {
        return std::nullopt;
    }
    view.items = frame.subspan(batch_length(0));
    return view;
}

} // namespace oeme::wire
