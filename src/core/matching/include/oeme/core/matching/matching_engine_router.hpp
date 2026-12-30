// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/flat_map.hpp"
#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/matching/move_restrictions.hpp"
#include "oeme/core/model/shard.hpp"
#include "oeme/core/persistence/snapshot_writer.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <cstdint>
#include <atomic>
#include <limits>
#include <map>
#include <memory>
#include <unordered_map>
#include <vector>

namespace oeme::core {

struct MatchingEngineConfig {
    bool send_l2_for_every_command = false;

    std::int32_t l2_refresh_depth = L2MarketData::kDefaultDepth;

    /// Kept in step with the risk engine's, so both refuse the same futures symbols.
    bool margin_trading_enabled = false;

    /// Kept in step with the risk engine's: with it off, no account class rule applies to a move.
    bool risk_processing_enabled = true;

    SelfTradePrevention self_trade_prevention = SelfTradePrevention::OFF;

    SizeIncreasePolicy size_increase = SizeIncreasePolicy::LOSE_PRIORITY;

    std::unordered_map<std::int32_t, std::size_t> expected_resting_orders;

    /// Keyed, so clients cannot choose colliding ids; zero draws one from `std::random_device`.
    std::uint64_t order_id_hash_key = 0;
};

/// One box per (from, to) pair, so the shard furthest behind never waits: deadlock-free.
class BookHandover {
public:
    using Node = std::map<std::int32_t, OrderBook>::node_type;

    explicit BookHandover(std::size_t shards)
        : shards_{shards}, boxes_{std::make_unique<Box[]>(shards * shards)} {}

    void give(std::size_t from, std::size_t to, std::int64_t sequence, Node node);
    [[nodiscard]] Node take(std::size_t from, std::size_t to, std::int64_t sequence);

    void halt() noexcept { halted_.store(true, std::memory_order_release); }
    void resume() noexcept { halted_.store(false, std::memory_order_release); }

private:
    static constexpr std::int64_t kFree = std::numeric_limits<std::int64_t>::min();

    struct alignas(64) Box {
        std::atomic<std::int64_t> sequence{kFree};
        Node node;
    };

    [[nodiscard]] Box& box(std::size_t from, std::size_t to) noexcept {
        return boxes_[from * shards_ + to];
    }

    std::size_t shards_;
    std::unique_ptr<Box[]> boxes_;
    std::atomic<bool> halted_{false};
};

class MatchingEngineRouter {
public:
    explicit MatchingEngineRouter(MatcherEventPool& pool,
                                  MatchingEngineConfig config = {},
                                  ShardSpec shard = {});

    // `index_` points into `books_`, so a copy would point into another router's books.
    MatchingEngineRouter(const MatchingEngineRouter&) = delete;
    MatchingEngineRouter& operator=(const MatchingEngineRouter&) = delete;
    MatchingEngineRouter(MatchingEngineRouter&&) noexcept = default;
    MatchingEngineRouter& operator=(MatchingEngineRouter&&) noexcept = default;
    ~MatchingEngineRouter() = default;

    [[nodiscard]] const ShardSpec& shard() const noexcept { return shard_; }

    void set_handover(BookHandover* handover) noexcept { handover_ = handover; }

    [[nodiscard]] const SymbolShards& symbol_shards() const noexcept { return symbols_; }

    [[nodiscard]] bool owns_symbol(std::int64_t symbol) const noexcept {
        return shard_.shard_mask == 0 || symbols_.owner(symbol) == shard_.shard_id;
    }

    [[nodiscard]] static constexpr bool routes_by_symbol(OrderCommandType type) noexcept {
        switch (type) {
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
        case OrderCommandType::SET_MARK_PRICE:
            return true;
        default:
            return false;
        }
    }

    void add_symbol(const CoreSymbolSpecification& spec);

    [[nodiscard]] std::size_t expected_resting_orders(std::int32_t symbol_id) const;

    [[nodiscard]] std::uint64_t order_id_hash_key() const noexcept {
        return config_.order_id_hash_key;
    }

    /// Without one, a persist command is refused rather than quietly succeeding.
    void set_snapshots(SnapshotWriter& snapshots) noexcept { snapshots_ = &snapshots; }

    void process(std::int64_t sequence, CoreCommand& cmd);

    void process(CoreCommand& cmd) { process(0, cmd); }
    void process(std::int64_t sequence, OrderCommand& cmd) {
        with_core_command(cmd, [this, sequence](CoreCommand& core) { process(sequence, core); });
    }
    void process(OrderCommand& cmd) { process(0, cmd); }

    /// Furthest first; each stage relies on what the one before fetched.
    bool prefetch_far(const CoreCommand& cmd) const noexcept;
    bool prefetch_near(const CoreCommand& cmd) const noexcept;
    bool prefetch_close(const CoreCommand& cmd) const noexcept;
    bool prefetch_closest(const CoreCommand& cmd) const noexcept;
    bool prefetch_far(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_far(core); });
    }
    bool prefetch_near(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_near(core); });
    }
    bool prefetch_close(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_close(core); });
    }
    bool prefetch_closest(const OrderCommand& cmd) const {
        return with_core_command(
            cmd, [this](const CoreCommand& core) { return prefetch_closest(core); });
    }

    [[nodiscard]] OrderBook* book(std::int32_t symbol_id) noexcept;
    [[nodiscard]] const OrderBook* book(std::int32_t symbol_id) const noexcept;

    [[nodiscard]] std::size_t symbol_count() const noexcept { return books_.size(); }

    [[nodiscard]] std::optional<std::vector<std::byte>> process_report(
        const ReportQuery& query) const;

    template <typename Fn>
    void for_each_book(Fn&& fn) const {
        for (const auto& [symbol_id, book] : books_) {
            fn(symbol_id, book);
        }
    }

    void reset();

    [[nodiscard]] MoveRestrictions& move_restrictions() noexcept { return restrictions_; }
    [[nodiscard]] const MoveRestrictions& move_restrictions() const noexcept {
        return restrictions_;
    }

    /// Numbers a shard's own commands 1, 2, 3, ... without gaps, across restarts.
    void count_routed() noexcept { ++routed_; }
    [[nodiscard]] std::int64_t routed() const noexcept { return routed_; }

    void write_snapshot(BytesWriter& out) const;

    [[nodiscard]] bool read_snapshot(BytesReader& in);

    [[nodiscard]] StateHash state_hash() const;
    [[nodiscard]] bool validate_internal_state() const;

private:
    void settle_off_book(CoreCommand& cmd, OrderBook& book);
    void move_symbol(std::int64_t sequence, CoreCommand& cmd);

    [[nodiscard]] CommandResultCode apply_binary_command(std::span<const std::byte> payload);

    [[nodiscard]] CommandResultCode answer_query(
        CoreCommand& cmd,
        const std::optional<std::vector<std::byte>>& payload);

    [[nodiscard]] bool persist(std::int64_t snapshot_id,
                               std::int64_t sequence,
                               std::int64_t timestamp);

    [[nodiscard]] OrderBook* find_book(std::int32_t symbol_id) const noexcept {
        const auto at = static_cast<std::uint32_t>(symbol_id);
        if (at < dense_.size()) {
            return dense_[at];
        }
        return at < kDenseBooks ? nullptr : find_book_in_index(symbol_id);
    }
    [[nodiscard]] OrderBook* find_book_in_index(std::int32_t symbol_id) const noexcept;
    void index_book(std::int32_t symbol_id, OrderBook& book);
    void unindex_book(std::int32_t symbol_id);

    static constexpr std::uint32_t kDenseBooks = 1U << 20;

    /// Ordered, so the state hash and iteration do not depend on registration order.
    std::map<std::int32_t, OrderBook> books_;

    /// Map nodes never move; the table's empty-marker id is found in `books_` instead.
    FlatMap<std::int32_t, OrderBook*> index_;
    std::vector<OrderBook*> dense_;
    MatcherEventPool* pool_;
    ShardSpec shard_;
    SymbolShards symbols_;
    BookHandover* handover_ = nullptr;
    SnapshotWriter* snapshots_ = nullptr;
    MatchingEngineConfig config_;
    BinaryTransferAssembler assembler_{BinaryTransferAssembler::Transfers::ONE};
    BinaryTransferAssembler query_assembler_;
    std::int64_t routed_ = 0;
    MoveRestrictions restrictions_;
};

} // namespace oeme::core
