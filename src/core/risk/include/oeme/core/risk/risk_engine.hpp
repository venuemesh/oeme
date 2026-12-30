// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/model/last_price_cache.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/core_command.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/model/shard.hpp"
#include "oeme/core/persistence/snapshot_writer.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/risk/symbol_specification_provider.hpp"
#include "oeme/core/risk/user_profile_service.hpp"

#include <array>
#include <cstdint>
#include <unordered_map>

namespace oeme::core {

struct RiskEngineConfig {
    bool risk_processing_enabled = true;

    bool margin_trading_enabled = false;
};

class RiskEngine {
public:
    /// `event_pool_id` must differ for every pool whose events can meet in one report chain.
    RiskEngine(SymbolSpecificationProvider& symbols,
               UserProfileService& users,
               RiskEngineConfig config = {},
               ShardSpec shard = {},
               std::uint32_t event_pool_id = 1);

    [[nodiscard]] const ShardSpec& shard() const noexcept { return shard_; }

    /// Without one, persist is refused rather than report a success it cannot make durable.
    void set_snapshots(SnapshotWriter& snapshots) noexcept { snapshots_ = &snapshots; }

    bool pre_process(std::int64_t sequence, CoreCommand& cmd);

    /// Spot settlement only adds to what R1 checks, so an acceptance stands; the rest is redone.
    bool pre_process_ahead(std::int64_t sequence, CoreCommand& cmd) {
        ahead_ = true;
        const bool publish = pre_process(sequence, cmd);
        ahead_ = false;
        return publish;
    }

    [[nodiscard]] static constexpr bool answered_ahead(OrderCommandType type) noexcept {
        return holds(type) || holds_nothing(type) || counts_open(type);
    }

    /// Answered from the open-order count, which ahead of R2 is only ever too high: safe.
    [[nodiscard]] static constexpr bool counts_open(OrderCommandType type) noexcept {
        return type == OrderCommandType::CANCEL_ALL_ORDERS
               || type == OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    }

    /// Ownership first: another shard may be writing its own answer meanwhile.
    [[nodiscard]] bool decide_again(const CoreCommand& cmd) const noexcept {
        return holds(cmd.command) && shard_.owns(cmd.uid)
               && cmd.result_code != CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }

    [[nodiscard]] static constexpr bool holds(OrderCommandType type) noexcept {
        return type == OrderCommandType::PLACE_ORDER || type == OrderCommandType::INCREASE_ORDER
               || type == OrderCommandType::REPLACE_ORDER;
    }

    [[nodiscard]] static constexpr bool holds_nothing(OrderCommandType type) noexcept {
        switch (type) {
        case OrderCommandType::MOVE_ORDER: // the matching shard judges who may move
        case OrderCommandType::CANCEL_ORDER:
        case OrderCommandType::REDUCE_ORDER:
        case OrderCommandType::TIME_TICK:
        case OrderCommandType::ORDER_BOOK_REQUEST:
        case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        case OrderCommandType::MOVE_SYMBOL:
        case OrderCommandType::SET_SYMBOL_STATUS:
        case OrderCommandType::END_OF_DAY:
        case OrderCommandType::UNCROSS:
        case OrderCommandType::SET_VOLATILITY_HALT:
            return true;
        default:
            return false;
        }
    }

    bool pre_process(CoreCommand& cmd) { return pre_process(0, cmd); }
    bool pre_process(std::int64_t sequence, OrderCommand& cmd) {
        return with_core_command(
            cmd, [this, sequence](CoreCommand& core) { return pre_process(sequence, core); });
    }
    bool pre_process(OrderCommand& cmd) { return pre_process(0, cmd); }

    [[gnu::always_inline]] void post_process(const CoreCommand& cmd, const EventPoolView& pool) {
        // A settlement closes positions even in a book without orders.
        if (cmd.matcher_event == kNoEvent && (cmd.flags_now() & CoreCommand::kHasMarketData) == 0
            && cmd.command != OrderCommandType::SETTLE_SYMBOL) {
            return;
        }
        settle_command(cmd, pool);
    }
    void post_process(const OrderCommand& cmd, const EventPoolView& pool) {
        with_core_command(cmd,
                          [this, &pool](const CoreCommand& core) { post_process(core, pool); });
    }

    const void* prefetch_far(const CoreCommand& cmd) const noexcept;
    const void* prefetch_near(const CoreCommand& cmd) const noexcept;
    const void* prefetch_far(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_far(core); });
    }
    const void* prefetch_near(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_near(core); });
    }

    [[nodiscard]] std::int64_t fees(std::int32_t currency) const noexcept;

    template <typename Fn>
    void for_each_fee(Fn&& fn) const {
        for (const auto& [currency, amount] : fees_) {
            fn(currency, amount);
        }
    }

    [[nodiscard]] std::optional<std::vector<std::byte>> process_report(
        const ReportQuery& query) const;

    [[nodiscard]] MatcherEventPool& report_pool() noexcept { return report_pool_; }
    [[nodiscard]] const MatcherEventPool& report_pool() const noexcept { return report_pool_; }

    [[nodiscard]] std::int64_t mark_price(std::int32_t symbol_id) const noexcept {
        const auto it = mark_prices_.find(symbol_id);
        return it == mark_prices_.end() ? 0 : it->second;
    }

    [[nodiscard]] MarginPerLot margin_of(const CoreSymbolSpecification& spec) const noexcept {
        return spec.margin_per_lot(mark_price(spec.symbol_id));
    }

    [[nodiscard]] std::int64_t trade_price(std::int32_t symbol_id) const noexcept {
        const auto it = trade_prices_.find(symbol_id);
        return it == trade_prices_.end() ? 0 : it->second;
    }

    /// Never the L2 best bid/ask: refreshes come on a timer, so decisions would depend on timing.
    [[nodiscard]] LastPrice valuation(std::int32_t symbol_id) const noexcept {
        std::int64_t price = mark_price(symbol_id);
        if (price == 0) {
            price = trade_price(symbol_id);
        }
        return price != 0 ? LastPrice{.ask_price = price, .bid_price = price} : LastPrice{};
    }

    /// Only the sum over shards is the fund; one shard's share may be negative.
    template <typename Fn>
    void for_each_insurance(Fn&& fn) const {
        for (const auto& [currency, amount] : insurance_) {
            fn(currency, amount);
        }
    }

    struct AccountClassRules {
        std::uint64_t groups = ~std::uint64_t{0};
        std::int64_t max_open_orders = 0;
        std::int64_t max_position = 0;
        AccountMode mode = AccountMode::TRADE;
        /// Never off a rebate; a hold is always the symbol's full fee.
        std::int32_t fee_discount_bps = 0;

        friend bool operator==(const AccountClassRules&, const AccountClassRules&) = default;
    };
    static constexpr std::size_t kAccountClasses = 256;

    template <typename User, typename Class>
    void for_each_move_fact(User&& user, Class&& cancel_only) const {
        users_->for_each_profile([&user](std::int64_t uid, const UserProfile& profile) {
            if (profile.is_suspended() || profile.account_class() != 0) {
                user(uid, profile.is_suspended(), profile.account_class());
            }
        });
        for (std::size_t at = 1; at < kAccountClasses; ++at) {
            if (classes_[at].mode == AccountMode::CANCEL_ONLY) {
                cancel_only(at);
            }
        }
    }

    [[nodiscard]] const AccountClassRules& account_class_rules(
        std::uint8_t account_class) const noexcept {
        return classes_[account_class];
    }

    /// The discount rounds down, so the charge rounds up; rebates are paid in full.
    [[nodiscard]] std::int64_t charged_fee(const UserProfile& profile,
                                           std::int64_t fee) const noexcept {
        if (profile.account_class() == 0 || fee <= 0) [[likely]] {
            return fee;
        }
        const std::int64_t discount = classes_[profile.account_class()].fee_discount_bps;
        __extension__ typedef __int128 Wide;
        return discount == 0 ? fee : fee - static_cast<std::int64_t>(Wide{fee} * discount / 10'000);
    }

    /// Packed into `SET_ACCOUNT_CLASS_RULES`'s `reserve_bid_price`: mode low byte, discount above.
    [[nodiscard]] static constexpr std::int64_t pack_class_word(AccountMode mode,
                                                                std::int32_t fee_discount_bps) {
        return static_cast<std::int64_t>(to_code(mode))
               | (static_cast<std::int64_t>(fee_discount_bps) << 8);
    }

    [[nodiscard]] LastPriceCache& last_prices() noexcept { return last_prices_; }
    [[nodiscard]] const LastPriceCache& last_prices() const noexcept { return last_prices_; }

    void reset();

    void write_snapshot(BytesWriter& out) const;

    [[nodiscard]] bool read_snapshot(BytesReader& in);

    [[nodiscard]] StateHash state_hash() const;

private:
    void settle_command(const CoreCommand& cmd, const EventPoolView& pool);

    [[nodiscard]] CommandResultCode place_order_risk_check(const CoreCommand& cmd);
    [[nodiscard]] [[gnu::always_inline]] inline CommandResultCode hold_new_order(
        const CoreCommand& cmd,
        UserProfile& profile,
        const CoreSymbolSpecification& spec);
    [[gnu::cold]] [[gnu::noinline]] [[nodiscard]] CommandResultCode account_class_check(
        const UserProfile& profile,
        const CoreSymbolSpecification& spec,
        OrderAction action,
        std::int64_t size,
        bool new_order) const;
    [[nodiscard]] CommandResultCode set_account_class(const CoreCommand& cmd);
    [[nodiscard]] CommandResultCode set_account_class_rules(const CoreCommand& cmd);
    [[nodiscard]] CommandResultCode place_exchange_order(const CoreCommand& cmd,
                                                         UserProfile& profile,
                                                         const CoreSymbolSpecification& spec);
    /// So a losing position's collateral cannot fund a spot hold.
    [[nodiscard]] std::int64_t futures_deficit(const UserProfile& profile,
                                               std::int32_t currency) const;
    [[nodiscard]] CommandResultCode change_risk_check(const CoreCommand& cmd);
    [[nodiscard]] bool cancel_only(const UserProfile& profile) const noexcept;
    [[nodiscard]] CommandResultCode place_margin_order(OrderAction action,
                                                       std::int64_t size,
                                                       UserProfile& profile,
                                                       const CoreSymbolSpecification& spec);

    /// Counts every open order on that side as filled.
    [[gnu::cold]] [[gnu::noinline]] [[nodiscard]] bool reduces_only(
        const UserProfile& profile,
        const CoreSymbolSpecification& spec,
        OrderAction action,
        std::int64_t size) const;

    [[nodiscard]] CommandResultCode liquidation_check(CoreCommand& cmd);

    void cover_deficit(const CoreCommand& cmd, const CoreSymbolSpecification& spec);
    void cover_deficit_of(std::int64_t uid, std::int32_t currency);

    struct AccountMargin {
        std::int64_t equity = 0;
        std::int64_t maintenance = 0;
    };
    [[nodiscard]] AccountMargin account_margin(const UserProfile& profile,
                                               std::int32_t currency) const;

    [[nodiscard]] CommandResultCode deleverage_check(CoreCommand& cmd);
    void deleverage_counterparty(CoreCommand& cmd) const;
    [[nodiscard]] CommandResultCode apply_funding(const CoreCommand& cmd);
    [[nodiscard]] CommandResultCode settle_check(const CoreCommand& cmd) const;

    void settle_deleverage(const CoreCommand& cmd,
                           const EventPoolView& pool,
                           const CoreSymbolSpecification& spec);
    void settle_positions(const CoreCommand& cmd, const CoreSymbolSpecification& spec);
    void charge_liquidation_fee(const CoreCommand& cmd,
                                const EventPoolView& pool,
                                const CoreSymbolSpecification& spec);

    [[nodiscard]] CommandResultCode hold_withdrawal(CoreCommand& cmd);
    [[nodiscard]] CommandResultCode finish_withdrawal(CoreCommand& cmd, bool settle);
    /// For the notification: balance after into `size`, withdrawal holds into `reserve_bid_price`.
    void write_funds_after(CoreCommand& cmd) const;

    [[nodiscard]] CommandResultCode set_mark_price(const CoreCommand& cmd);
    [[nodiscard]] CommandResultCode pay_into_insurance(const CoreCommand& cmd);

    [[nodiscard]] EventRef settle_margin(const CoreCommand& cmd,
                                         const EventPoolView& pool,
                                         EventRef chain,
                                         const CoreSymbolSpecification& spec,
                                         bool counted);

    void settle_segments(const CoreCommand& cmd,
                         const EventPoolView& pool,
                         EventRef chain,
                         const CoreSymbolSpecification& spec);

    [[gnu::cold]] [[gnu::noinline]] void settle_released_stops(const CoreCommand& cmd,
                                                               const EventPoolView& pool,
                                                               EventRef stop,
                                                               const CoreSymbolSpecification& spec);

    [[nodiscard]] [[gnu::always_inline]] inline EventRef settle_segment(
        const CoreCommand& cmd,
        const EventPoolView& pool,
        EventRef chain,
        const CoreSymbolSpecification& spec,
        bool counted);

    [[nodiscard]] UserProfile* taker_profile(std::int64_t uid);

    [[nodiscard]] CommandResultCode apply_binary_command(std::span<const std::byte> payload);

    [[nodiscard]] FuturesRiskReport futures_risk() const;

    /// The choice of price cancels out of the balance identity.
    [[nodiscard]] LastPrice mark_for(std::int32_t symbol_id) const;

    /// Profit reaches the balance only here.
    void remove_position(UserProfile& profile, SymbolPositionRecord& position);

    struct SettledTrades {
        EventRef end;
        bool taker_done;
    };
    [[nodiscard]] SettledTrades settle_taker_sell(const EventPoolView& pool,
                                                  EventRef first_trade,
                                                  const CoreSymbolSpecification& spec,
                                                  UserProfile* taker);
    [[nodiscard]] SettledTrades settle_taker_buy(const CoreCommand& cmd,
                                                 const EventPoolView& pool,
                                                 EventRef first_trade,
                                                 const CoreSymbolSpecification& spec,
                                                 UserProfile* taker);
    void release_one(const MatcherTradeEvent& ev, const CoreSymbolSpecification& spec);
    EventRef release_removed(const EventPoolView& pool,
                             EventRef chain,
                             const CoreSymbolSpecification& spec);
    void release_reject_or_reduce(const CoreCommand& cmd,
                                  const MatcherTradeEvent& event,
                                  const CoreSymbolSpecification& spec,
                                  bool taker_sells,
                                  bool trades_follow,
                                  UserProfile& taker);

    void answer_query(CoreCommand& cmd);

    [[nodiscard]] bool persist(std::int64_t snapshot_id,
                               std::int64_t sequence,
                               std::int64_t timestamp);

    SymbolSpecificationProvider* symbols_;
    ShardSpec shard_;

    bool ahead_ = false;
    SnapshotWriter* snapshots_ = nullptr;
    MatcherEventPool report_pool_;
    UserProfileService* users_;
    RiskEngineConfig config_;
    BinaryTransferAssembler assembler_{BinaryTransferAssembler::Transfers::ONE};
    /// Apart so query and command ids cannot meet; not snapshotted, queries change no state.
    BinaryTransferAssembler query_assembler_;
    /// Last L2 best bid/ask: only the balance report uses it (the choice cancels out), not margin.
    LastPriceCache last_prices_;
    std::unordered_map<std::int32_t, std::int64_t> fees_;
    /// Set by R2 in command order on every shard: each sees every trade.
    std::unordered_map<std::int32_t, std::int64_t> trade_prices_;

    std::unordered_map<std::int32_t, std::int64_t> mark_prices_;
    std::unordered_map<std::int32_t, std::int64_t> insurance_;
    /// For idempotence; only the leader takes payments.
    std::int64_t insurance_transactions_ = 0;
    std::unordered_map<std::int32_t, std::int64_t> funding_numbers_;

    std::array<AccountClassRules, kAccountClasses> classes_{};
};

} // namespace oeme::core
