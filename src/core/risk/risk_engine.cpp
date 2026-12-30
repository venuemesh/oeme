// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/risk_engine.hpp"

#include "oeme/core/persistence/snapshot.hpp"

#include "oeme/core/model/arithmetic.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/order_validation.hpp"
#include "oeme/core/model/position_record.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <limits>
#include <map>
#include <optional>
#include <vector>

namespace oeme::core {
namespace {

bool is_budget_order(const CoreCommand& cmd) {
    return cmd.command == OrderCommandType::PLACE_ORDER
           && (cmd.order_type == OrderType::FOK_BUDGET || cmd.order_type == OrderType::IOC_BUDGET);
}

} // namespace

RiskEngine::RiskEngine(SymbolSpecificationProvider& symbols,
                       UserProfileService& users,
                       RiskEngineConfig config,
                       ShardSpec shard,
                       std::uint32_t event_pool_id)
    : symbols_{&symbols},
      shard_{shard},
      report_pool_{MatcherEventPool::kDefaultCapacity, event_pool_id},
      users_{&users},
      config_{config} {}

UserProfile* RiskEngine::taker_profile(std::int64_t uid) {
    if (!shard_.owns(uid)) {
        return nullptr;
    }
    // Created suspended when absent: a suspended user's resting orders still settle.
    return &users_->get_or_create_suspended(uid);
}

namespace {

[[nodiscard]] bool reads_profile(OrderCommandType type) noexcept {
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

const void* RiskEngine::prefetch_far(const CoreCommand& cmd) const noexcept {
    if (!reads_profile(cmd.command) || !shard_.owns(cmd.uid)) {
        return nullptr;
    }
    return users_->prefetch_slot(cmd.uid);
}

const void* RiskEngine::prefetch_near(const CoreCommand& cmd) const noexcept {
    if (!reads_profile(cmd.command) || !shard_.owns(cmd.uid)) {
        return nullptr;
    }
    return users_->prefetch_profile(cmd.uid);
}

bool RiskEngine::pre_process(std::int64_t sequence, CoreCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = place_order_risk_check(cmd);
        }
        break;

    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = change_risk_check(cmd);
        }
        break;

    case OrderCommandType::ADD_USER:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = users_->add_user(cmd.uid);
        }
        break;

    case OrderCommandType::BALANCE_ADJUSTMENT: {
        // Fields: currency `symbol`, amount `price`, transaction id `order_id`, type `order_type`.
        const auto type = from_code<BalanceAdjustmentType>(to_code(cmd.order_type));
        if (type == BalanceAdjustmentType::INSURANCE) {
            // The fund belongs to no user, so the leader takes it.
            if (shard_.is_leader()) {
                cmd.result_code = pay_into_insurance(cmd);
            }
            break;
        }
        if (!shard_.owns(cmd.uid)) {
            break;
        }
        if (!type.has_value()) {
            cmd.result_code = CommandResultCode::INVALID_ORDER_TYPE;
            break;
        }
        cmd.result_code =
            users_->adjust_balance(cmd.uid, cmd.symbol, cmd.price, cmd.order_id, *type);
        if (cmd.result_code == CommandResultCode::SUCCESS) {
            write_funds_after(cmd);
        }
        break;
    }

    case OrderCommandType::WITHDRAW_HOLD:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = hold_withdrawal(cmd);
        }
        break;

    case OrderCommandType::WITHDRAW_SETTLE:
    case OrderCommandType::WITHDRAW_CANCEL:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code =
                finish_withdrawal(cmd, cmd.command == OrderCommandType::WITHDRAW_SETTLE);
        }
        break;

    case OrderCommandType::SUSPEND_USER:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = users_->suspend(cmd.uid);
        }
        break;

    case OrderCommandType::SET_ACCOUNT_CLASS:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = set_account_class(cmd);
        }
        break;

    case OrderCommandType::SET_ACCOUNT_CLASS_RULES: {
        // Every shard keeps every class's rules; one answers.
        const CommandResultCode code = set_account_class_rules(cmd);
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        break;
    }

    case OrderCommandType::SET_MARK_PRICE: {
        // Every shard values its own users' positions, so all keep the price; one answers.
        const CommandResultCode code = set_mark_price(cmd);
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        break;
    }

    case OrderCommandType::LIQUIDATE:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = liquidation_check(cmd);
        }
        break;

    case OrderCommandType::DELEVERAGE:
        // Each account's shard writes its own (unjournaled) fields; the bankrupt one's answers.
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = deleverage_check(cmd);
        }
        if (shard_.owns(cmd.order_id)) {
            deleverage_counterparty(cmd);
        }
        break;

    case OrderCommandType::FUNDING: {
        // Every shard pays its own accounts and keeps the funding number; one answers.
        const CommandResultCode code = apply_funding(cmd);
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        break;
    }

    case OrderCommandType::SETTLE_SYMBOL: {
        const CommandResultCode code = settle_check(cmd);
        if (shard_.is_leader()) {
            cmd.result_code = code;
        }
        break;
    }

    case OrderCommandType::RESUME_USER:
        if (shard_.owns(cmd.uid)) {
            cmd.result_code = users_->resume(cmd.uid);
        }
        break;

    case OrderCommandType::BINARY_DATA_COMMAND: {
        // Every shard applies its own copy; matching decodes the same payload and answers.
        const FrameWords words{cmd.order_id, cmd.price, cmd.reserve_bid_price, cmd.size, cmd.uid};
        if (const auto payload = assembler_.accept(cmd.user_cookie(), words, cmd.symbol == -1)) {
            static_cast<void>(apply_binary_command(*payload));
        }
        // Only the leader writes the shared field, so no CAS is needed.
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        break;
    }

    case OrderCommandType::BINARY_DATA_QUERY:
        answer_query(cmd);
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        break;

    case OrderCommandType::RESET:
        reset();
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::SUCCESS;
        }
        break;

    case OrderCommandType::PERSIST_STATE_MATCHING:
        // Publish early so matching can start its snapshot at once.
        if (shard_.is_leader()) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        return true;

    case OrderCommandType::PERSIST_STATE_RISK:
        // Every shard writes this field, so codes merge by CAS.
        cas_result(cmd, persist(cmd.order_id, sequence, cmd.timestamp), CommandResultCode::SUCCESS,
                   CommandResultCode::STATE_PERSIST_RISK_ENGINE_FAILED);
        break;

    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
        // Counted open here before a book sees it, uncounted in R2 after: zero means none rests.
        if (shard_.owns(cmd.uid)) {
            const UserProfile* profile = users_->find(cmd.uid);
            const bool none_open = profile != nullptr && profile->open_orders() == 0;
            if (cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS) {
                // Every matching shard reads it, so it goes in a field no matching stage writes.
                cmd.size = none_open ? kNothingOpenSize : 0;
            } else if (none_open) {
                std::atomic_ref{cmd.result_code}.store(kNothingOpen, std::memory_order_relaxed);
            }
        }
        break;

    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::ORDER_BOOK_REQUEST:
        break;

    default:
        break;
    }
    return false;
}

void RiskEngine::write_funds_after(CoreCommand& cmd) const {
    // Not journaled: a replay writes them again.
    const UserProfile* profile = users_->find(cmd.uid);
    cmd.size = profile == nullptr ? 0 : profile->balance(cmd.symbol);
    cmd.reserve_bid_price = users_->withdrawal_held(cmd.uid, cmd.symbol);
}

CommandResultCode RiskEngine::hold_withdrawal(CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    if (profile->is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_SUSPENDED;
    }
    if (cmd.price <= 0) {
        return CommandResultCode::USER_MGMT_INVALID_AMOUNT;
    }
    if (const CommandResultCode id = users_->check_withdrawal_id(cmd.uid, cmd.order_id);
        id != CommandResultCode::SUCCESS) {
        return id;
    }
    // A losing position's collateral is not free to leave.
    std::int64_t left = 0;
    if (__builtin_sub_overflow(profile->balance(cmd.symbol), cmd.price, &left) || left < 0
        || left < -futures_deficit(*profile, cmd.symbol)) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF;
    }
    users_->hold_withdrawal(*profile, cmd.order_id, cmd.symbol, cmd.price);
    write_funds_after(cmd);
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::finish_withdrawal(CoreCommand& cmd, bool settle) {
    PendingWithdrawal done;
    const CommandResultCode code = users_->finish_withdrawal(cmd.uid, cmd.order_id, settle, done);
    if (code != CommandResultCode::SUCCESS) {
        return code;
    }
    // Only account and id are journaled; currency and amount come from the hold.
    cmd.symbol = done.currency;
    cmd.price = done.amount;
    write_funds_after(cmd);
    return CommandResultCode::SUCCESS;
}

bool RiskEngine::persist(std::int64_t snapshot_id, std::int64_t sequence, std::int64_t timestamp) {
    if (snapshots_ == nullptr) {
        return false;
    }
    // Memory only: the thread that asked for the snapshot stores it.
    return snapshots_->capture(snapshot_id, sequence, timestamp, SnapshotModule::RISK_ENGINE,
                               shard_.shard_id,
                               [this](BytesWriter& body) { write_snapshot(body); });
}

void RiskEngine::answer_query(CoreCommand& cmd) {
    const FrameWords words{cmd.order_id, cmd.price, cmd.reserve_bid_price, cmd.size, cmd.uid};
    const auto payload = query_assembler_.accept(cmd.user_cookie(), words, cmd.symbol == -1);
    if (!payload.has_value()) {
        return; // still arriving, or corrupt: matching reports either
    }

    const std::optional<ReportQuery> query = decode_report_query(*payload);
    if (!query.has_value()) {
        return;
    }

    const std::optional<std::vector<std::byte>> partial = process_report(*query);
    if (!partial.has_value()) {
        return;
    }

    // Shards attach sections concurrently, so the splice is a CAS.
    EventChain section;
    append_binary_events(report_pool_, section, shard_.shard_id, *partial);
    attach_section(cmd, report_pool_, section);
}

CommandResultCode RiskEngine::place_order_risk_check(const CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }

    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }

    if (profile->is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_SUSPENDED;
    }

    // Ahead of the risk switch: the book cannot represent these shapes either way.
    if (const CommandResultCode shape = validate_new_order(cmd, *spec);
        shape != CommandResultCode::SUCCESS) {
        return shape;
    }

    // Counted open for every placement let through; R2 uncounts it when the order ends.
    const CommandResultCode code = hold_new_order(cmd, *profile, *spec);
    if (code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
        profile->add_open_orders(1);
    }
    return code;
}

CommandResultCode RiskEngine::hold_new_order(const CoreCommand& cmd,
                                             UserProfile& profile,
                                             const CoreSymbolSpecification& spec_ref) {
    const CoreSymbolSpecification* spec = &spec_ref;
    if (!config_.risk_processing_enabled) {
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }

    // Not answered ahead of R2: R2 can debit margin users and position holders. Before the class
    // check, which reads the position.
    if (ahead_ && (spec->is_futures() || profile.has_positions())) [[unlikely]] {
        return CommandResultCode::NEW;
    }

    if (profile.account_class() != 0) [[unlikely]] {
        if (const CommandResultCode refused =
                account_class_check(profile, *spec, cmd.action, cmd.size, true);
            refused != CommandResultCode::SUCCESS) {
            return refused;
        }
    }

    if (spec->type == SymbolType::OPTION) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }

    if (spec->is_futures()) {
        if (!config_.margin_trading_enabled) {
            return CommandResultCode::RISK_MARGIN_TRADING_DISABLED;
        }
        // One test for an unflagged order; spot reduce-only was refused with the shape.
        if ((cmd.order_flags() & order_flags::kReduceOnly) != 0
            && !reduces_only(profile, *spec, cmd.action, cmd.size)) [[unlikely]] {
            return CommandResultCode::RISK_REDUCE_ONLY;
        }
        return place_margin_order(cmd.action, cmd.size, profile, *spec);
    }

    return place_exchange_order(cmd, profile, *spec);
}

bool RiskEngine::reduces_only(const UserProfile& profile,
                              const CoreSymbolSpecification& spec,
                              OrderAction action,
                              std::int64_t size) const {
    // As CLOSE_ONLY: the opposite open position, less this side's open orders, must cover it.
    const SymbolPositionRecord* position = profile.position(spec.symbol_id);
    if (position == nullptr) {
        return false;
    }
    const bool buys = action == OrderAction::BID;
    const std::int64_t signed_volume = position->signed_open_volume();
    const std::int64_t pending = buys ? position->pending_buy_size : position->pending_sell_size;
    const std::optional<std::int64_t> with_pending =
        checked_add(buys ? signed_volume : -signed_volume, pending);
    const std::optional<std::int64_t> worst =
        with_pending.has_value() ? checked_add(*with_pending, size) : std::nullopt;
    return worst.has_value() && *worst <= 0;
}

CommandResultCode RiskEngine::change_risk_check(const CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    // For a replace that adds nothing, this also tells the book to apply it only in place.
    if (profile->is_suspended()) {
        return CommandResultCode::USER_MGMT_USER_SUSPENDED;
    }
    if (!from_code<OrderAction>(to_code(cmd.action)).has_value()) {
        return CommandResultCode::INVALID_ORDER_TYPE;
    }
    const bool increase = cmd.command == OrderCommandType::INCREASE_ORDER;
    if (increase ? cmd.size <= 0 : cmd.price <= 0) {
        return increase ? CommandResultCode::INVALID_ORDER_SIZE
                        : CommandResultCode::INVALID_ORDER_PRICE;
    }
    const std::int64_t held = cmd.size > 0 ? cmd.size : 0;
    if (held == 0) {
        // From a cancel-only class the refusal tells the book to apply it only in place.
        return cancel_only(*profile) ? CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY
                                     : CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }
    if (!config_.risk_processing_enabled) {
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }
    if (ahead_ && (spec->is_futures() || profile->has_positions())) [[unlikely]] {
        return CommandResultCode::NEW;
    }
    if (profile->account_class() != 0) [[unlikely]] {
        // Judged as a placement of what it adds, not as a new order.
        if (const CommandResultCode refused =
                account_class_check(*profile, *spec, cmd.action, held, false);
            refused != CommandResultCode::SUCCESS) {
            return refused;
        }
    }
    if (spec->is_futures()) {
        if (!config_.margin_trading_enabled) {
            return CommandResultCode::RISK_MARGIN_TRADING_DISABLED;
        }
        return place_margin_order(cmd.action, held, *profile, *spec);
    }
    if (spec->type != SymbolType::CURRENCY_EXCHANGE_PAIR) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }

    // Held as a placement; the book checks the reserve price is the order's.
    const bool bid = cmd.action == OrderAction::BID;
    if (bid && cmd.reserve_bid_price <= 0) {
        return CommandResultCode::RISK_INVALID_RESERVE_BID_PRICE;
    }
    const std::optional<std::int64_t> amount =
        bid ? (checked_mul(cmd.reserve_bid_price, spec->quote_scale_k).has_value()
                   ? checked_lots(held, cmd.reserve_bid_price, spec->quote_scale_k,
                                  spec->taker_fee_at(cmd.reserve_bid_price))
                   : std::nullopt)
            : checked_mul(held, spec->base_scale_k);
    if (!amount.has_value()) {
        return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
    }
    const std::int32_t currency = bid ? spec->quote_currency : spec->base_currency;
    // Compared with the deficit's negation, which fits where a sum could wrap.
    const std::int64_t deficit = futures_deficit(*profile, currency);
    if (profile->add_to_balance(currency, -*amount) >= -deficit) {
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }
    profile->add_to_balance(currency, *amount);
    return CommandResultCode::RISK_NSF;
}

bool RiskEngine::cancel_only(const UserProfile& profile) const noexcept {
    return profile.account_class() != 0 && config_.risk_processing_enabled
           && classes_[profile.account_class()].mode == AccountMode::CANCEL_ONLY;
}

CommandResultCode RiskEngine::account_class_check(const UserProfile& profile,
                                                  const CoreSymbolSpecification& spec,
                                                  OrderAction action,
                                                  std::int64_t size,
                                                  bool new_order) const {
    const AccountClassRules& rules = classes_[profile.account_class()];
    if (((rules.groups >> spec.group) & 1U) == 0) {
        return CommandResultCode::RISK_SYMBOL_NOT_PERMITTED;
    }
    if (rules.mode == AccountMode::CANCEL_ONLY) {
        return CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY;
    }
    if (new_order && rules.max_open_orders != 0 && profile.open_orders() >= rules.max_open_orders) {
        return CommandResultCode::RISK_TOO_MANY_OPEN_ORDERS;
    }
    const bool close_only = rules.mode == AccountMode::CLOSE_ONLY;
    if (!close_only && rules.max_position == 0) {
        return CommandResultCode::SUCCESS;
    }
    if (!spec.is_futures()) {
        return close_only ? CommandResultCode::RISK_ACCOUNT_CLOSE_ONLY : CommandResultCode::SUCCESS;
    }
    // Worst case: the position, every open order on this side filled, and this one.
    const SymbolPositionRecord* position = profile.position(spec.symbol_id);
    const std::int64_t signed_volume = position != nullptr ? position->signed_open_volume() : 0;
    const bool buys = action == OrderAction::BID;
    const std::int64_t pending =
        position == nullptr ? 0 : (buys ? position->pending_buy_size : position->pending_sell_size);
    // An increase's size is only known positive, so the sum is checked; overflow exceeds any limit.
    const std::optional<std::int64_t> with_pending =
        checked_add(buys ? signed_volume : -signed_volume, pending);
    const std::optional<std::int64_t> worst =
        with_pending.has_value() ? checked_add(*with_pending, size) : std::nullopt;
    if (close_only && (!worst.has_value() || *worst > 0)) {
        return CommandResultCode::RISK_ACCOUNT_CLOSE_ONLY;
    }
    if (rules.max_position != 0 && (!worst.has_value() || *worst > rules.max_position)) {
        return CommandResultCode::RISK_POSITION_LIMIT;
    }
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::set_account_class(const CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    if (cmd.size < 0 || cmd.size >= static_cast<std::int64_t>(kAccountClasses)) {
        return CommandResultCode::RISK_INVALID_ACCOUNT_CLASS;
    }
    profile->set_account_class(static_cast<std::uint8_t>(cmd.size));
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::set_account_class_rules(const CoreCommand& cmd) {
    // Class 0 is fixed with no limits, so a placement skips the class check on one test.
    const std::int64_t word = cmd.reserve_bid_price;
    if (cmd.symbol < 1 || cmd.symbol >= static_cast<std::int32_t>(kAccountClasses) || cmd.size < 0
        || cmd.price < 0 || word < 0 || (word >> 8) > 10'000) {
        return CommandResultCode::RISK_INVALID_ACCOUNT_CLASS;
    }
    const std::optional<AccountMode> mode =
        from_code<AccountMode>(static_cast<std::int8_t>(word & 0xFF));
    if (!mode.has_value()) {
        return CommandResultCode::RISK_INVALID_ACCOUNT_CLASS;
    }
    classes_[static_cast<std::size_t>(cmd.symbol)] =
        AccountClassRules{.groups = static_cast<std::uint64_t>(cmd.order_id),
                          .max_open_orders = cmd.size,
                          .max_position = cmd.price,
                          .mode = *mode,
                          .fee_discount_bps = static_cast<std::int32_t>(word >> 8)};
    return CommandResultCode::SUCCESS;
}

std::int64_t RiskEngine::futures_deficit(const UserProfile& profile, std::int32_t currency) const {
    // A surplus is not counted: it would leave the balance negative for good.
    if (!config_.margin_trading_enabled || !profile.has_positions()) [[likely]] {
        return 0;
    }
    // Summed in 128 bits and saturated; never INT64_MIN, so its negation fits.
    wide::Int free = 0;
    profile.for_each_position([&](std::int32_t symbol_id, const SymbolPositionRecord& record) {
        if (record.currency != currency) {
            return;
        }
        const CoreSymbolSpecification* other_spec = symbols_->find(symbol_id);
        if (other_spec == nullptr) {
            return;
        }
        const MarginPerLot per_lot = margin_of(*other_spec);
        free += wide::Int{record.estimate_profit(per_lot, valuation(symbol_id))}
                - record.required_margin(per_lot);
    });
    return wide::saturate(std::min<wide::Int>(free, 0));
}

CommandResultCode RiskEngine::place_exchange_order(const CoreCommand& cmd,
                                                   UserProfile& profile,
                                                   const CoreSymbolSpecification& spec) {
    const std::int32_t currency =
        cmd.action == OrderAction::BID ? spec.quote_currency : spec.base_currency;

    std::int64_t hold = 0;

    if (cmd.action == OrderAction::BID) {
        if (is_budget_order(cmd)) {
            // A budget order's price is its total, so the reserve price must equal it.
            if (cmd.reserve_bid_price != cmd.price) {
                return CommandResultCode::RISK_INVALID_RESERVE_BID_PRICE;
            }
            hold = amount_bid_taker_fee_for_budget(cmd.size, cmd.price, spec);
        } else {
            // Reserving below the limit would let it trade at a price the hold never covered.
            if (cmd.reserve_bid_price < cmd.price
                || (cmd.order_type == OrderType::MARKET && cmd.reserve_bid_price <= 0)) {
                return CommandResultCode::RISK_INVALID_RESERVE_BID_PRICE;
            }
            // Pessimistic; the excess comes back at settlement, so a move needs no new hold.
            hold = amount_bid_taker_fee(cmd.size, cmd.reserve_bid_price, spec);
        }
    } else {
        // Proceeds must cover the fee or it never settles; the book floors MARKET/IOC_BUDGET asks.
        const bool covered =
            cmd.order_type == OrderType::MARKET || cmd.order_type == OrderType::IOC_BUDGET
            || (is_budget_order(cmd)
                    ? spec.fees_in_bps()
                          || cmd.price * spec.quote_scale_k >= cmd.size * spec.taker_fee
                    : ask_covers_fee(cmd.price, spec));
        if (!covered) {
            return CommandResultCode::RISK_ASK_PRICE_LOWER_THAN_FEE;
        }
        hold = amount_ask(cmd.size, spec);
    }

    // Taken speculatively and put back if it does not fit: the only brief negative balance.
    const std::int64_t deficit = futures_deficit(profile, currency);
    const std::int64_t new_balance = profile.add_to_balance(currency, -hold);
    if (new_balance >= -deficit) {
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }

    profile.add_to_balance(currency, hold);
    return CommandResultCode::RISK_NSF;
}

void RiskEngine::settle_command(const CoreCommand& cmd, const EventPoolView& pool) {
    EventRef chain = cmd.matcher_event;

    const bool has_trading_events =
        chain != kNoEvent && pool[chain].event_type != MatcherEventType::BINARY_EVENT;

    if (cmd.command == OrderCommandType::SETTLE_SYMBOL
        || cmd.command == OrderCommandType::DELEVERAGE) [[unlikely]] {
        // Only what matching carried out: a refusal anywhere leaves its own code.
        const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
        if (spec == nullptr || cmd.result_code != CommandResultCode::SUCCESS) {
            return;
        }
        if (cmd.command == OrderCommandType::DELEVERAGE) {
            if (has_trading_events) {
                settle_deleverage(cmd, pool, *spec);
            }
            return;
        }
        if (has_trading_events) {
            release_removed(pool, chain, *spec);
        }
        settle_positions(cmd, *spec);
        return;
    }

    if (!has_trading_events && cmd.market_data() == nullptr) {
        return;
    }

    // A lone REDUCE or REJECT touches only the command's own user, so other shards skip it.
    bool settles = has_trading_events;
    if (settles && !shard_.owns(cmd.uid) && cmd.command != OrderCommandType::LIQUIDATE) {
        const MatcherTradeEvent& head = pool[chain];
        if (head.next == kNoEvent
            && (head.event_type == MatcherEventType::REDUCE
                || head.event_type == MatcherEventType::REJECT)) {
            if (cmd.market_data() == nullptr) {
                return;
            }
            settles = false;
        }
    }

    if (cmd.command == OrderCommandType::CANCEL_ACCOUNT_ORDERS
        || cmd.command == OrderCommandType::END_OF_DAY) {
        if (settles) {
            for (EventRef ref = chain; ref != kNoEvent; ref = pool[ref].next) {
                const MatcherTradeEvent& ev = pool[ref];
                if (const CoreSymbolSpecification* own = symbols_->find(ev.section)) {
                    release_one(ev, *own);
                }
            }
        }
        return;
    }

    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return;
    }

    if (settles
        && (cmd.command == OrderCommandType::CANCEL_ALL_ORDERS
            || cmd.command == OrderCommandType::CANCEL_SYMBOL_ORDERS
            || cmd.command == OrderCommandType::TIME_TICK)) {
        // A tick that ends an auction uncrosses after its expiries: those trades have takers.
        if (const EventRef rest = release_removed(pool, chain, *spec); rest != kNoEvent) {
            settle_released_stops(cmd, pool, rest, *spec);
        }
    } else if (settles) {
        settle_segments(cmd, pool, chain, *spec);
        if (cmd.command == OrderCommandType::LIQUIDATE) {
            charge_liquidation_fee(cmd, pool, *spec);
            cover_deficit(cmd, *spec);
        }
    }

    // Not from a book request: queries are not journaled, so a replay would diverge.
    if (cmd.market_data() != nullptr && config_.margin_trading_enabled
        && cmd.command != OrderCommandType::ORDER_BOOK_REQUEST) {
        const L2MarketData& l2 = *cmd.market_data();
        LastPrice price;
        price.ask_price = l2.best_ask_price().value_or(std::numeric_limits<std::int64_t>::max());
        // An empty side means no market, not a stale price.
        price.bid_price = l2.best_bid_price().value_or(0);
        last_prices_.update(cmd.symbol, price);
    }
}

namespace {

/// Two REJECT reasons say "completed" but leave the order resting.
[[nodiscard]] [[gnu::always_inline]] inline bool ends_taker(const MatcherTradeEvent& ev) noexcept {
    return ev.active_order_completed
           && !(ev.event_type == MatcherEventType::REJECT
                && (ev.reason == RejectReason::NOT_APPLIED || ev.reason == RejectReason::REPLACED));
}

[[nodiscard]] [[gnu::always_inline]] inline bool segment_ends(const EventPoolView& pool,
                                                              EventRef ref) noexcept {
    return ref == kNoEvent || ends_stretch(pool[ref].event_type);
}

/// Spot settlement only credits: `pre_process_ahead` relies on it.
[[gnu::always_inline]] inline void credit(UserProfile& profile,
                                          std::int32_t currency,
                                          std::int64_t amount) {
    assert(amount >= 0 && "a spot settlement debited a balance");
    profile.add_to_balance(currency, amount);
}

} // namespace

EventRef RiskEngine::settle_segment(const CoreCommand& cmd,
                                    const EventPoolView& pool,
                                    EventRef chain,
                                    const CoreSymbolSpecification& spec,
                                    bool counted) {
    if (!spec.is_spot()) {
        return settle_margin(cmd, pool, chain, spec, counted);
    }

    const bool taker_sells = cmd.action == OrderAction::ASK;
    UserProfile* taker = taker_profile(cmd.uid);
    bool taker_done = false;

    // At most one REJECT or REDUCE occurs, always first in its segment.
    const MatcherEventType head_type = pool[chain].event_type;
    if (head_type == MatcherEventType::REJECT || head_type == MatcherEventType::REDUCE) {
        if (taker != nullptr) {
            release_reject_or_reduce(cmd, pool[chain], spec, taker_sells,
                                     !segment_ends(pool, pool[chain].next), *taker);
        }
        taker_done = ends_taker(pool[chain]);
        chain = pool[chain].next;
    }

    if (!segment_ends(pool, chain)) {
        const SettledTrades settled = taker_sells ? settle_taker_sell(pool, chain, spec, taker)
                                                  : settle_taker_buy(cmd, pool, chain, spec, taker);
        chain = settled.end;
        taker_done = taker_done || settled.taker_done;
    }
    if (taker_done && counted && taker != nullptr) {
        taker->add_open_orders(-1);
    }
    return chain;
}

void RiskEngine::settle_segments(const CoreCommand& cmd,
                                 const EventPoolView& pool,
                                 EventRef chain,
                                 const CoreSymbolSpecification& spec) {
    // A liquidation's order is the only taker R1 did not count as open.
    const bool counted = cmd.command != OrderCommandType::LIQUIDATE;
    const EventRef stop =
        segment_ends(pool, chain) ? chain : settle_segment(cmd, pool, chain, spec, counted);
    if (stop != kNoEvent) {
        settle_released_stops(cmd, pool, stop, spec);
    }
}

void RiskEngine::settle_released_stops(const CoreCommand& cmd,
                                       const EventPoolView& pool,
                                       EventRef stop,
                                       const CoreSymbolSpecification& spec) {
    CoreCommand taker{};
    while (stop != kNoEvent) {
        const MatcherTradeEvent& marker = pool[stop];
        if (marker.event_type == MatcherEventType::STATUS_CHANGED) {
            stop = marker.next;
            continue;
        }
        // Settling needs only owner and side (amounts are on the events); it was counted open.
        taker = CoreCommand{};
        taker.command = OrderCommandType::PLACE_ORDER;
        taker.order_type = OrderType::GTC;
        taker.symbol = cmd.symbol;
        taker.uid = marker.matched_order_uid;
        taker.action = marker_side(marker.event_type);
        const EventRef start = marker.next;
        stop = segment_ends(pool, start) ? start : settle_segment(taker, pool, start, spec, true);
    }
}

EventRef RiskEngine::release_removed(const EventPoolView& pool,
                                     EventRef chain,
                                     const CoreSymbolSpecification& spec) {
    for (EventRef ref = chain; ref != kNoEvent; ref = pool[ref].next) {
        if (ends_stretch(pool[ref].event_type)) [[unlikely]] {
            return ref;
        }
        release_one(pool[ref], spec);
    }
    return kNoEvent;
}

void RiskEngine::release_one(const MatcherTradeEvent& ev, const CoreSymbolSpecification& spec) {
    UserProfile* owner = taker_profile(ev.matched_order_uid);
    if (owner == nullptr) {
        return;
    }
    owner->add_open_orders(-1);
    const bool was_bid = removes_bid(ev.event_type);

    if (spec.is_spot()) {
        if (was_bid) {
            credit(*owner, spec.quote_currency,
                   amount_bid_taker_fee(ev.size, ev.bidder_hold_price, spec));
        } else {
            credit(*owner, spec.base_currency, amount_ask(ev.size, spec));
        }
        return;
    }

    SymbolPositionRecord* position = owner->position(spec.symbol_id);
    if (position == nullptr) {
        return;
    }
    position->pending_release(was_bid ? OrderAction::BID : OrderAction::ASK, ev.size);
    if (position->is_empty()) {
        remove_position(*owner, *position);
    }
}

void RiskEngine::release_reject_or_reduce(const CoreCommand& cmd,
                                          const MatcherTradeEvent& event,
                                          const CoreSymbolSpecification& spec,
                                          bool taker_sells,
                                          bool trades_follow,
                                          UserProfile& taker) {
    if (taker_sells) {
        // A seller held base currency per lot, independent of price.
        credit(taker, spec.base_currency, amount_ask(event.size, spec));
    } else if (is_budget_order(cmd)) {
        // One total was held: all back if refused whole; trades after (IOC_BUDGET) return the rest.
        if (!trades_follow) {
            credit(taker, spec.quote_currency,
                   amount_bid_taker_fee_for_budget(event.size, event.price, spec));
        }
    } else {
        // Mirrors the hold exactly: reserve price (carried on the event) and taker fee.
        credit(taker, spec.quote_currency,
               amount_bid_taker_fee(event.size, event.bidder_hold_price, spec));
    }
}

RiskEngine::SettledTrades RiskEngine::settle_taker_sell(const EventPoolView& pool,
                                                        EventRef first_trade,
                                                        const CoreSymbolSpecification& spec,
                                                        UserProfile* taker) {
    bool taker_done = false;
    std::int64_t taker_size_price = 0;
    std::int64_t taker_fee = 0; // before the class discount, taken once on the sum
    std::int64_t maker_fees = 0;

    EventRef ref = first_trade;
    for (; !segment_ends(pool, ref); ref = pool[ref].next) {
        const MatcherTradeEvent& ev = pool[ref];

        if (ev.event_type == MatcherEventType::SELF_TRADE_CANCEL) {
            // The seller's own resting bid was removed; its hold comes back to the taker.
            if (taker != nullptr) {
                credit(*taker, spec.quote_currency,
                       amount_bid_taker_fee(ev.size, ev.bidder_hold_price, spec));
                taker->add_open_orders(-1);
            }
            continue;
        }

        if (taker != nullptr) {
            taker_size_price += ev.size * ev.price;
            taker_fee += ev.size * spec.taker_fee_at(ev.price);
        }
        taker_done = taker_done || ends_taker(ev);

        if (shard_.owns(ev.matched_order_uid)) {
            UserProfile& maker = users_->get_or_create_suspended(ev.matched_order_uid);
            const std::int64_t price_diff = ev.bidder_hold_price - ev.price;
            const std::int64_t maker_fee =
                charged_fee(maker, ev.size * spec.maker_fee_at(ev.price));
            credit(maker, spec.quote_currency,
                   ev.size
                           * (price_diff * spec.quote_scale_k
                              + spec.taker_fee_at(ev.bidder_hold_price))
                       - maker_fee);
            credit(maker, spec.base_currency, amount_ask(ev.size, spec));
            maker_fees += maker_fee;
            if (ev.matched_order_completed) {
                maker.add_open_orders(-1);
            }
        }
    }

    std::int64_t taker_charged = 0;
    if (taker != nullptr) {
        taker_charged = charged_fee(*taker, taker_fee);
        credit(*taker, spec.quote_currency, taker_size_price * spec.quote_scale_k - taker_charged);
    }

    // Partial: fee income lands on whichever shards own the two sides.
    fees_[spec.quote_currency] += taker_charged + maker_fees;
    return SettledTrades{.end = ref, .taker_done = taker_done};
}

RiskEngine::SettledTrades RiskEngine::settle_taker_buy(const CoreCommand& cmd,
                                                       const EventPoolView& pool,
                                                       EventRef first_trade,
                                                       const CoreSymbolSpecification& spec,
                                                       UserProfile* taker) {
    bool taker_done = false;
    std::int64_t taker_size = 0;
    std::int64_t taker_size_price_sum = 0;
    std::int64_t taker_size_price_held_sum = 0;
    std::int64_t taker_fee = 0; // at the trades' prices, before the class discount
    std::int64_t taker_fee_held = 0; // at the prices held at
    std::int64_t maker_fees = 0;
    // A budget order's hold is its total, known without summing.
    const bool budget = is_budget_order(cmd);

    EventRef ref = first_trade;
    for (; !segment_ends(pool, ref); ref = pool[ref].next) {
        const MatcherTradeEvent& ev = pool[ref];

        if (ev.event_type == MatcherEventType::SELF_TRADE_CANCEL) {
            // The buyer's own resting ask was removed; its base comes back.
            if (taker != nullptr) {
                credit(*taker, spec.base_currency, amount_ask(ev.size, spec));
                taker->add_open_orders(-1);
            }
            continue;
        }

        if (taker != nullptr) {
            taker_size_price_sum += ev.size * ev.price;
            taker_size += ev.size;
            taker_fee += ev.size * spec.taker_fee_at(ev.price);
            if (!budget) {
                taker_size_price_held_sum += ev.size * ev.bidder_hold_price;
                taker_fee_held += ev.size * spec.taker_fee_at(ev.bidder_hold_price);
            }
        }
        taker_done = taker_done || ends_taker(ev);

        if (shard_.owns(ev.matched_order_uid)) {
            UserProfile& maker = users_->get_or_create_suspended(ev.matched_order_uid);
            const std::int64_t maker_fee =
                charged_fee(maker, ev.size * spec.maker_fee_at(ev.price));
            credit(maker, spec.quote_currency, amount_bid(ev.size, ev.price, spec) - maker_fee);
            maker_fees += maker_fee;
            if (ev.matched_order_completed) {
                maker.add_open_orders(-1);
            }
        }
    }

    std::int64_t taker_charged = 0;
    if (taker != nullptr) {
        if (budget) {
            // The refund is measured against the one total and fee bound held.
            taker_size_price_held_sum = cmd.price;
            taker_fee_held = spec.budget_fee_hold(cmd.size, cmd.price);
        }

        // With per-lot fees and no discount the fee terms cancel.
        taker_charged = charged_fee(*taker, taker_fee);
        credit(*taker, spec.quote_currency,
               (taker_size_price_held_sum - taker_size_price_sum) * spec.quote_scale_k
                   + (taker_fee_held - taker_charged));
        credit(*taker, spec.base_currency, amount_ask(taker_size, spec));
    }

    fees_[spec.quote_currency] += taker_charged + maker_fees;
    return SettledTrades{.end = ref, .taker_done = taker_done};
}

CommandResultCode RiskEngine::apply_binary_command(std::span<const std::byte> payload) {
    const std::optional<DecodedBinaryCommand> decoded = decode_binary_command(payload);
    if (!decoded.has_value()) {
        return CommandResultCode::BINARY_COMMAND_FAILED;
    }

    if (decoded->type == BinaryCommandType::ADD_SYMBOLS) {
        for (const CoreSymbolSpecification& spec : decoded->add_symbols.symbols) {
            if (spec.type == SymbolType::OPTION) {
                continue; // skipped as matching skips it
            }
            if (spec.is_futures() && !config_.margin_trading_enabled) {
                continue;
            }
            if (!spec.is_consistent()) {
                continue; // would refund a maker more than was ever held
            }
            static_cast<void>(symbols_->add_symbol(spec));
        }
        return CommandResultCode::SUCCESS;
    }

    for (const AddAccountsCommand::Account& account : decoded->add_accounts.accounts) {
        if (!shard_.owns(account.uid)) {
            continue;
        }
        // Skipped, not merged, so a re-sent load cannot double a balance.
        if (users_->find(account.uid) != nullptr) {
            continue;
        }
        if (users_->add_user(account.uid) != CommandResultCode::SUCCESS) {
            continue;
        }
        for (const auto& [currency, balance] : account.balances) {
            static_cast<void>(users_->load_balance(account.uid, currency, balance));
        }
    }

    return CommandResultCode::SUCCESS;
}

std::optional<std::vector<std::byte>> RiskEngine::process_report(const ReportQuery& query) const {
    switch (query.type) {
    case ReportType::STATE_HASH: {
        // Keyed by shard so hashes cannot collide in the merge.
        StateHashReport report;
        report.hashes[{shard_.shard_id, 0}] = symbols_->state_hash();
        report.hashes[{shard_.shard_id, 1}] = users_->state_hash();
        report.hashes[{shard_.shard_id, 2}] = state_hash();
        return serialize(report);
    }

    case ReportType::SINGLE_USER_REPORT: {
        SingleUserReport report;
        report.uid = query.uid;

        const UserProfile* profile = users_->find(query.uid);
        if (profile != nullptr) {
            report.found = true;
            report.status = profile->status();
            profile->for_each_account([&](std::int32_t currency, std::int64_t amount) {
                report.balances[currency] = amount;
            });
            profile->for_each_position([&](std::int32_t, const SymbolPositionRecord& position) {
                report.positions.push_back(position);
            });
            std::ranges::sort(report.positions,
                              [](const SymbolPositionRecord& a, const SymbolPositionRecord& b) {
                                  return a.symbol < b.symbol;
                              });
            users_->for_each_withdrawal_of(query.uid, [&report](const PendingWithdrawal& hold) {
                report.withdrawals.push_back(hold);
            });
        }
        return serialize(report);
    }

    case ReportType::FUTURES_RISK:
        return serialize(futures_risk());

    case ReportType::TOTAL_CURRENCY_BALANCE: {
        TotalCurrencyBalanceReport report;

        users_->for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_account([&](std::int32_t currency, std::int64_t amount) {
                report.account_balances[currency] += amount;
            });
            profile.for_each_position(
                [&](std::int32_t symbol_id, const SymbolPositionRecord& position) {
                    const CoreSymbolSpecification* spec = symbols_->find(symbol_id);
                    if (spec == nullptr) {
                        return;
                    }
                    report.positions_value[position.currency] +=
                        position.estimate_profit(*spec, mark_for(symbol_id));

                    if (position.direction == PositionDirection::LONG) {
                        report.open_interest_long[symbol_id] += position.open_volume;
                    } else if (position.direction == PositionDirection::SHORT) {
                        report.open_interest_short[symbol_id] += position.open_volume;
                    }
                });
        });

        users_->for_each_adjustment([&](std::int32_t currency, std::int64_t amount) {
            report.adjustments[currency] += amount;
        });
        users_->for_each_suspend([&](std::int32_t currency, std::int64_t amount) {
            report.suspends[currency] += amount;
        });
        users_->for_each_withdrawal([&](std::int64_t, const PendingWithdrawal& hold) {
            report.withdrawal_holds[hold.currency] += hold.amount;
        });
        for (const auto& [currency, amount] : fees_) {
            report.fees[currency] += amount;
        }
        for (const auto& [currency, amount] : insurance_) {
            report.insurance[currency] += amount;
        }
        return serialize(report);
    }
    }
    return std::nullopt;
}

FuturesRiskReport RiskEngine::futures_risk() const {
    FuturesRiskReport report;
    users_->for_each_profile([&](std::int64_t uid, const UserProfile& profile) {
        if (!profile.has_positions() || !shard_.owns(uid)) {
            return;
        }
        std::map<std::int32_t, AccountMargin> margins;
        profile.for_each_position([&](std::int32_t symbol_id, const SymbolPositionRecord& record) {
            const CoreSymbolSpecification* spec = symbols_->find(symbol_id);
            if (spec == nullptr || !spec->is_futures()
                || record.direction == PositionDirection::EMPTY) {
                return;
            }
            const auto [at, fresh] = margins.try_emplace(record.currency);
            if (fresh) {
                at->second = account_margin(profile, record.currency);
            }
            const AccountMargin& margin = at->second;
            if (margin.equity < margin.maintenance) {
                report.candidates.push_back({.uid = uid,
                                             .symbol = symbol_id,
                                             .currency = record.currency,
                                             .equity = margin.equity,
                                             .maintenance = margin.maintenance,
                                             .direction = record.direction,
                                             .open_volume = record.open_volume});
            }
            // A ranking only, so floating point is fine.
            const std::int64_t mark = mark_price(symbol_id);
            if (mark == 0) {
                return;
            }
            const double value =
                static_cast<double>(record.open_volume) * static_cast<double>(mark);
            const double cost = std::max(static_cast<double>(record.open_price_sum), 1.0);
            const double profit =
                static_cast<double>(multiplier(record.direction)) * (value - cost);
            if (profit <= 0.0) {
                return;
            }
            const double leverage = value / std::max(static_cast<double>(margin.equity), 1.0);
            const double score = std::min(profit / cost * leverage * 1e6, 9e18);
            report.ranked.push_back({.uid = uid,
                                     .symbol = symbol_id,
                                     .direction = record.direction,
                                     .open_volume = record.open_volume,
                                     .score = static_cast<std::int64_t>(score)});
        });
    });
    FuturesRiskReport ordered;
    ordered.merge(report);
    std::vector<FuturesRiskReport::Ranked> kept;
    for (std::size_t i = 0, run = 0; i < ordered.ranked.size(); ++i) {
        const bool same = i > 0 && ordered.ranked[i].symbol == ordered.ranked[i - 1].symbol
                          && ordered.ranked[i].direction == ordered.ranked[i - 1].direction;
        run = same ? run + 1 : 0;
        if (run < FuturesRiskReport::kRankedPerSide) {
            kept.push_back(ordered.ranked[i]);
        }
    }
    ordered.ranked = std::move(kept);
    for (const auto& [currency, amount] : insurance_) {
        ordered.insurance[currency] += amount;
    }
    // A desk starting after a restart or promotion seeds its marks from here.
    for (const auto& [symbol, price] : mark_prices_) {
        if (price > 0) {
            ordered.marks[symbol] = price;
        }
    }
    return ordered;
}

LastPrice RiskEngine::mark_for(std::int32_t symbol_id) const {
    // One price for both sides so positions sum to zero; `estimate_profit`'s is asymmetric.
    const LastPrice cached = last_prices_.get(symbol_id);
    const std::int64_t mark =
        cached.has_bid() && cached.has_ask() ? (cached.bid_price + cached.ask_price) / 2 : 1;
    return LastPrice{.ask_price = mark, .bid_price = mark};
}

CommandResultCode RiskEngine::place_margin_order(OrderAction action,
                                                 std::int64_t size,
                                                 UserProfile& profile,
                                                 const CoreSymbolSpecification& spec) {
    SymbolPositionRecord& position = profile.open_position(spec.symbol_id, spec.quote_currency);
    if (!position.can_hold(action, size)) {
        if (position.is_empty()) {
            static_cast<void>(profile.remove_position(spec.symbol_id));
        }
        return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
    }

    // Margin in bps of a mark nobody has set: added exposure waits for one.
    if (spec.initial_margin_bps != 0 && mark_price(spec.symbol_id) == 0
        && position.required_margin_for_order(MarginPerLot{.buy = 1, .sell = 1}, action, size)
               .has_value()) {
        if (position.is_empty()) {
            static_cast<void>(profile.remove_position(spec.symbol_id));
        }
        return CommandResultCode::RISK_NO_MARK_PRICE;
    }
    // An open position with no price waits for one; a flat account is judged at fixed margins.
    if (position.direction != PositionDirection::EMPTY && mark_price(spec.symbol_id) == 0
        && trade_price(spec.symbol_id) == 0
        && position.required_margin_for_order(MarginPerLot{.buy = 1, .sell = 1}, action, size)
               .has_value()) {
        return CommandResultCode::RISK_NO_MARK_PRICE;
    }
    const MarginPerLot per_lot = margin_of(spec);
    const std::optional<std::int64_t> new_required =
        position.required_margin_for_order(per_lot, action, size);

    if (!new_required.has_value()) {
        // No added exposure: closing never needs margin.
        position.pending_hold(action, size);
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }

    // Other positions only: the traded one's profit is added below, its margin is `new_required`.
    // 128 bits: each term is saturated and the sum may pass 64 bits.
    wide::Int free_margin_other_symbols = 0;
    profile.for_each_position([&](std::int32_t symbol_id, const SymbolPositionRecord& record) {
        if (symbol_id == spec.symbol_id) {
            return;
        }
        if (record.currency != spec.quote_currency) {
            return; // a position settled in another currency cannot help here
        }
        const CoreSymbolSpecification* other_spec = symbols_->find(symbol_id);
        if (other_spec == nullptr) {
            return;
        }
        const MarginPerLot other_per_lot = margin_of(*other_spec);
        free_margin_other_symbols +=
            wide::Int{record.estimate_profit(other_per_lot, valuation(symbol_id))}
            - record.required_margin(other_per_lot);
    });

    const wide::Int available = wide::Int{profile.balance(position.currency)}
                                + position.estimate_profit(per_lot, valuation(spec.symbol_id))
                                + free_margin_other_symbols;

    if (*new_required <= available) {
        position.pending_hold(action, size);
        return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    }

    // The lookup above may have created an empty record.
    if (position.is_empty()) {
        static_cast<void>(profile.remove_position(spec.symbol_id));
    }
    return CommandResultCode::RISK_NSF;
}

EventRef RiskEngine::settle_margin(const CoreCommand& cmd,
                                   const EventPoolView& pool,
                                   EventRef chain,
                                   const CoreSymbolSpecification& spec,
                                   bool counted) {
    UserProfile* taker = taker_profile(cmd.uid);
    bool taker_done = false;
    std::int64_t traded_at = 0;

    EventRef ref = chain;
    for (; !segment_ends(pool, ref); ref = pool[ref].next) {
        const MatcherTradeEvent& ev = pool[ref];
        if (ev.event_type == MatcherEventType::TRADE) {
            traded_at = ev.price;
        }

        if (taker != nullptr
            && (ev.event_type == MatcherEventType::SELF_TRADE_CANCEL
                || is_removal(ev.event_type))) {
            taker->add_open_orders(-1);
        } else {
            taker_done = taker_done || ends_taker(ev);
        }

        // Re-fetched per event: settling the maker can remove it when the taker trades with itself.
        SymbolPositionRecord* taker_pos =
            taker != nullptr ? taker->position(spec.symbol_id) : nullptr;
        if (taker_pos != nullptr) {
            if (ev.event_type == MatcherEventType::TRADE) {
                const std::int64_t opened =
                    taker_pos->update_for_margin_trade(cmd.action, ev.size, ev.price);
                // Charged on newly opened size only: closing is free.
                const std::int64_t fee = charged_fee(*taker, opened * spec.taker_fee_at(ev.price));
                taker->add_to_balance(spec.quote_currency, -fee);
                fees_[spec.quote_currency] += fee;
            } else if (ev.event_type == MatcherEventType::SELF_TRADE_CANCEL) {
                taker_pos->pending_release(opposite(cmd.action), ev.size);
            } else if (ev.event_type == MatcherEventType::MASS_CANCEL_ASK
                       || ev.event_type == MatcherEventType::MASS_CANCEL_BID) {
                taker_pos->pending_release(ev.event_type == MatcherEventType::MASS_CANCEL_ASK
                                               ? OrderAction::ASK
                                               : OrderAction::BID,
                                           ev.size);
            } else {
                // A rejection or reduction releases reserved exposure, not money.
                taker_pos->pending_release(cmd.action, ev.size);
            }

            if (taker_pos->is_empty()) {
                remove_position(*taker, *taker_pos);
            }
        }

        if (ev.event_type != MatcherEventType::TRADE || !shard_.owns(ev.matched_order_uid)) {
            continue;
        }

        UserProfile& maker = users_->get_or_create_suspended(ev.matched_order_uid);
        if (ev.matched_order_completed) {
            maker.add_open_orders(-1);
        }
        SymbolPositionRecord* maker_pos = maker.position(spec.symbol_id);
        if (maker_pos == nullptr) {
            continue;
        }

        const std::int64_t opened =
            maker_pos->update_for_margin_trade(opposite(cmd.action), ev.size, ev.price);
        const std::int64_t fee = charged_fee(maker, opened * spec.maker_fee_at(ev.price));
        maker.add_to_balance(spec.quote_currency, -fee);
        fees_[spec.quote_currency] += fee;

        if (maker_pos->is_empty()) {
            remove_position(maker, *maker_pos);
        }
    }
    if (taker_done && counted && taker != nullptr) {
        taker->add_open_orders(-1);
    }
    // Every shard sees every book trade in command order, so the price is identical on each.
    // Deleveraging trades (at a bankruptcy price) do not come here.
    if (traded_at != 0) {
        trade_prices_[spec.symbol_id] = traded_at;
    }
    return ref;
}

CommandResultCode RiskEngine::set_mark_price(const CoreCommand& cmd) {
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    if (!spec->is_futures()) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }
    if (cmd.price <= 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    mark_prices_[cmd.symbol] = cmd.price;
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::pay_into_insurance(const CoreCommand& cmd) {
    if (cmd.price <= 0) {
        // Pay-in only: the fund is spread over shards, so none can judge a withdrawal.
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF;
    }
    if (cmd.order_id == insurance_transactions_) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
    }
    if (cmd.order_id < insurance_transactions_) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY;
    }
    // Neither the fund nor its counter entry may wrap.
    const auto held = insurance_.find(cmd.symbol);
    std::int64_t fund = 0;
    std::int64_t counter = 0;
    if (__builtin_add_overflow(held == insurance_.end() ? 0 : held->second, cmd.price, &fund)
        || __builtin_sub_overflow(users_->adjustments(cmd.symbol), cmd.price, &counter)) {
        return CommandResultCode::ORDER_AMOUNT_OVERFLOW;
    }
    insurance_transactions_ = cmd.order_id;
    insurance_[cmd.symbol] = fund;
    users_->record_insurance_payment(cmd.symbol, cmd.price);
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::liquidation_check(CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    if (cmd.price < 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    if (!spec->is_futures() || spec->maintenance_margin_bps == 0) {
        return CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    }
    if (mark_price(cmd.symbol) == 0) {
        return CommandResultCode::RISK_NO_MARK_PRICE;
    }
    SymbolPositionRecord* position = profile->position(cmd.symbol);
    if (position == nullptr || position->direction == PositionDirection::EMPTY) {
        return CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    }

    const AccountMargin margin = account_margin(*profile, position->currency);
    if (margin.equity >= margin.maintenance) {
        return CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    }

    // Fewest lots restoring opening margin, others at maintenance; all once the equity is gone.
    const std::int64_t at = mark_price(cmd.symbol);
    const std::int64_t own_maintenance = wide::saturate(
        wide::Int{position->open_volume} * spec->maintenance_per_lot(position->direction, at));
    const wide::Int room =
        wide::Int{margin.equity} - (wide::Int{margin.maintenance} - own_maintenance);
    const std::int64_t per_lot = spec->margin_per_lot(at).on(position->direction);
    std::int64_t size = position->open_volume;
    if (room > 0 && per_lot > 0) {
        size -= static_cast<std::int64_t>(
            std::min<wide::Int>(room / per_lot, position->open_volume - 1));
    }

    // Unjournaled fields, so the journal stage reading the slot concurrently never sees them
    // change; a replay derives them again.
    cmd.action =
        position->direction == PositionDirection::LONG ? OrderAction::ASK : OrderAction::BID;
    cmd.size = size;
    position->pending_hold(cmd.action, cmd.size);
    return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
}

RiskEngine::AccountMargin RiskEngine::account_margin(const UserProfile& profile,
                                                     std::int32_t currency) const {
    // Margin is shared across the currency's positions; summed in 128 bits and saturated.
    wide::Int equity = profile.balance(currency);
    wide::Int maintenance = 0;
    profile.for_each_position([&](std::int32_t symbol_id, const SymbolPositionRecord& record) {
        if (record.currency != currency) {
            return;
        }
        const CoreSymbolSpecification* record_spec = symbols_->find(symbol_id);
        if (record_spec == nullptr) {
            return;
        }
        const std::int64_t at = mark_price(symbol_id);
        equity += record.estimate_profit(record_spec->margin_per_lot(at), valuation(symbol_id));
        maintenance += wide::saturate(wide::Int{record.open_volume}
                                      * record_spec->maintenance_per_lot(record.direction, at));
    });
    return AccountMargin{.equity = wide::saturate(equity),
                         .maintenance = wide::saturate(maintenance)};
}

namespace {

__extension__ typedef __int128 Wide;

[[nodiscard]] std::int64_t saturate(Wide value) noexcept {
    constexpr Wide kMost = std::numeric_limits<std::int64_t>::max();
    return static_cast<std::int64_t>(std::clamp(value, -kMost, kMost));
}

[[nodiscard]] Wide ceil_div(Wide a, Wide b) noexcept {
    return a >= 0 ? (a + b - 1) / b : -((-a) / b);
}
[[nodiscard]] Wide floor_div(Wide a, Wide b) noexcept {
    return a >= 0 ? a / b : -((-a + b - 1) / b);
}

constexpr std::int64_t kFundingRateOne = 100'000'000;

/// A flat record kept alive by pending lots would otherwise hide its loss from the fund.
void realise_closed(UserProfile& profile, SymbolPositionRecord& position) {
    if (position.direction == PositionDirection::EMPTY) {
        profile.add_to_balance(position.currency, position.profit);
        position.profit = 0;
    }
}

} // namespace

CommandResultCode RiskEngine::deleverage_check(CoreCommand& cmd) {
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return CommandResultCode::AUTH_INVALID_USER;
    }
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    if (!spec->is_futures()) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }
    if (cmd.order_id == cmd.uid) {
        return CommandResultCode::RISK_NO_COUNTERPARTY;
    }
    const std::int64_t mark = mark_price(cmd.symbol);
    if (mark == 0) {
        return CommandResultCode::RISK_NO_MARK_PRICE;
    }
    const SymbolPositionRecord* position = profile->position(cmd.symbol);
    if (position == nullptr || position->direction == PositionDirection::EMPTY) {
        return CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    }
    const AccountMargin margin = account_margin(*profile, position->currency);
    if (margin.equity >= margin.maintenance) {
        return CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    }

    // Where equity is zero, rounded so it does not end below.
    const bool is_long = position->direction == PositionDirection::LONG;
    const Wide volume = position->open_volume;
    const Wide price = is_long ? Wide{mark} + ceil_div(-Wide{margin.equity}, volume)
                               : Wide{mark} + floor_div(Wide{margin.equity}, volume);

    // Unjournaled fields, as for a liquidation.
    cmd.action = is_long ? OrderAction::ASK : OrderAction::BID;
    cmd.size = position->open_volume;
    cmd.price = std::max<std::int64_t>(saturate(price), 1);
    return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
}

void RiskEngine::deleverage_counterparty(CoreCommand& cmd) const {
    const UserProfile* profile = users_->find(cmd.order_id);
    const SymbolPositionRecord* position =
        profile == nullptr ? nullptr : profile->position(cmd.symbol);
    cmd.reserve_bid_price = position == nullptr ? 0 : position->signed_open_volume();
}

CommandResultCode RiskEngine::apply_funding(const CoreCommand& cmd) {
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    if (!spec->is_futures()) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }
    if (cmd.price < -kFundingRateOne || cmd.price > kFundingRateOne) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    const auto last = funding_numbers_.find(cmd.symbol);
    const std::int64_t done = last == funding_numbers_.end() ? 0 : last->second;
    if (cmd.order_id == done) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
    }
    if (cmd.order_id < done) {
        return CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY;
    }
    const std::int64_t mark = mark_price(cmd.symbol);
    if (mark == 0) {
        return CommandResultCode::RISK_NO_MARK_PRICE;
    }
    funding_numbers_[cmd.symbol] = cmd.order_id;

    std::vector<std::int64_t> holders;
    users_->for_each_profile([&](std::int64_t uid, const UserProfile& profile) {
        const SymbolPositionRecord* position = profile.position(cmd.symbol);
        if (shard_.owns(uid) && position != nullptr && position->open_volume != 0) {
            holders.push_back(uid);
        }
    });
    // Rounded against the account, remainder to the fund; split at the rate's unit to fit 128 bits.
    Wide to_fund = 0;
    for (const std::int64_t uid : holders) {
        UserProfile* profile = users_->find(uid);
        const Wide value = Wide{profile->position(cmd.symbol)->signed_open_volume()} * mark;
        const Wide units = floor_div(value, kFundingRateOne);
        const Wide rest = value - units * kFundingRateOne;
        const std::int64_t paid =
            saturate(units * cmd.price + ceil_div(rest * cmd.price, kFundingRateOne));
        profile->add_to_balance(spec->quote_currency, -paid);
        to_fund += paid;
    }
    insurance_[spec->quote_currency] += saturate(to_fund);
    return CommandResultCode::SUCCESS;
}

CommandResultCode RiskEngine::settle_check(const CoreCommand& cmd) const {
    const CoreSymbolSpecification* spec = symbols_->find(cmd.symbol);
    if (spec == nullptr) {
        return CommandResultCode::INVALID_SYMBOL;
    }
    if (!spec->is_futures()) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }
    if (cmd.price <= 0) {
        return CommandResultCode::INVALID_ORDER_PRICE;
    }
    return CommandResultCode::VALID_FOR_MATCHING_ENGINE;
}

void RiskEngine::settle_deleverage(const CoreCommand& cmd,
                                   const EventPoolView& pool,
                                   const CoreSymbolSpecification& spec) {
    const MatcherTradeEvent& trade = pool[cmd.matcher_event];
    // Closed against each other, not orders: nothing pending moves, no fee.
    const auto close = [&](std::int64_t uid, OrderAction action) {
        UserProfile* profile = shard_.owns(uid) ? users_->find(uid) : nullptr;
        SymbolPositionRecord* position =
            profile == nullptr ? nullptr : profile->position(spec.symbol_id);
        if (position == nullptr) {
            return;
        }
        static_cast<void>(position->close_at(action, trade.size, trade.price));
        realise_closed(*profile, *position);
        if (position->is_empty()) {
            remove_position(*profile, *position);
        }
        cover_deficit_of(uid, spec.quote_currency);
    };
    close(cmd.uid, cmd.action);
    close(trade.matched_order_uid, opposite(cmd.action));
}

void RiskEngine::settle_positions(const CoreCommand& cmd, const CoreSymbolSpecification& spec) {
    std::vector<std::int64_t> holders;
    users_->for_each_profile([&](std::int64_t uid, const UserProfile& profile) {
        if (shard_.owns(uid) && profile.position(spec.symbol_id) != nullptr) {
            holders.push_back(uid);
        }
    });
    for (const std::int64_t uid : holders) {
        UserProfile* profile = users_->find(uid);
        SymbolPositionRecord* position = profile->position(spec.symbol_id);
        if (position->direction != PositionDirection::EMPTY) {
            const OrderAction closing = position->direction == PositionDirection::LONG
                                            ? OrderAction::ASK
                                            : OrderAction::BID;
            static_cast<void>(position->close_at(closing, position->open_volume, cmd.price));
        }
        // R1 running ahead may have added pending lots that keep the record alive.
        realise_closed(*profile, *position);
        if (position->is_empty()) {
            remove_position(*profile, *position);
        }
        cover_deficit_of(uid, spec.quote_currency);
    }
}

void RiskEngine::charge_liquidation_fee(const CoreCommand& cmd,
                                        const EventPoolView& pool,
                                        const CoreSymbolSpecification& spec) {
    if (spec.liquidation_fee_bps == 0 || !shard_.owns(cmd.uid)) {
        return;
    }
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return;
    }
    // Trades after a released stop's marker are the stop's, not the liquidation's.
    Wide notional = 0;
    for (EventRef ref = cmd.matcher_event; !segment_ends(pool, ref); ref = pool[ref].next) {
        const MatcherTradeEvent& ev = pool[ref];
        if (ev.event_type == MatcherEventType::TRADE) {
            notional += Wide{ev.size} * ev.price;
        }
    }
    const std::int64_t fee = spec.liquidation_fee(saturate(notional));
    profile->add_to_balance(spec.quote_currency, -fee);
    insurance_[spec.quote_currency] += fee;
}

void RiskEngine::cover_deficit(const CoreCommand& cmd, const CoreSymbolSpecification& spec) {
    // A loss reaches the balance only when the position closes.
    UserProfile* profile = users_->find(cmd.uid);
    if (profile == nullptr) {
        return;
    }
    if (SymbolPositionRecord* position = profile->position(spec.symbol_id); position != nullptr) {
        realise_closed(*profile, *position);
    }
    const std::int64_t balance = profile->balance(spec.quote_currency);
    if (balance >= 0) {
        return;
    }
    profile->add_to_balance(spec.quote_currency, -balance);
    insurance_[spec.quote_currency] += balance;
}

void RiskEngine::cover_deficit_of(std::int64_t uid, std::int32_t currency) {
    UserProfile* profile = shard_.owns(uid) ? users_->find(uid) : nullptr;
    if (profile == nullptr) {
        return;
    }
    const std::int64_t balance = profile->balance(currency);
    if (balance >= 0) {
        return;
    }
    profile->add_to_balance(currency, -balance);
    insurance_[currency] += balance;
}

void RiskEngine::remove_position(UserProfile& profile, SymbolPositionRecord& position) {
    const std::int32_t symbol_id = position.symbol;
    const std::int32_t currency = position.currency;
    const std::int64_t realised = position.profit;

    profile.add_to_balance(currency, realised);
    static_cast<void>(profile.remove_position(symbol_id));
}

std::int64_t RiskEngine::fees(std::int32_t currency) const noexcept {
    const auto it = fees_.find(currency);
    return it == fees_.end() ? 0 : it->second;
}

void RiskEngine::reset() {
    users_->reset();
    symbols_->reset();
    fees_.clear();
    last_prices_.reset();
    assembler_.reset();
    query_assembler_.reset();
    mark_prices_.clear();
    trade_prices_.clear();
    insurance_.clear();
    insurance_transactions_ = 0;
    funding_numbers_.clear();
    classes_ = {};
}

StateHash RiskEngine::state_hash() const {
    UnorderedHash hasher;
    for (const auto& [currency, amount] : fees_) {
        hasher.entry(currency, hash_word(amount));
    }
    OrderedHash hash{};
    hash.add(hasher.finish()).add(last_prices_.state_hash()).add(assembler_.state_hash());

    // Only when present, so a core without them keeps its hash.
    if (!mark_prices_.empty() || !insurance_.empty() || insurance_transactions_ != 0) {
        UnorderedHash marks;
        for (const auto& [symbol, price] : mark_prices_) {
            marks.entry(symbol, hash_word(price));
        }
        UnorderedHash fund;
        for (const auto& [currency, amount] : insurance_) {
            fund.entry(currency, hash_word(amount));
        }
        hash.add(marks.finish()).add(fund.finish()).field(insurance_transactions_);
    }

    // Only when any class has rules.
    OrderedHash classes;
    bool any_class = false;
    for (std::size_t i = 1; i < kAccountClasses; ++i) {
        const AccountClassRules& rules = classes_[i];
        if (rules != AccountClassRules{}) {
            any_class = true;
            classes.field(static_cast<std::int64_t>(i))
                .field(rules.groups)
                .field(rules.max_open_orders)
                .field(rules.max_position)
                .field(rules.mode);
            if (rules.fee_discount_bps != 0) {
                classes.field(rules.fee_discount_bps); // only when set
            }
        }
    }
    if (any_class) {
        hash.add(classes.finish());
    }
    if (!funding_numbers_.empty()) {
        UnorderedHash funding;
        for (const auto& [symbol, number] : funding_numbers_) {
            funding.entry(symbol, hash_word(number));
        }
        hash.add(funding.finish());
    }
    // Only when present, so a state without futures trades keeps its hash.
    if (!trade_prices_.empty()) {
        UnorderedHash traded;
        for (const auto& [symbol, price] : trade_prices_) {
            traded.entry(symbol, hash_word(price));
        }
        hash.add(traded.finish());
    }
    return hash.finish();
}

void RiskEngine::write_snapshot(BytesWriter& out) const {
    oeme::core::write_snapshot(out, SnapshotHeader{.module = SnapshotModule::RISK_ENGINE,
                                                   .shard_id = shard_.shard_id,
                                                   .shard_mask = shard_.shard_mask});
    symbols_->write_snapshot(out);
    users_->write_snapshot(out);
    assembler_.write_snapshot(out);
    last_prices_.write_snapshot(out);

    const auto write_map = [&out](const std::unordered_map<std::int32_t, std::int64_t>& map) {
        out.write_i32(static_cast<std::int32_t>(map.size()));
        for (const auto* entry : in_key_order(map)) {
            out.write_i32(entry->first);
            out.write_i64(entry->second);
        }
    };
    write_map(mark_prices_);
    write_map(insurance_);
    out.write_i64(insurance_transactions_);
    write_map(fees_);

    std::int32_t defined = 0;
    for (std::size_t i = 1; i < kAccountClasses; ++i) {
        defined += classes_[i] != AccountClassRules{} ? 1 : 0;
    }
    out.write_i32(defined);
    for (std::size_t i = 1; i < kAccountClasses; ++i) {
        const AccountClassRules& rules = classes_[i];
        if (rules != AccountClassRules{}) {
            out.write_i32(static_cast<std::int32_t>(i));
            out.write_i64(static_cast<std::int64_t>(rules.groups));
            out.write_i64(rules.max_open_orders);
            out.write_i64(rules.max_position);
            out.write_i8(to_code(rules.mode));
        }
    }
    write_map(funding_numbers_);
    std::int32_t discounted = 0;
    for (std::size_t i = 1; i < kAccountClasses; ++i) {
        discounted += classes_[i].fee_discount_bps != 0 ? 1 : 0;
    }
    out.write_i32(discounted);
    for (std::size_t i = 1; i < kAccountClasses; ++i) {
        if (classes_[i].fee_discount_bps != 0) {
            out.write_i32(static_cast<std::int32_t>(i));
            out.write_i32(classes_[i].fee_discount_bps);
        }
    }
    write_map(trade_prices_);
}

bool RiskEngine::read_snapshot(BytesReader& in) {
    SnapshotHeader header;
    if (!oeme::core::read_snapshot(in, header)) {
        return false;
    }
    if (header.module != SnapshotModule::RISK_ENGINE || header.shard_id != shard_.shard_id
        || header.shard_mask != shard_.shard_mask) {
        return false;
    }

    if (!symbols_->read_snapshot(in, header.version) || !users_->read_snapshot(in, header.version)
        || !assembler_.read_snapshot(in) || !last_prices_.read_snapshot(in)) {
        return false;
    }

    // A key twice, or a price that is not positive, is a snapshot no engine wrote.
    const auto read_map = [&in](std::unordered_map<std::int32_t, std::int64_t>& map,
                                bool prices = false) {
        map.clear();
        const std::optional<std::int32_t> entries = in.read_i32();
        if (!entries.has_value() || *entries < 0
            || static_cast<std::size_t>(*entries) * 12U > in.remaining()) {
            return false;
        }
        for (std::int32_t i = 0; i < *entries; ++i) {
            const std::optional<std::int32_t> key = in.read_i32();
            const std::optional<std::int64_t> value = in.read_i64();
            if (!key.has_value() || !value.has_value() || (prices && *value <= 0)
                || !map.emplace(*key, *value).second) {
                return false;
            }
        }
        return true;
    };
    if (!read_map(mark_prices_, true) || !read_map(insurance_)) {
        return false;
    }
    const std::optional<std::int64_t> transactions = in.read_i64();
    if (!transactions.has_value()) {
        return false;
    }
    insurance_transactions_ = *transactions;

    fees_.clear();
    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 12U > in.remaining()) {
        return false;
    }
    for (std::int32_t i = 0; i < *count; ++i) {
        const std::optional<std::int32_t> currency = in.read_i32();
        const std::optional<std::int64_t> amount = in.read_i64();
        if (!currency.has_value() || !amount.has_value()
            || !fees_.emplace(*currency, *amount).second) {
            return false;
        }
    }

    classes_ = {};
    std::array<bool, kAccountClasses> class_read{};
    const std::optional<std::int32_t> defined = in.read_i32();
    if (!defined.has_value() || *defined < 0
        || *defined >= static_cast<std::int32_t>(kAccountClasses)) {
        return false;
    }
    for (std::int32_t i = 0; i < *defined; ++i) {
        const std::optional<std::int32_t> index = in.read_i32();
        const std::optional<std::int64_t> groups = in.read_i64();
        const std::optional<std::int64_t> max_open_orders = in.read_i64();
        const std::optional<std::int64_t> max_position = in.read_i64();
        const std::optional<std::int8_t> mode_code = in.read_i8();
        if (!index || !groups || !max_open_orders || !max_position || !mode_code || *index < 1
            || *index >= static_cast<std::int32_t>(kAccountClasses) || *max_open_orders < 0
            || *max_position < 0) {
            return false;
        }
        const std::optional<AccountMode> mode = from_code<AccountMode>(*mode_code);
        bool& read_before = class_read[static_cast<std::size_t>(*index)];
        if (!mode.has_value() || read_before) {
            return false;
        }
        read_before = true;
        classes_[static_cast<std::size_t>(*index)] =
            AccountClassRules{.groups = static_cast<std::uint64_t>(*groups),
                              .max_open_orders = *max_open_orders,
                              .max_position = *max_position,
                              .mode = *mode};
    }
    funding_numbers_.clear();
    if (!read_map(funding_numbers_)) {
        return false;
    }
    const std::optional<std::int32_t> discounted = in.read_i32();
    if (!discounted.has_value() || *discounted < 0
        || static_cast<std::size_t>(*discounted) * 8U > in.remaining()) {
        return false;
    }
    for (std::int32_t i = 0; i < *discounted; ++i) {
        const std::optional<std::int32_t> index = in.read_i32();
        const std::optional<std::int32_t> discount = in.read_i32();
        if (!index || !discount || *index < 1
            || *index >= static_cast<std::int32_t>(kAccountClasses) || *discount <= 0
            || *discount > 10'000
            || classes_[static_cast<std::size_t>(*index)].fee_discount_bps != 0) {
            return false;
        }
        classes_[static_cast<std::size_t>(*index)].fee_discount_bps = *discount;
    }
    trade_prices_.clear();
    if (!read_map(trade_prices_, true)) {
        return false;
    }

    // Every uid held must be owned, or the next command for that user goes to nobody.
    bool owned = true;
    users_->for_each_profile([this, &owned](std::int64_t uid, const UserProfile&) {
        owned = owned && shard_.owns(uid);
    });
    return owned;
}

} // namespace oeme::core
