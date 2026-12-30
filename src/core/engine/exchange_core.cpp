// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"

namespace oeme::core {

ExchangeCore::ExchangeCore(ExchangeCoreConfig config)
    : config_{[&] {
          config.matching.margin_trading_enabled = config.risk.margin_trading_enabled;
          config.matching.risk_processing_enabled = config.risk.risk_processing_enabled;
          return config;
      }()},
      pool_{config.event_pool_capacity},
      risk_{symbols_, users_, config.risk},
      matching_{pool_, config.matching} {
    pools_ = {&pool_, &risk_.report_pool()};
}

CommandResultCode ExchangeCore::add_symbol(const CoreSymbolSpecification& spec) {
    if (spec.type == SymbolType::OPTION) {
        return CommandResultCode::UNSUPPORTED_SYMBOL_TYPE;
    }
    if (spec.type == SymbolType::FUTURES_CONTRACT && !config_.risk.margin_trading_enabled) {
        return CommandResultCode::RISK_MARGIN_TRADING_DISABLED;
    }
    if (!spec.is_consistent()) {
        // Would let the core refund a maker more than was held.
        return CommandResultCode::BINARY_COMMAND_FAILED;
    }

    const CommandResultCode registered = symbols_.add_symbol(spec);
    if (registered != CommandResultCode::SUCCESS) {
        return registered;
    }

    // Only after the registry accepted it, so both engines agree on the symbols.
    matching_.add_symbol(spec);
    return CommandResultCode::SUCCESS;
}

void ExchangeCore::process_client(OrderCommand& cmd) {
    if (!client_may_send(cmd.command)) {
        cmd.result_code = CommandResultCode::AUTH_COMMAND_NOT_PERMITTED;
        return;
    }
    run_fresh(cmd);
}

void ExchangeCore::process_service(OrderCommand& cmd) {
    if (!service_may_send(cmd.command)) {
        cmd.result_code = CommandResultCode::AUTH_COMMAND_NOT_PERMITTED;
        return;
    }
    run_fresh(cmd);
}

void ExchangeCore::run_fresh(OrderCommand& cmd) {
    // A reused command may carry its old chain, which R2 would settle again.
    cmd.clear_carried_references();
    // Ring storage only.
    cmd.l2_buffer = nullptr;
    cmd.result_code = CommandResultCode::NEW;
    run(cmd);
}

CommandResultCode ExchangeCore::submit_tick(ClockKey, std::int32_t symbol, std::int64_t time) {
    static_cast<void>(drain());

    OrderCommand cmd{};
    cmd.command = OrderCommandType::TIME_TICK;
    cmd.symbol = symbol;
    cmd.timestamp = time;
    run(cmd);
    release(cmd.matcher_event);
    return cmd.result_code;
}

void ExchangeCore::run(OrderCommand& cmd) {
    // The answer the pipelined core's grouping stage would give.
    if (cmd.command == OrderCommandType::GROUPING_CONTROL) {
        cmd.result_code = CommandResultCode::SUCCESS;
    }
    risk_.pre_process(cmd);
    if (MatchingEngineRouter::routes_by_symbol(cmd.command)) {
        matching_.count_routed();
        cmd.matching_shard = 0;
        cmd.set_shard_sequence(matching_.routed());
    }
    matching_.process(cmd);
    risk_.post_process(cmd, pools_view());

    if (results_) {
        results_(cmd, pools_view());
    }
}

EventPoolView ExchangeCore::pools_view() const noexcept {
    return EventPoolView{std::span<MatcherEventPool* const>{pools_}};
}

void ExchangeCore::release(EventRef head) noexcept {
    split_chain_by_pool(std::span<MatcherEventPool* const>{pools_}, head,
                        [](MatcherEventPool& pool, EventRef run) { pool.release_chain(run); });
}

std::optional<std::map<std::int32_t, std::vector<std::byte>>> ExchangeCore::run_report_query(
    const ReportQuery& query) {
    const std::vector<std::byte> payload = serialize(query);
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));

    const std::int32_t transfer_id = next_query_transfer_id_++;
    OrderCommand cmd{};
    for (const BinaryFrame& frame : frames) {
        cmd = OrderCommand{};
        cmd.command = OrderCommandType::BINARY_DATA_QUERY;
        cmd.user_cookie = transfer_id;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        run(cmd);
    }

    if (cmd.result_code != CommandResultCode::SUCCESS) {
        release(cmd.matcher_event);
        return std::nullopt;
    }

    auto sections = collect_report_sections(pools_view(), cmd.matcher_event);
    release(cmd.matcher_event);
    return sections;
}

std::optional<TotalCurrencyBalanceReport> ExchangeCore::total_balance_report() {
    const auto sections = run_report_query({ReportType::TOTAL_CURRENCY_BALANCE, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }

    TotalCurrencyBalanceReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_total_balance(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<SingleUserReport> ExchangeCore::single_user_report(std::int64_t uid) {
    const auto sections = run_report_query({ReportType::SINGLE_USER_REPORT, uid});
    if (!sections.has_value()) {
        return std::nullopt;
    }

    SingleUserReport merged;
    merged.uid = uid;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_single_user(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<FuturesRiskReport> ExchangeCore::futures_risk_report() {
    const auto sections = run_report_query({ReportType::FUTURES_RISK, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }
    FuturesRiskReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_futures_risk(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

std::optional<StateHashReport> ExchangeCore::state_hash_report() {
    const auto sections = run_report_query({ReportType::STATE_HASH, 0});
    if (!sections.has_value()) {
        return std::nullopt;
    }

    StateHashReport merged;
    for (const auto& [section, payload] : *sections) {
        const auto partial = deserialize_state_hash(payload);
        if (!partial.has_value()) {
            return std::nullopt;
        }
        merged.merge(*partial);
    }
    return merged;
}

CommandResultCode ExchangeCore::submit_binary_command(std::span<const std::byte> payload,
                                                      std::int32_t transfer_id) {
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(payload));

    CommandResultCode last_code = CommandResultCode::NEW;
    for (const BinaryFrame& frame : frames) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = transfer_id;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];

        run(cmd);
        release(cmd.matcher_event);
        last_code = cmd.result_code;
    }
    return last_code;
}

bool ExchangeCore::publish_client(const OrderCommand& cmd) {
    if (!client_may_send(cmd.command)) {
        return false;
    }
    enqueue(cmd);
    return true;
}

bool ExchangeCore::publish_service(const OrderCommand& cmd) {
    if (!service_may_send(cmd.command)) {
        return false;
    }
    enqueue(cmd);
    return true;
}

void ExchangeCore::enqueue(const OrderCommand& cmd) {
    queue_.push_back(cmd);
    queue_.back().clear_carried_references();
    queue_.back().result_code = CommandResultCode::NEW;
}

std::size_t ExchangeCore::drain() {
    std::size_t processed = 0;
    while (!queue_.empty()) {
        OrderCommand cmd = queue_.front();
        queue_.pop_front();

        run(cmd);

        release(cmd.matcher_event);
        ++processed;
    }
    return processed;
}

void ExchangeCore::reset() {
    queue_.clear();
    matching_.reset();
    symbols_.reset();
    users_.reset();
    risk_.reset();
}

StateHash ExchangeCore::state_hash() const {
    return OrderedHash{}
        .add(symbols_.state_hash())
        .add(users_.state_hash())
        .add(risk_.state_hash())
        .add(matching_.state_hash())
        .finish();
}

bool ExchangeCore::validate_internal_state() const {
    // Matching's move restrictions must mirror R1's state.
    MoveRestrictions expected{config_.risk.risk_processing_enabled};
    risk_.for_each_move_fact(
        [&expected](std::int64_t uid, bool suspended, std::uint8_t account_class) {
            expected.set_user(uid, suspended, account_class);
        },
        [&expected](std::size_t account_class) { expected.set_class_mode(account_class, true); });
    return symbols_.validate_internal_state() && users_.validate_internal_state()
           && matching_.validate_internal_state()
           && matching_.move_restrictions().refused() == expected.refused();
}

} // namespace oeme::core
