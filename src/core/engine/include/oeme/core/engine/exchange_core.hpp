// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/clock_key.hpp"
#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/matching/matching_engine_router.hpp"
#include "oeme/core/risk/risk_engine.hpp"
#include "oeme/core/risk/symbol_specification_provider.hpp"
#include "oeme/core/risk/user_profile_service.hpp"

#include <array>
#include <cstddef>
#include <span>
#include <deque>
#include <map>
#include <functional>

namespace oeme::core {

struct ExchangeCoreConfig {
    RiskEngineConfig risk;
    MatchingEngineConfig matching;
    std::size_t event_pool_capacity = MatcherEventPool::kDefaultCapacity;
};

/// Single-threaded: risk, matching and settlement run in sequence on the caller's thread.
class ExchangeCore {
public:
    using ResultsHandler = std::function<void(const OrderCommand&, const EventPoolView&)>;

    using TickResult = CommandResultCode;

    /// A clock may not tick from a thread of its own.
    static constexpr bool kConcurrentProducers = false;

    explicit ExchangeCore(ExchangeCoreConfig config = {});

    void set_results_handler(ResultsHandler handler) { results_ = std::move(handler); }

    [[nodiscard]] CommandResultCode add_symbol(const CoreSymbolSpecification& spec);

    /// The caller releases the event chain.
    void process_client(OrderCommand& cmd);

    /// The caller releases the event chain.
    void process_service(OrderCommand& cmd);

    CommandResultCode submit_tick(ClockKey key, std::int32_t symbol, std::int64_t time);

    /// ACCEPTED means the frames were cut short.
    CommandResultCode submit_binary_command(std::span<const std::byte> payload,
                                            std::int32_t transfer_id);

    [[nodiscard]] std::optional<TotalCurrencyBalanceReport> total_balance_report();
    [[nodiscard]] std::optional<SingleUserReport> single_user_report(std::int64_t uid);
    [[nodiscard]] std::optional<StateHashReport> state_hash_report();
    [[nodiscard]] std::optional<FuturesRiskReport> futures_risk_report();

    bool publish_client(const OrderCommand& cmd);

    bool publish_service(const OrderCommand& cmd);

    std::size_t drain();

    [[nodiscard]] std::size_t queue_depth() const noexcept { return queue_.size(); }

    [[nodiscard]] UserProfileService& users() noexcept { return users_; }
    [[nodiscard]] const UserProfileService& users() const noexcept { return users_; }
    [[nodiscard]] SymbolSpecificationProvider& symbols() noexcept { return symbols_; }
    [[nodiscard]] const SymbolSpecificationProvider& symbols() const noexcept { return symbols_; }
    [[nodiscard]] RiskEngine& risk() noexcept { return risk_; }
    [[nodiscard]] const RiskEngine& risk() const noexcept { return risk_; }
    [[nodiscard]] MatchingEngineRouter& matching() noexcept { return matching_; }
    [[nodiscard]] const MatchingEngineRouter& matching() const noexcept { return matching_; }
    [[nodiscard]] MatcherEventPool& event_pool() noexcept { return pool_; }
    [[nodiscard]] const MatcherEventPool& event_pool() const noexcept { return pool_; }

    void reset();

    [[nodiscard]] StateHash state_hash() const;
    [[nodiscard]] bool validate_internal_state() const;

private:
    void run(OrderCommand& cmd);

    void run_fresh(OrderCommand& cmd);

    void enqueue(const OrderCommand& cmd);

    [[nodiscard]] EventPoolView pools_view() const noexcept;

    void release(EventRef head) noexcept;

    [[nodiscard]] std::optional<std::map<std::int32_t, std::vector<std::byte>>> run_report_query(
        const ReportQuery& query);

    ExchangeCoreConfig config_;
    MatcherEventPool pool_;
    SymbolSpecificationProvider symbols_;
    UserProfileService users_;
    RiskEngine risk_;
    MatchingEngineRouter matching_;

    /// Indexed by pool id: matching 0, risk 1.
    std::array<MatcherEventPool*, 2> pools_{};

    std::int32_t next_query_transfer_id_ = 1;
    std::deque<OrderCommand> queue_;
    ResultsHandler results_;
};

} // namespace oeme::core
