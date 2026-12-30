// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/table.hpp"

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::config {

struct ReferenceSymbol {
    core::CoreSymbolSpecification spec{};
    std::string status = "TRADING";
    std::int64_t shard = -1;
    std::int64_t halt_bps = 0;
    std::int64_t halt_auction_s = 0;
    std::int64_t halt_reference_s = 0;
};

struct ReferenceAccountClass {
    std::int64_t id = 0;
    std::int64_t groups = -1;
    std::int64_t max_orders = 0;
    std::int64_t max_position = 0;
    std::string mode = "TRADE";
    std::int64_t fee_discount_bps = 0;
};

struct ReferenceAccounts {
    std::int64_t uid = 0;
    std::int64_t count = 1;
    std::int64_t account_class = 0;
};

struct ReferenceDeposit {
    std::int64_t uid = 0;
    std::int64_t count = 1;
    std::int64_t currency = 0;
    std::int64_t amount = 0;
};

struct ReferenceData {
    std::vector<ReferenceSymbol> symbols;
    std::vector<ReferenceAccountClass> account_classes;
    std::vector<ReferenceAccounts> accounts;
    std::vector<ReferenceDeposit> deposits;

    [[nodiscard]] bool empty() const noexcept {
        return symbols.empty() && account_classes.empty() && accounts.empty() && deposits.empty();
    }
};

struct LoadedReference {
    ReferenceData data;
    std::vector<std::string> errors;

    [[nodiscard]] bool ok() const noexcept { return errors.empty(); }
};

[[nodiscard]] LoadedReference parse_reference(std::string_view text,
                                              std::string_view source = "reference");

[[nodiscard]] LoadedReference load_reference(const std::string& path);

[[nodiscard]] std::string reference_markdown();

} // namespace oeme::config
