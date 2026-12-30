// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace oeme::core {

/// Fixed and closed: a new code would break journal replay.
enum class BinaryCommandType : std::int32_t {
    ADD_ACCOUNTS = 1002,
    ADD_SYMBOLS = 1003,
};

void write_symbol_spec(BytesWriter& out, const CoreSymbolSpecification& spec);
[[nodiscard]] std::optional<CoreSymbolSpecification> read_symbol_spec(BytesReader& in);

struct AddSymbolsCommand {
    std::vector<CoreSymbolSpecification> symbols;
};

struct AddAccountsCommand {
    struct Account {
        std::int64_t uid = 0;
        std::vector<std::pair<std::int32_t, std::int64_t>> balances;
    };

    std::vector<Account> accounts;
};

/// `int32 classCode`, then the body.
[[nodiscard]] std::vector<std::byte> serialize(const AddSymbolsCommand& command);
[[nodiscard]] std::vector<std::byte> serialize(const AddAccountsCommand& command);

struct DecodedBinaryCommand {
    BinaryCommandType type{};
    AddSymbolsCommand add_symbols;
    AddAccountsCommand add_accounts;
};

[[nodiscard]] std::optional<DecodedBinaryCommand> decode_binary_command(
    std::span<const std::byte> payload);

} // namespace oeme::core
