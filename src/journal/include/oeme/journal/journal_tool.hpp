// SPDX-License-Identifier: Apache-2.0
#pragma once

/// oeme-journal opens nothing for writing, so it may read a live node's folder.

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::journal {

inline constexpr int kExitOk = 0;
inline constexpr int kExitUsage = 1;
inline constexpr int kExitDamage = 2;

[[nodiscard]] std::optional<std::int64_t> parse_time(std::string_view text);

[[nodiscard]] std::string format_time(std::int64_t nanos);

struct Filter {
    std::optional<std::int64_t> uid;
    std::optional<std::int64_t> order;
    std::optional<std::int64_t> symbol;
    std::optional<std::int64_t> session;
    std::optional<std::int64_t> operator_id;
    std::optional<std::int64_t> base;
    std::optional<std::int64_t> partition;
    std::optional<std::int64_t> from_seq;
    std::optional<std::int64_t> to_seq;
    std::optional<std::int64_t> since;
    std::optional<std::int64_t> until;
};

/// One partition file: `<exchange_id>_<base>_<partition>.journal`.
struct JournalFile {
    std::string exchange_id;
    std::int64_t base = 0;
    std::int32_t partition = 0;
    std::filesystem::path path;
};

[[nodiscard]] std::vector<JournalFile> journal_files(const std::filesystem::path& folder,
                                                     std::string_view exchange_id = {});

using Environment = std::function<const char*(const char*)>;

[[nodiscard]] int run(std::span<const std::string> args,
                      std::ostream& out,
                      std::ostream& err,
                      const Environment& environment = {});

} // namespace oeme::journal
