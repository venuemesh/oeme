// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/order_entry.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::gateway {

enum class SessionRole : std::uint8_t {
    TRADE,
    CANCEL_ONLY,
    READ_ONLY,
    DROP_COPY,
};

[[nodiscard]] std::string_view role_name(SessionRole role) noexcept;
[[nodiscard]] bool role_of(std::string_view word, SessionRole& role) noexcept;

/// Sessions-file line: id account key rate burst cancel_on_disconnect [role]; key `sha256:<hex>`,
/// two comma-separated while rotating, or a raw key (hashed and warned of).
struct SessionConfig {
    std::uint32_t id = 0;
    std::int64_t account = 0;
    /// The key's SHA-256, never the key.
    wire::Key key{};
    std::optional<wire::Key> second_key{};
    std::int64_t rate = 0;
    std::int64_t burst = 0;
    bool cancel_on_disconnect = false;
    SessionRole role = SessionRole::TRADE;

    [[nodiscard]] bool drop_copy() const noexcept { return role == SessionRole::DROP_COPY; }
};

struct SessionsFile {
    std::vector<SessionConfig> sessions;
    std::vector<std::string> errors;
    std::vector<std::string> warnings{};
};

/// A reload may not change a session's account or drop-copy kind: its ids and history are its own.
struct SessionsChange {
    std::vector<SessionConfig> sessions;
    std::vector<std::uint32_t> added;
    /// A new key applies at the next login, other changes at once.
    std::vector<std::uint32_t> changed;
    std::vector<std::uint32_t> removed;
    std::vector<std::string> refused;
};
[[nodiscard]] SessionsChange change_sessions(const std::vector<SessionConfig>& now,
                                             const std::vector<SessionConfig>& read);
/// Refused, with no sessions, if anyone but its owner may read the file.
[[nodiscard]] SessionsFile read_sessions(const std::string& path);

[[nodiscard]] SessionsFile parse_sessions(const std::string& text);

/// Constant-time key comparison.
[[nodiscard]] bool same_key(const wire::Key& a, const wire::Key& b) noexcept;

[[nodiscard]] std::string stored_key_text(const wire::Key& stored);

} // namespace oeme::gateway
