// SPDX-License-Identifier: Apache-2.0

#include "oeme/client/client.hpp"
#include "oeme/config/config_file.hpp"
#include "oeme/config/reference.hpp"

#include "oeme/core/common/release.hpp"
#include "oeme/core/engine/config_fingerprint.hpp"

#include "oeme/wire/order_entry.hpp"

#include <array>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

namespace {

int usage() {
    std::cerr
        << "usage: oeme-config check FILE [--set path=value ...]\n"
           "       oeme-config print [FILE] [--set path=value ...] [--show-secrets]\n"
           "         a secret (core.order_id_hash_key) is printed \"hidden\" unless asked\n"
           "       oeme-config table\n"
           "       oeme-config --version\n"
           "       oeme-config reference\n"
           "       oeme-config check-reference FILE\n"
           "       oeme-config new-session SESSION ACCOUNT [rate=N] [burst=N] [cancel=yes|no]\n"
           "                       [role=trade|cancel_only|read_only|drop_copy]\n"
           "         a sessions-file line on stdout, the new key on stderr\n"
           "       oeme-config new-key\n"
           "         a key on stderr, its sha256: on stdout, a session's second key while "
           "rotating\n"
           "       oeme-config hash-key KEY\n"
           "         the sha256: of a key written as 64 hexadecimal digits, for a sessions file\n"
           "       oeme-config admin SOCKET ACTION [field=value ...]\n"
           "         actions: halt, resume, close, move-symbol, cancel-symbol-orders (symbol=);\n"
           "                  add-account, suspend, resume-account, cancel-account-orders (uid=);\n"
           "                  set-account-class (uid= value=class); kill (uid= value=class);\n"
           "                  adjust-balance (uid= currency= value= transaction=);\n"
           "                  set-mark-price, settle-symbol (symbol= value=price);\n"
           "                  funding (symbol= value=rate in 1e-8 transaction=number);\n"
           "                  pay-insurance (currency= value= transaction=);\n"
           "                  liquidate (uid= symbol= value=worst price or 0);\n"
           "                  deleverage (uid= symbol= value=counterparty);\n"
           "                  snapshot; set path=value (or path alone: its value);\n"
           "                  balance (uid=, or uid=0 for each currency's totals);\n"
           "                  sessions; kick (session=); reload-sessions; probe;\n"
           "                  switchover;\n"
           "                  withdraw-hold (uid= currency= value=amount transaction=id);\n"
           "                  withdraw-settle, withdraw-cancel (uid= transaction=id);\n"
           "                  adjust-balance-nowait (as adjust-balance; answers a ticket);\n"
           "                  await-result (value=ticket transaction=wait ms, 0 to look);\n"
           "                  end-of-day (symbol=, or value=1 for every symbol);\n"
           "                  auction-start, delist (symbol=); uncross (symbol= value=0 "
           "continuous,\n"
           "                  1 stay in the auction); volatility-halt (symbol= value=bps\n"
           "                  transaction=auction seconds uid=reference seconds); "
           "reload-reference\n"
           "                  halt-all: every symbol trading or in an auction halted;\n"
           "                  resume-all: each back to the status it had before halt-all\n"
           "         move-symbol takes value=shard; every action takes operator=N, logged\n"
           "         a request not answered in 10 s is ACCEPTED with its sequence and a ticket\n"
           "         for await-result (exit 3)\n";
    return 2;
}

using oeme::wire::AdminAction;

// Session keys: the node's sessions file holds a key's SHA-256, the client the key.

std::string hex_of(const oeme::wire::Key& key) {
    constexpr std::string_view kDigits = "0123456789abcdef";
    std::string out;
    for (const std::uint8_t b : key) {
        out += kDigits[b >> 4U];
        out += kDigits[b & 0xFU];
    }
    return out;
}

bool key_of_hex(std::string_view text, oeme::wire::Key& key) {
    if (text.size() != key.size() * 2) {
        return false;
    }
    for (std::size_t i = 0; i < key.size(); ++i) {
        unsigned value = 0;
        const char* first = text.data() + 2 * i;
        const auto [end, error] = std::from_chars(first, first + 2, value, 16);
        if (error != std::errc{} || end != first + 2) {
            return false;
        }
        key[i] = static_cast<std::uint8_t>(value);
    }
    return true;
}

std::string stored_text(const oeme::wire::Key& key) {
    return "sha256:" + hex_of(oeme::wire::stored_key(key));
}

bool random_key(oeme::wire::Key& key) {
    std::ifstream in{"/dev/urandom", std::ios::binary};
    in.read(reinterpret_cast<char*>(key.data()), static_cast<std::streamsize>(key.size()));
    return in && in.gcount() == static_cast<std::streamsize>(key.size());
}

int new_key() {
    oeme::wire::Key key{};
    if (!random_key(key)) {
        std::cerr << "/dev/urandom cannot be read\n";
        return 1;
    }
    std::cerr << "key: " << hex_of(key) << '\n';
    std::cout << stored_text(key) << '\n';
    return 0;
}

int hash_key(std::string_view text) {
    oeme::wire::Key key{};
    if (!key_of_hex(text, key)) {
        std::cerr << "a key is 64 hexadecimal digits\n";
        return 2;
    }
    std::cout << stored_text(key) << '\n';
    return 0;
}

int new_session(int argc, char** argv) {
    std::uint32_t session = 0;
    std::int64_t account = 0;
    const std::string_view id_text{argv[2]};
    const std::string_view account_text{argv[3]};
    if (std::from_chars(id_text.data(), id_text.data() + id_text.size(), session).ptr
            != id_text.data() + id_text.size()
        || session == 0 || session > oeme::wire::kMaxSession) {
        std::cerr << "the session is 1 to " << oeme::wire::kMaxSession << '\n';
        return 2;
    }
    if (std::from_chars(account_text.data(), account_text.data() + account_text.size(), account).ptr
        != account_text.data() + account_text.size()) {
        std::cerr << "the account is a number\n";
        return 2;
    }
    std::int64_t rate = 0;
    std::int64_t burst = 0;
    std::string_view cancel = "no";
    std::string_view role = "trade";
    for (int i = 4; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        const std::size_t equals = arg.find('=');
        const std::string_view field = arg.substr(0, equals);
        const std::string_view value =
            equals == std::string_view::npos ? std::string_view{} : arg.substr(equals + 1);
        const auto number = [&value](std::int64_t& out) {
            return std::from_chars(value.data(), value.data() + value.size(), out).ptr
                       == value.data() + value.size()
                   && !value.empty() && out >= 0;
        };
        if (field == "rate" && number(rate)) {
            continue;
        }
        if (field == "burst" && number(burst)) {
            continue;
        }
        if (field == "cancel" && (value == "yes" || value == "no")) {
            cancel = value;
            continue;
        }
        if (field == "role"
            && (value == "trade" || value == "cancel_only" || value == "read_only"
                || value == "drop_copy")) {
            role = value;
            continue;
        }
        std::cerr << "not a field of a session: " << arg << '\n';
        return 2;
    }
    if (role == "drop_copy" && cancel == "yes") {
        std::cerr << "a drop-copy session has no orders to cancel on disconnect\n";
        return 2;
    }
    if (rate > 0 && burst == 0) {
        burst = rate;
    }
    oeme::wire::Key key{};
    if (!random_key(key)) {
        std::cerr << "/dev/urandom cannot be read\n";
        return 1;
    }
    // The key to stderr only: `>> sessions` appends the line and leaves the key on the screen.
    std::cerr << "key for session " << session << ": " << hex_of(key) << '\n';
    std::cout << session << ' ' << account << ' ' << stored_text(key) << ' ' << rate << ' ' << burst
              << ' ' << cancel << ' ' << role << '\n';
    return 0;
}

constexpr auto kActions = std::to_array<std::pair<std::string_view, AdminAction>>({
    {"halt", AdminAction::HALT_SYMBOL},
    {"resume", AdminAction::RESUME_SYMBOL},
    {"close", AdminAction::CLOSE_SYMBOL},
    {"move-symbol", AdminAction::MOVE_SYMBOL},
    {"cancel-symbol-orders", AdminAction::CANCEL_SYMBOL_ORDERS},
    {"add-account", AdminAction::ADD_ACCOUNT},
    {"suspend", AdminAction::SUSPEND_ACCOUNT},
    {"resume-account", AdminAction::RESUME_ACCOUNT},
    {"set-account-class", AdminAction::SET_ACCOUNT_CLASS},
    {"adjust-balance", AdminAction::ADJUST_BALANCE},
    {"kill", AdminAction::KILL},
    {"cancel-account-orders", AdminAction::CANCEL_ACCOUNT_ORDERS},
    {"snapshot", AdminAction::SNAPSHOT},
    {"set", AdminAction::SET},
    {"balance", AdminAction::BALANCE},
    {"set-mark-price", AdminAction::SET_MARK_PRICE},
    {"settle-symbol", AdminAction::SETTLE_SYMBOL},
    {"funding", AdminAction::FUNDING},
    {"pay-insurance", AdminAction::PAY_INSURANCE},
    {"liquidate", AdminAction::LIQUIDATE},
    {"deleverage", AdminAction::DELEVERAGE},
    {"sessions", AdminAction::SESSIONS},
    {"kick", AdminAction::KICK},
    {"reload-sessions", AdminAction::RELOAD_SESSIONS},
    {"probe", AdminAction::PROBE},
    {"switchover", AdminAction::SWITCHOVER},
    {"withdraw-hold", AdminAction::WITHDRAW_HOLD},
    {"withdraw-settle", AdminAction::WITHDRAW_SETTLE},
    {"withdraw-cancel", AdminAction::WITHDRAW_CANCEL},
    {"adjust-balance-nowait", AdminAction::ADJUST_BALANCE_NOWAIT},
    {"await-result", AdminAction::AWAIT_RESULT},
    {"end-of-day", AdminAction::END_OF_DAY},
    {"auction-start", AdminAction::AUCTION_START},
    {"uncross", AdminAction::UNCROSS},
    {"volatility-halt", AdminAction::VOLATILITY_HALT},
    {"reload-reference", AdminAction::RELOAD_REFERENCE},
    {"delist", AdminAction::DELIST_SYMBOL},
    {"halt-all", AdminAction::HALT_ALL},
    {"resume-all", AdminAction::RESUME_ALL},
});

int admin(int argc, char** argv) {
    const std::string socket{argv[2]};
    const std::string_view name{argv[3]};
    oeme::wire::AdminRequest request{.request = 1};
    bool known = false;
    for (const auto& [spelled, action] : kActions) {
        if (spelled == name) {
            request.action = action;
            known = true;
        }
    }
    if (!known) {
        std::cerr << "unknown action: " << name << '\n';
        return usage();
    }
    std::string_view text;
    for (int i = 4; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (request.action == AdminAction::SET && !arg.starts_with("operator=")) {
            if (!text.empty()) {
                return usage();
            }
            text = arg;
            continue;
        }
        const std::size_t equals = arg.find('=');
        std::int64_t value = 0;
        const std::string_view digits =
            equals == std::string_view::npos ? std::string_view{} : arg.substr(equals + 1);
        const auto [end, failed] =
            std::from_chars(digits.data(), digits.data() + digits.size(), value);
        if (digits.empty() || failed != std::errc{} || end != digits.data() + digits.size()) {
            std::cerr << "not field=number: " << arg << '\n';
            return 2;
        }
        const std::string_view field = arg.substr(0, equals);
        // symbol= and currency= are 32-bit on the wire: a larger number is refused, not truncated.
        const bool narrow = field == "symbol" || field == "currency";
        if (narrow
            && (value < std::numeric_limits<std::int32_t>::min()
                || value > std::numeric_limits<std::int32_t>::max())) {
            std::cerr << field << "=" << value << " is outside a 32-bit number\n";
            return 2;
        }
        if (field == "symbol") {
            request.symbol = static_cast<std::int32_t>(value);
        } else if (field == "uid") {
            request.uid = value;
        } else if (field == "value" || field == "session") {
            request.value = value;
        } else if (field == "transaction") {
            request.transaction = value;
        } else if (field == "currency") {
            request.currency = static_cast<std::int32_t>(value);
        } else if (field == "operator" && value >= 0 && value <= 0xFFFF'FFFF) {
            request.operator_id = static_cast<std::uint32_t>(value);
        } else {
            std::cerr << "unknown field: " << field << '\n';
            return 2;
        }
    }
    std::string error;
    const std::optional<oeme::client::AdminAnswer> answer =
        oeme::client::ask_admin(socket, request, text, std::chrono::seconds{60}, error);
    if (!answer) {
        std::cerr << error << '\n';
        return 1;
    }
    std::printf("%s\n", std::string{oeme::wire::result_name(answer->result)}.c_str());
    if (!answer->text.empty()) {
        std::cout << answer->text << (answer->text.ends_with('\n') ? "" : "\n");
    }
    // ACCEPTED is neither: the command is in the sequence and its result not known yet.
    if (answer->result == static_cast<std::int32_t>(oeme::core::CommandResultCode::ACCEPTED)) {
        return 3;
    }
    return answer->result == static_cast<std::int32_t>(oeme::core::CommandResultCode::SUCCESS) ? 0
                                                                                               : 1;
}

int report(const oeme::config::LoadedConfig& loaded) {
    for (const std::string& error : loaded.errors) {
        std::cerr << error << '\n';
    }
    return loaded.ok() ? 0 : 1;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        return usage();
    }
    const std::string_view command{argv[1]};
    if (command == "--version" && argc == 2) {
        std::cout << oeme::core::release_line("oeme-config") << '\n';
        return 0;
    }
    if (command == "admin") {
        return argc >= 4 ? admin(argc, argv) : usage();
    }
    if (command == "new-session") {
        return argc >= 4 ? new_session(argc, argv) : usage();
    }
    if (command == "new-key" && argc == 2) {
        return new_key();
    }
    if (command == "hash-key" && argc == 3) {
        return hash_key(argv[2]);
    }
    if (command == "table" && argc == 2) {
        std::cout << oeme::config::settings_markdown();
        return 0;
    }
    if (command == "reference" && argc == 2) {
        std::cout << oeme::config::reference_markdown();
        return 0;
    }
    if (command == "check-reference" && argc == 3) {
        const oeme::config::LoadedReference loaded = oeme::config::load_reference(argv[2]);
        for (const std::string& error : loaded.errors) {
            std::cerr << error << '\n';
        }
        if (!loaded.ok()) {
            return 1;
        }
        std::printf(
            "%s: ok, %zu symbols, %zu account classes, %zu account ranges, %zu deposit ranges\n",
            argv[2], loaded.data.symbols.size(), loaded.data.account_classes.size(),
            loaded.data.accounts.size(), loaded.data.deposits.size());
        return 0;
    }
    if (command != "check" && command != "print") {
        return usage();
    }

    oeme::config::ConfigSources sources;
    sources.environment = [](const char* name) -> const char* { return std::getenv(name); };
    auto secrets = oeme::config::Secrets::HIDDEN;
    for (int i = 2; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg == "--set" && i + 1 < argc) {
            sources.sets.emplace_back(argv[++i]);
        } else if (arg == "--show-secrets" && command == "print") {
            secrets = oeme::config::Secrets::SHOWN;
        } else if (!arg.starts_with("--") && sources.file.empty()) {
            sources.file = argv[i];
        } else {
            return usage();
        }
    }
    if (command == "check" && sources.file.empty()) {
        return usage();
    }

    const oeme::config::LoadedConfig loaded = oeme::config::load_config(sources);
    if (const int failed = report(loaded); failed != 0) {
        return failed;
    }
    if (command == "check") {
        std::printf(
            "%s: ok, fingerprint %016llx\n", sources.file.string().c_str(),
            static_cast<unsigned long long>(oeme::core::config_fingerprint(loaded.config.core)));
        return 0;
    }
    std::cout << oeme::config::print_config(loaded.config, secrets);
    return 0;
}
