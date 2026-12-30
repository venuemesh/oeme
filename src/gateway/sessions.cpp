// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/sessions.hpp"

#include <sys/stat.h>

#include <charconv>
#include <fstream>
#include <initializer_list>
#include <map>
#include <set>
#include <sstream>
#include <string_view>

namespace oeme::gateway {

namespace {

bool parse_key(std::string_view hex, wire::Key& key) {
    if (hex.size() != key.size() * 2) {
        return false;
    }
    for (std::size_t i = 0; i < key.size(); ++i) {
        unsigned value = 0;
        const char* first = hex.data() + 2 * i;
        const auto [end, error] = std::from_chars(first, first + 2, value, 16);
        if (error != std::errc{} || end != first + 2) {
            return false;
        }
        key[i] = static_cast<std::uint8_t>(value);
    }
    return true;
}

template <class T>
bool parse_number(std::string_view text, T& value) {
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

constexpr std::string_view kStoredPrefix = "sha256:";

bool parse_one_key(std::string_view text, wire::Key& stored, bool& raw) {
    if (text.starts_with(kStoredPrefix)) {
        raw = false;
        return parse_key(text.substr(kStoredPrefix.size()), stored);
    }
    wire::Key key{};
    if (!parse_key(text, key)) {
        return false;
    }
    raw = true;
    stored = wire::stored_key(key);
    return true;
}

} // namespace

std::string_view role_name(SessionRole role) noexcept {
    switch (role) {
    case SessionRole::TRADE:
        return "trade";
    case SessionRole::CANCEL_ONLY:
        return "cancel_only";
    case SessionRole::READ_ONLY:
        return "read_only";
    case SessionRole::DROP_COPY:
        return "drop_copy";
    }
    return "trade";
}

bool role_of(std::string_view word, SessionRole& role) noexcept {
    for (const SessionRole each : {SessionRole::TRADE, SessionRole::CANCEL_ONLY,
                                   SessionRole::READ_ONLY, SessionRole::DROP_COPY}) {
        if (word == role_name(each)) {
            role = each;
            return true;
        }
    }
    return false;
}

std::string stored_key_text(const wire::Key& stored) {
    constexpr std::string_view kHex = "0123456789abcdef";
    std::string out{kStoredPrefix};
    for (const std::uint8_t byte : stored) {
        out += kHex[byte >> 4U];
        out += kHex[byte & 0xFU];
    }
    return out;
}

bool same_key(const wire::Key& a, const wire::Key& b) noexcept {
    unsigned differ = 0;
    for (std::size_t i = 0; i < a.size(); ++i) {
        differ |= static_cast<unsigned>(a[i] ^ b[i]);
    }
    return differ == 0;
}

SessionsFile parse_sessions(const std::string& text) {
    SessionsFile out;
    std::set<std::uint32_t> seen;
    std::vector<std::uint32_t> raw_keys;
    std::istringstream lines{text};
    std::string line;
    int number = 0;
    while (std::getline(lines, line)) {
        ++number;
        if (const std::size_t hash = line.find('#'); hash != std::string::npos) {
            line.resize(hash);
        }
        std::istringstream words{line};
        std::vector<std::string> fields;
        for (std::string word; words >> word;) {
            fields.push_back(word);
        }
        if (fields.empty()) {
            continue;
        }
        const std::string at = "line " + std::to_string(number) + ": ";
        if (fields.size() != 6 && fields.size() != 7) {
            out.errors.push_back(at
                                 + "a session is six fields and a seventh if it is not `trade`: "
                                   "session account key rate burst cancel_on_disconnect "
                                   "[trade|cancel_only|read_only|drop_copy]");
            continue;
        }
        SessionConfig session;
        if (!parse_number(fields[0], session.id) || session.id == 0
            || session.id > wire::kMaxSession) {
            out.errors.push_back(at + "the session is 1 to " + std::to_string(wire::kMaxSession));
            continue;
        }
        if (!parse_number(fields[1], session.account)) {
            out.errors.push_back(at + "the account is a number");
            continue;
        }
        const std::string_view keys{fields[2]};
        const std::size_t comma = keys.find(',');
        bool raw = false;
        bool raw_second = false;
        wire::Key second{};
        if (!parse_one_key(keys.substr(0, comma), session.key, raw)
            || (comma != std::string_view::npos
                && !parse_one_key(keys.substr(comma + 1), second, raw_second))) {
            out.errors.push_back(at
                                 + "a key is sha256: and 64 hexadecimal digits, its SHA-256 "
                                   "(oeme-config new-session), or the key itself as 64 "
                                   "hexadecimal digits; two at most, comma-separated");
            continue;
        }
        if (comma != std::string_view::npos) {
            session.second_key = second;
        }
        if (!parse_number(fields[3], session.rate) || session.rate < 0
            || !parse_number(fields[4], session.burst) || session.burst < 0
            || (session.rate > 0 && session.burst == 0)) {
            out.errors.push_back(
                at + "the rate and the burst are numbers of 0 or more; a rate needs a burst");
            continue;
        }
        if (fields[5] == "yes") {
            session.cancel_on_disconnect = true;
        } else if (fields[5] != "no") {
            out.errors.push_back(at + "cancel_on_disconnect is yes or no");
            continue;
        }
        if (fields.size() == 7 && !role_of(fields[6], session.role)) {
            out.errors.push_back(at + "the role is cancel_only, read_only, trade or drop_copy");
            continue;
        }
        if (session.drop_copy() && session.cancel_on_disconnect) {
            out.errors.push_back(at + "a drop-copy session has no orders to cancel on disconnect");
            continue;
        }
        if (!seen.insert(session.id).second) {
            out.errors.push_back(at + "session " + std::to_string(session.id) + " is there twice");
            continue;
        }
        if (raw || raw_second) {
            raw_keys.push_back(session.id);
        }
        out.sessions.push_back(session);
    }
    if (!raw_keys.empty()) {
        // One warning, without the keys or hashes: the log has more readers than the file.
        std::string ids;
        for (std::size_t i = 0; i < raw_keys.size() && i < 10; ++i) {
            ids += (i == 0 ? "" : ", ") + std::to_string(raw_keys[i]);
        }
        if (raw_keys.size() > 10) {
            ids += ", ...";
        }
        out.warnings.push_back(std::to_string(raw_keys.size())
                               + " sessions hold their keys themselves (" + ids
                               + "): write each key's SHA-256 in its place, as oeme-config "
                                 "hash-key prints it");
    }
    return out;
}

SessionsChange change_sessions(const std::vector<SessionConfig>& now,
                               const std::vector<SessionConfig>& read) {
    SessionsChange out;
    std::map<std::uint32_t, const SessionConfig*> before;
    for (const SessionConfig& session : now) {
        before.emplace(session.id, &session);
    }
    std::map<std::uint32_t, SessionConfig> after;
    for (const SessionConfig& session : read) {
        const auto found = before.find(session.id);
        if (found == before.end()) {
            out.added.push_back(session.id);
            after.emplace(session.id, session);
            continue;
        }
        const SessionConfig& was = *found->second;
        if (session.account != was.account || session.drop_copy() != was.drop_copy()) {
            out.refused.push_back(
                "session " + std::to_string(session.id)
                + (session.account != was.account ? " changes its account" : " changes its kind")
                + ": left as it was until a restart");
            after.emplace(session.id, was);
            continue;
        }
        const bool same_second =
            session.second_key.has_value() == was.second_key.has_value()
            && (!session.second_key.has_value() || same_key(*session.second_key, *was.second_key));
        if (!same_key(session.key, was.key) || !same_second || session.rate != was.rate
            || session.burst != was.burst
            || session.cancel_on_disconnect != was.cancel_on_disconnect
            || session.role != was.role) {
            out.changed.push_back(session.id);
        }
        after.emplace(session.id, session);
    }
    for (const SessionConfig& session : now) {
        if (!after.contains(session.id)) {
            out.removed.push_back(session.id);
        }
    }
    for (auto& [id, session] : after) {
        out.sessions.push_back(session);
    }
    return out;
}

SessionsFile read_sessions(const std::string& path) {
    struct stat status{};
    if (::stat(path.c_str(), &status) != 0) {
        return {.sessions = {}, .errors = {path + ": cannot be read"}};
    }
    if ((status.st_mode & (S_IRWXG | S_IRWXO)) != 0) {
        return {.sessions = {},
                .errors = {path + ": holds keys, and others may read it: chmod 600"}};
    }
    std::ifstream in{path};
    if (!in) {
        return {.sessions = {}, .errors = {path + ": cannot be read"}};
    }
    std::ostringstream text;
    text << in.rdbuf();
    SessionsFile out = parse_sessions(text.str());
    for (std::string& error : out.errors) {
        error = path + ": " + error;
    }
    for (std::string& warning : out.warnings) {
        warning = path + ": " + warning;
    }
    return out;
}

} // namespace oeme::gateway
