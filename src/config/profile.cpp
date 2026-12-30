// SPDX-License-Identifier: Apache-2.0
#include "oeme/config/profile.hpp"

#include <algorithm>
#include <charconv>
#include <system_error>
#include <utility>

namespace oeme::config::profile {

namespace {

bool loopback(std::string_view host) {
    if (host.starts_with('[') && host.ends_with(']')) {
        host = host.substr(1, host.size() - 2);
    }
    return host.starts_with("127.") || host == "::1" || host == "localhost";
}

std::string remote_in(std::string_view list) {
    while (!list.empty()) {
        const std::size_t comma = std::min(list.find(','), list.size());
        const std::string_view one = list.substr(0, comma);
        list = comma < list.size() ? list.substr(comma + 1) : std::string_view{};
        const std::string_view host = one.substr(0, one.rfind(':'));
        if (!host.empty() && !loopback(host)) {
            return std::string{host};
        }
    }
    return {};
}

bool witness(const NodeConfig& config) {
    return config.role == "WITNESS";
}

/// Dotted decimal: an IPv4 literal needs no resolver.
bool ipv4(std::string_view host) {
    int parts = 0;
    for (;;) {
        const std::size_t dot = host.find('.');
        const std::string_view part = host.substr(0, dot);
        unsigned value = 0;
        const auto [end, error] = std::from_chars(part.data(), part.data() + part.size(), value);
        if (part.empty() || part.size() > 3 || error != std::errc{}
            || end != part.data() + part.size() || value > 255) {
            return false;
        }
        ++parts;
        if (dot == std::string_view::npos) {
            return parts == 4;
        }
        host.remove_prefix(dot + 1);
    }
}

bool admin_served(const NodeConfig& config) {
    return config.admin && !witness(config);
}

} // namespace

bool production(const NodeConfig& config) {
    return config.profile == kProduction;
}

std::string archive(const NodeConfig& config) {
    if (witness(config) || !config.pipeline.journaling_enabled
        || !config.journal_archive_command.empty()) {
        return {};
    }
    return "journal.archive_command: empty with the journal on: closed partitions and snapshot "
           "parts are deleted unarchived, and a lost disk loses the market's history "
           "(archive-copy.sh)";
}

std::string cluster_key(const NodeConfig& config) {
    if (!config.replication_key_file.empty()) {
        return {};
    }
    const auto found = [](std::string_view setting, const std::string& host) {
        return "replication.key_file: empty while " + std::string{setting} + " names " + host
               + ", not loopback: whoever reaches the port is believed";
    };
    if (witness(config)) {
        return loopback(config.witness_listen_address)
                   ? std::string{}
                   : found("witness.listen_address", config.witness_listen_address);
    }
    // A standby binds the replication port once promoted, as its primary does now.
    const bool binds = config.pipeline.replication || config.replication_async_port != 0;
    if (binds && !loopback(config.replication_address)) {
        return found("replication.address", config.replication_address);
    }
    if (const std::string host = remote_in(config.standby_of); !host.empty()) {
        return found("standby.of", host);
    }
    if (const std::string host = remote_in(config.witness_address); !host.empty()) {
        return found("witness.address", host);
    }
    return {};
}

std::string witness_by_name(const NodeConfig& config) {
    if (witness(config)) {
        return {}; // a witness listens on witness.listen_address, an address already
    }
    std::string_view list = config.witness_address;
    while (!list.empty()) {
        const std::size_t comma = std::min(list.find(','), list.size());
        std::string_view one = list.substr(0, comma);
        list = comma < list.size() ? list.substr(comma + 1) : std::string_view{};
        while (!one.empty() && (one.front() == ' ' || one.front() == '\t')) {
            one.remove_prefix(1);
        }
        while (!one.empty() && (one.back() == ' ' || one.back() == '\t')) {
            one.remove_suffix(1);
        }
        const std::string_view host = one.substr(0, one.rfind(':'));
        if (!host.empty() && !ipv4(host) && host != "localhost") {
            return "witness.address: names " + std::string{host}
                   + ", not an address: it is resolved with a blocking lookup on each connection, "
                     "and a slow resolver can let the lease lapse and fail the primary over";
        }
    }
    return {};
}

std::string adjust_limit(const NodeConfig& config) {
    if (!admin_served(config) || config.admin_adjust_limit != 0) {
        return {};
    }
    return "admin.adjust_limit: 0 with the admin socket on: one adjust-balance may move any amount";
}

std::string operators(const NodeConfig& config) {
    if (!admin_served(config) || !config.admin_operators.empty()) {
        return {};
    }
    return "admin.operators: empty with the admin socket on: no request is tied to the person "
           "who sent it";
}

std::string funding_without_index(const NodeConfig& config) {
    if (witness(config) || config.futures_funding_interval_s == 0
        || config.futures_mark_source != "BOOK") {
        return {};
    }
    return "futures.funding_interval_s: set with futures.mark_source BOOK: funding is from the "
           "premium over an index feeder's marks, which BOOK has none of, so it never funds";
}

std::string admin_marks_without_admin(const NodeConfig& config) {
    if (witness(config) || config.futures_mark_source != "ADMIN" || config.admin) {
        return {};
    }
    return "futures.mark_source: ADMIN with admin.enabled false: no feeder can send a mark, and "
           "the futures desk never marks";
}

std::vector<std::string> unbanded_symbols(const ReferenceData& data) {
    std::vector<std::string> out;
    for (const ReferenceSymbol& symbol : data.symbols) {
        if (symbol.status == "TRADING" && symbol.spec.band_bps == 0) {
            out.push_back("symbol " + std::to_string(symbol.spec.symbol_id)
                          + ": band_bps 0 while TRADING: its orders may trade at any price");
        }
    }
    return out;
}

std::vector<std::string> halts_without_ticks(const NodeConfig& config, const ReferenceData& data) {
    std::vector<std::string> out;
    if (config.tick_ms != 0) {
        return out;
    }
    for (const ReferenceSymbol& symbol : data.symbols) {
        if (symbol.halt_bps > 0) {
            out.push_back("symbol " + std::to_string(symbol.spec.symbol_id)
                          + ": halt_bps set while node.tick_ms is 0: no tick ends the halt's "
                            "auction or moves its reference");
        }
    }
    return out;
}

std::vector<std::string> findings(const NodeConfig& config) {
    std::vector<std::string> out;
    for (std::string found :
         {archive(config), cluster_key(config), witness_by_name(config), adjust_limit(config),
          operators(config), funding_without_index(config), admin_marks_without_admin(config)}) {
        if (!found.empty()) {
            out.push_back(std::move(found));
        }
    }
    return out;
}

std::vector<std::string> findings(const NodeConfig& config, const ReferenceData& data) {
    std::vector<std::string> out = unbanded_symbols(data);
    for (std::string& found : halts_without_ticks(config, data)) {
        out.push_back(std::move(found));
    }
    return out;
}

} // namespace oeme::config::profile
