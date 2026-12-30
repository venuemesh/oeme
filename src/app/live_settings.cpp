// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/live_settings.hpp"

#include "oeme/config/settings.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/wire/order_entry.hpp"

#include <array>
#include <vector>

namespace oeme::app {

namespace {

// Not the funding interval: a node taking over must count funding periods as this one did.
constexpr std::array<std::string_view, 12> kAppliedLive{
    "snapshot.interval_s",     "snapshot.keep",
    "node.balance_report_s",   "node.stall_s",
    "journal.archive_poll_ms", "gateway.heartbeat_ms",
    "gateway.idle_timeout_ms", "futures.liquidation_band_bps",
    "futures.funding_cap_bps", "gateway.busy_percent",
    "admin.adjust_limit",      "admin.client_timeout_ms",
};

constexpr auto kSuccess = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS);
constexpr auto kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);

} // namespace

std::span<const std::string_view> applied_live() noexcept {
    return kAppliedLive;
}

SettingChange change_setting(config::NodeConfig& live, std::string_view text) {
    const std::size_t equals = text.find('=');
    const std::string_view path = text.substr(0, equals);
    const config::Setting* row = config::find_setting(path);
    if (row == nullptr) {
        return {.result = kField, .text = "no setting " + std::string{path}, .path = {}};
    }
    const std::string now = config::written(*row, row->get(live));
    if (equals == std::string_view::npos) {
        return {.result = kSuccess,
                .text = std::string{path} + " = " + now + " ("
                        + std::string{config::name_of(row->klass)} + ")",
                .path = {}};
    }
    if (row->klass != config::SettingClass::LIVE) {
        return {.result = kField,
                .text = std::string{path} + " is " + std::string{config::name_of(row->klass)}
                        + ": a restart applies it",
                .path = {}};
    }
    config::EntryValue given;
    given.value = std::string{text.substr(equals + 1)};
    given.type_name = "text";
    given.textual = true;
    config::SettingValue value;
    std::string wanted;
    if (!config::convert(*row, given, value, wanted)) {
        return {.result = kField, .text = std::string{path} + " wants " + wanted, .path = {}};
    }
    if (const std::string wrong = config::check_value(*row, value); !wrong.empty()) {
        return {.result = kField, .text = std::string{path} + ": " + wrong, .path = {}};
    }
    config::NodeConfig changed = live;
    row->set(changed, value);
    if (const std::vector<std::string> errors = config::validate_node(changed); !errors.empty()) {
        return {.result = kField, .text = errors.front(), .path = {}};
    }
    live = std::move(changed);
    return {.result = kSuccess,
            .text = std::string{path} + " = " + config::written(*row, value) + " (was " + now + ")",
            .path = std::string{path}};
}

} // namespace oeme::app
