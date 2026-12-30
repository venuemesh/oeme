// SPDX-License-Identifier: Apache-2.0

#include "oeme/app/admin.hpp"
#include "oeme/app/host_check.hpp"
#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"

#include "oeme/config/config_file.hpp"
#include "oeme/config/profile.hpp"
#include "oeme/config/reference.hpp"

#include "oeme/core/common/release.hpp"

#include <algorithm>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace {

oeme::app::NodeSignals* g_signals = nullptr;

extern "C" void on_signal(int signal) {
    if (g_signals == nullptr) {
        return;
    }
    if (signal == SIGUSR1) {
        g_signals->promote.store(true);
    } else {
        g_signals->stop.store(true);
    }
}

int usage() {
    std::cerr << "usage: oeme-node FILE [--set path=value ...] [--check | --print-config "
                 "[--show-secrets] | --state-hash | --host-check | --rejoin | "
                 "--truncate-damaged-tail]\n       oeme-node --version\n"
                 "  --truncate-damaged-tail: this start only, a primary's journal whose last "
                 "partition ends in damage\n    is cut before it, what is cut logged; damage "
                 "anywhere else still refuses the start\n";
    return oeme::app::kExitCannotStart;
}

} // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view{argv[1]} == "--version") {
        std::cout << oeme::core::release_line("oeme-node") << '\n';
        return oeme::app::kExitStopped;
    }
    oeme::config::ConfigSources sources;
    sources.environment = [](const char* name) -> const char* { return std::getenv(name); };
    bool check = false;
    bool print = false;
    bool state_hash = false;
    bool host_check = false;
    bool rejoin = false;
    bool show_secrets = false;
    bool truncate_tail = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg == "--set" && i + 1 < argc) {
            sources.sets.emplace_back(argv[++i]);
        } else if (arg == "--check") {
            check = true;
        } else if (arg == "--print-config") {
            print = true;
        } else if (arg == "--state-hash") {
            state_hash = true;
        } else if (arg == "--host-check") {
            host_check = true;
        } else if (arg == "--rejoin") {
            rejoin = true;
        } else if (arg == "--show-secrets") {
            show_secrets = true;
        } else if (arg == "--truncate-damaged-tail") {
            truncate_tail = true;
        } else if (!arg.starts_with("--") && sources.file.empty()) {
            sources.file = argv[i];
        } else {
            return usage();
        }
    }
    if (sources.file.empty()
        || static_cast<int>(check) + static_cast<int>(print) + static_cast<int>(state_hash)
                   + static_cast<int>(host_check) + static_cast<int>(rejoin)
                   + static_cast<int>(truncate_tail)
               > 1
        || (show_secrets && !print)) {
        return usage();
    }

    const oeme::config::LoadedConfig loaded = oeme::config::load_config(sources);
    // Only a first start reads the reference file: a bad one staged for a reload blocks no restart.
    const bool starts = !check && !print && !state_hash && !host_check && !rejoin;
    oeme::config::LoadedReference reference;
    bool first = false;
    if (loaded.ok() && (check || starts)) {
        const oeme::app::FirstStart start = oeme::app::first_start(loaded.config);
        // A start refuses it later, in the lifecycle log (Node::run).
        if (!start.error.empty() && check) {
            std::cerr << start.error << '\n';
            return oeme::app::kExitCannotStart;
        }
        first = start.first;
        if (!loaded.config.reference.empty() && (first || check)) {
            reference = oeme::config::load_reference(loaded.config.reference);
        }
    }
    std::vector<std::string> warnings;
    if (loaded.ok() && reference.ok()) {
        const oeme::config::NodeConfig& config = loaded.config;
        warnings = oeme::config::profile::findings(config);
        for (std::string& found : oeme::config::profile::findings(config, reference.data)) {
            if (oeme::config::profile::production(config)) {
                reference.errors.push_back(config.reference + ": " + found);
            } else {
                warnings.push_back(std::move(found));
            }
        }
    }
    if (!first && !reference.ok()) {
        for (std::string& error : reference.errors) {
            warnings.push_back("reference data, not read by this start (the store holds a run; "
                               "reload-reference would refuse it): "
                               + std::move(error));
        }
        reference.errors.clear();
    }
    if (!loaded.ok() || !reference.ok()) {
        for (const std::string& error : loaded.errors) {
            std::cerr << error << '\n';
        }
        for (const std::string& error : reference.errors) {
            std::cerr << error << '\n';
        }
        return oeme::app::kExitCannotStart;
    }
    // A file that holds a secret is the node's alone, as the sessions file is.
    if (const std::string exposed = oeme::config::exposed_secrets(sources.file); !exposed.empty()) {
        std::cerr << exposed << '\n';
        return oeme::app::kExitCannotStart;
    }
    if (const oeme::config::NodeConfig& config = loaded.config;
        config.role != "WITNESS" && config.admin && !config.admin_operators.empty()) {
        const oeme::app::OperatorsFile operators =
            oeme::app::read_operators(config.admin_operators);
        for (const std::string& error : operators.errors) {
            std::cerr << "admin.operators: " << error << '\n';
        }
        if (!operators.errors.empty()) {
            return oeme::app::kExitCannotStart;
        }
    }
    if (check) {
        for (const std::string& warning : warnings) {
            std::cout << "WARN " << warning << '\n';
        }
        std::cout << sources.file.string() << ": ok\n";
        return oeme::app::kExitStopped;
    }
    if (host_check) {
        const std::vector<oeme::app::HostLine> lines =
            oeme::app::host_check(loaded.config, oeme::app::read_host(loaded.config));
        std::cout << oeme::app::host_report(lines);
        const bool failed = std::ranges::any_of(lines, [](const oeme::app::HostLine& line) {
            return line.level == oeme::app::HostLine::Level::FAIL;
        });
        return failed ? oeme::app::kExitCannotStart : oeme::app::kExitStopped;
    }
    if (print) {
        std::cout << oeme::config::print_config(loaded.config, show_secrets
                                                                   ? oeme::config::Secrets::SHOWN
                                                                   : oeme::config::Secrets::HIDDEN);
        return oeme::app::kExitStopped;
    }
    if (state_hash) {
        // Meant for a stopped node's folder: a running node changes it underneath.
        const oeme::app::FolderState state = oeme::app::folder_state(loaded.config);
        if (!state.error.empty()) {
            std::cerr << sources.file.string() << ": " << state.error << '\n';
            return oeme::app::kExitCannotStart;
        }
        char hash[17];
        std::snprintf(hash, sizeof(hash), "%016llx", static_cast<unsigned long long>(state.hash));
        std::cout << "role " << state.role << " epoch " << state.epoch << " sequence "
                  << state.sequence << " state_hash " << hash << '\n';
        return oeme::app::kExitStopped;
    }

    if (rejoin) {
        const oeme::config::NodeConfig& config = loaded.config;
        if (config.standby_of.empty() || !config.pipeline.replication
            || config.journal_dir.empty()) {
            std::cerr << "--rejoin needs standby.of, replication.enabled and journal.dir\n";
            return oeme::app::kExitCannotStart;
        }
        const std::filesystem::path file = std::filesystem::path{config.journal_dir} / "node.state";
        // Unreadable is not absent: its epoch may be newer than the configuration's.
        const oeme::app::NodeStateFile state = oeme::app::read_node_state_file(file);
        if (!state.error.empty()) {
            std::cerr << state.error << '\n';
            return oeme::app::kExitCannotStart;
        }
        const std::uint64_t epoch =
            state.state.has_value() ? state.state->epoch : static_cast<std::uint64_t>(config.epoch);
        if (!oeme::app::write_node_state(file, {.role = "STANDBY", .epoch = epoch})) {
            std::cerr << file.string() << ": cannot be written\n";
            return oeme::app::kExitCannotStart;
        }
    }
    oeme::app::LifecycleLog log{loaded.config.name};
    for (const std::string& warning : warnings) {
        log.event("profile_warning", {{"why", warning}});
    }
    oeme::app::NodeSignals signals;
    g_signals = &signals;
    struct sigaction action{};
    action.sa_handler = on_signal;
    sigemptyset(&action.sa_mask);
    for (const int signal : {SIGTERM, SIGINT, SIGUSR1}) {
        sigaction(signal, &action, nullptr);
    }
    std::signal(SIGPIPE, SIG_IGN);
    oeme::app::Node node{loaded.config, std::move(reference.data), log};
    if (truncate_tail) {
        node.truncate_damaged_tail();
    }
    return node.run(signals);
}
