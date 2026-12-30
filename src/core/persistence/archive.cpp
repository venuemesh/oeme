// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/archive.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include "oeme/core/common/failpoint.hpp"

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <fstream>
#include <optional>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

namespace oeme::core {

bool is_snapshot_part_tail(std::string_view tail) noexcept {
    if (!tail.ends_with(kSnapshotExtension)) {
        return false;
    }
    tail.remove_suffix(kSnapshotExtension.size());
    for (const SnapshotModule module :
         {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE, SnapshotModule::SESSIONS,
          SnapshotModule::DESCRIPTOR}) {
        const std::string_view tag = file_tag(module);
        if (tail.size() > tag.size() && tail.starts_with(tag)
            && std::ranges::all_of(tail.substr(tag.size()),
                                   [](char c) { return c >= '0' && c <= '9'; })) {
            return true;
        }
    }
    return false;
}

namespace {

struct Closed {
    std::uint64_t epoch = 0;
    std::int64_t number = 0;
    bool journal = false;
    std::int64_t partition = 0;
    std::filesystem::path file{};

    [[nodiscard]] auto key() const { return std::tie(epoch, number, journal, partition); }
};

/// `increment(ec)`, not a range-for: a range-for throws on a listing error.
template <class Fn>
void for_each_entry(const std::filesystem::path& folder,
                    std::error_code& opened,
                    std::error_code& listing,
                    Fn&& on_entry) {
    std::filesystem::directory_iterator it{folder, opened};
    if (opened) {
        return;
    }
    const std::filesystem::directory_iterator end;
    while (it != end) {
        on_entry(*it);
        if (!failpoint::pass("folder.list")) {
            listing = std::error_code{errno, std::generic_category()};
            return;
        }
        it.increment(listing);
        if (listing) {
            return;
        }
    }
}

template <class T>
std::optional<T> number_in(std::string_view text, int base) {
    T value{};
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value, base);
    if (error != std::errc{} || end != text.data() + text.size() || text.empty()) {
        return std::nullopt;
    }
    return value;
}

std::optional<Closed> closed_of(const std::string& name, const std::string& exchange_id) {
    const std::string prefix = exchange_id + "_";
    if (name.starts_with(prefix) && name.ends_with(kSnapshotExtension)) {
        const std::string_view rest = std::string_view{name}.substr(prefix.size());
        const std::size_t cut = rest.find('_');
        if (cut == std::string_view::npos || !is_snapshot_part_tail(rest.substr(cut + 1))) {
            return std::nullopt;
        }
        const auto id = number_in<std::int64_t>(rest.substr(0, cut), 10);
        if (!id.has_value()) {
            return std::nullopt;
        }
        return Closed{.number = *id};
    }
    if (name.starts_with(prefix) && name.ends_with(kJournalExtension)) {
        std::string_view rest = std::string_view{name}.substr(prefix.size());
        rest.remove_suffix(kJournalExtension.size());
        const std::size_t cut = rest.find('_');
        if (cut == std::string_view::npos) {
            return std::nullopt;
        }
        const auto base = number_in<std::int64_t>(rest.substr(0, cut), 10);
        const auto partition = number_in<std::int64_t>(rest.substr(cut + 1), 16);
        if (!base.has_value() || !partition.has_value()) {
            return std::nullopt;
        }
        return Closed{.number = *base, .journal = true, .partition = *partition};
    }
    return std::nullopt;
}

std::string quoted(const std::string& text) {
    std::string out = "'";
    for (const char c : text) {
        if (c == '\'') {
            out += "'\\''";
        } else {
            out += c;
        }
    }
    return out + "'";
}

int run_shell(const std::string& command) {
    posix_spawnattr_t attributes;
    if (posix_spawnattr_init(&attributes) != 0) {
        return -1;
    }
    // The node's threads block the signals it waits for; the command should not inherit that.
    sigset_t none;
    sigemptyset(&none);
    sigset_t defaults;
    sigemptyset(&defaults);
    for (const int signal : {SIGPIPE, SIGTERM, SIGINT, SIGHUP}) {
        sigaddset(&defaults, signal);
    }
    posix_spawnattr_setsigmask(&attributes, &none);
    posix_spawnattr_setsigdefault(&attributes, &defaults);
    posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETSIGMASK | POSIX_SPAWN_SETSIGDEF);
    std::string shell = "sh";
    std::string flag = "-c";
    std::string text = command;
    char* argv[] = {shell.data(), flag.data(), text.data(), nullptr};
    pid_t pid = 0;
    const int spawned = posix_spawn(&pid, "/bin/sh", nullptr, &attributes, argv, environ);
    posix_spawnattr_destroy(&attributes);
    if (spawned != 0) {
        return -1;
    }
    int status = 0;
    while (::waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR) {
            return -1;
        }
    }
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

std::filesystem::path normal(const std::filesystem::path& path) {
    std::error_code error;
    const std::filesystem::path absolute = std::filesystem::absolute(path, error);
    return (error ? path : absolute).lexically_normal();
}

} // namespace

Archive::Archive(std::filesystem::path journal_dir, std::string exchange_id, std::string command)
    : journal_dir_{normal(journal_dir)},
      exchange_id_{std::move(exchange_id)},
      command_{std::move(command)} {}

std::filesystem::path Archive::under_dir(const std::filesystem::path& file) const {
    return normal(file).lexically_relative(journal_dir_);
}

std::filesystem::path Archive::mark_of(const std::filesystem::path& file) const {
    return journal_dir_ / ".archived" / under_dir(file);
}

bool Archive::may_drop(const std::filesystem::path& file) const {
    std::error_code error;
    return std::filesystem::exists(mark_of(file), error);
}

void Archive::dropped(const std::filesystem::path& file) const {
    std::error_code error;
    std::filesystem::remove(mark_of(file), error);
}

std::string Archive::command_for(const std::filesystem::path& file) const {
    std::string out;
    for (std::size_t i = 0; i < command_.size(); ++i) {
        if (command_[i] != '%' || i + 1 == command_.size()) {
            out += command_[i];
            continue;
        }
        switch (command_[i + 1]) {
        case 'p':
            out += quoted(normal(file).string());
            break;
        case 'f':
            out += quoted(under_dir(file).string());
            break;
        case '%':
            out += '%';
            break;
        default:
            out += command_[i];
            out += command_[i + 1];
            break;
        }
        ++i;
    }
    return out;
}

ArchivePass Archive::run() const {
    ArchivePass pass;
    std::vector<Closed> files;
    std::error_code error;
    // A folder that cannot be opened has nothing to copy; a listing cut short fails the pass.
    std::filesystem::path cut_short;
    std::error_code not_opened;
    std::error_code listing;
    const auto list_run = [&](const std::filesystem::directory_entry& run) {
        const std::string name = run.path().filename().string();
        const auto epoch =
            name.starts_with("run-") ? number_in<std::uint64_t>(name.substr(4), 10) : std::nullopt;
        std::error_code kind;
        if (!epoch.has_value() || !run.is_directory(kind)) {
            return;
        }
        std::error_code run_not_opened;
        std::error_code run_listing;
        for_each_entry(run.path(), run_not_opened, run_listing,
                       [&](const std::filesystem::directory_entry& entry) {
                           if (std::optional<Closed> closed =
                                   closed_of(entry.path().filename().string(), exchange_id_)) {
                               closed->epoch = *epoch;
                               closed->file = entry.path();
                               files.push_back(std::move(*closed));
                           }
                       });
        if (run_listing && cut_short.empty()) {
            cut_short = run.path();
        }
    };
    for_each_entry(journal_dir_, not_opened, listing, list_run);
    if (listing && cut_short.empty()) {
        cut_short = journal_dir_;
    }
    if (!cut_short.empty()) {
        pass.failed = 1;
        pass.failed_file = under_dir(cut_short).string();
        pass.failed_status = -1;
    }
    std::ranges::sort(files, {}, &Closed::key);
    // The newest run's newest partition is the one appended to, or will be after a restart.
    if (!files.empty()) {
        const std::uint64_t newest = files.back().epoch;
        const auto open = std::ranges::find_if(files.rbegin(), files.rend(), [&](const Closed& c) {
            return c.journal && c.epoch == newest;
        });
        if (open != files.rend()) {
            files.erase(std::next(open).base());
        }
    }
    const auto now = std::filesystem::file_time_type::clock::now();
    for (const Closed& closed : files) {
        if (may_drop(closed.file)) {
            continue;
        }
        if (pass.failed == 0) {
            const int status =
                failpoint::pass("archive.command") ? run_shell(command_for(closed.file)) : -1;
            if (status == 0) {
                const std::filesystem::path mark = mark_of(closed.file);
                std::filesystem::create_directories(mark.parent_path(), error);
                std::ofstream{mark};
                if (may_drop(closed.file)) {
                    ++pass.archived;
                    continue;
                }
            } else if (!std::filesystem::exists(closed.file, error)) {
                continue; // deleted while the pass ran, so archived before
            }
            pass.failed = 1;
            pass.failed_file = under_dir(closed.file).string();
            pass.failed_status = status;
        }
        ++pass.pending;
        const auto written = std::filesystem::last_write_time(closed.file, error);
        if (!error) {
            pass.oldest_pending_s = std::max<std::int64_t>(
                pass.oldest_pending_s,
                std::chrono::duration_cast<std::chrono::seconds>(now - written).count());
        }
    }
    return pass;
}

} // namespace oeme::core
