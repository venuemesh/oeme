// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>

namespace oeme::core {

/// The extensions of a node's files: a snapshot's modules, a journal's partitions, the audit log.
inline constexpr std::string_view kSnapshotExtension = ".snapshot";
inline constexpr std::string_view kJournalExtension = ".journal";
inline constexpr std::string_view kAuditExtension = ".audit";

/// Whether `tail` is what follows `{exchange}_{id}_` in a snapshot part's name: a module's tag and
/// its instance (`RE0`, `ME3`), then the extension. Another exchange's longer name puts more there.
[[nodiscard]] bool is_snapshot_part_tail(std::string_view tail) noexcept;

struct ArchivePass {
    std::size_t archived = 0;
    std::size_t failed = 0;
    std::size_t pending = 0;
    std::int64_t oldest_pending_s = 0;
    std::string failed_file{};
    int failed_status = 0;
};

/// `%p`/`%f`/`%%` expand in `/bin/sh -c`; exit 0 means durably copied, and after a crash a file
/// may be copied twice. A store deletes only copied files: the journal is the trading record.
class Archive {
public:
    Archive(std::filesystem::path journal_dir, std::string exchange_id, std::string command);

    ArchivePass run() const;

    [[nodiscard]] bool may_drop(const std::filesystem::path& file) const;
    void dropped(const std::filesystem::path& file) const;

    [[nodiscard]] std::string command_for(const std::filesystem::path& file) const;

private:
    [[nodiscard]] std::filesystem::path under_dir(const std::filesystem::path& file) const;
    [[nodiscard]] std::filesystem::path mark_of(const std::filesystem::path& file) const;

    std::filesystem::path journal_dir_;
    std::string exchange_id_;
    std::string command_;
};

} // namespace oeme::core
