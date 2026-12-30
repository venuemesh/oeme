// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/persistence/archive.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <utility>
#include <stdexcept>
#include <span>
#include <mutex>
#include <string>
#include <system_error>
#include <vector>

namespace oeme::core {

// Out-of-line destructor: inline, sources with and without RTTI emit differing vtables (-Wodr).
class JournalUnreadable : public std::system_error {
public:
    JournalUnreadable(std::error_code why, const std::string& what)
        : std::system_error{why, what} {}
    JournalUnreadable(const JournalUnreadable&) = default;
    JournalUnreadable& operator=(const JournalUnreadable&) = default;
    ~JournalUnreadable() override;
};

/// Thread-safe; a write returns true only once the bytes are durable.
class SnapshotStorage {
public:
    SnapshotStorage() = default;
    SnapshotStorage(const SnapshotStorage&) = delete;
    SnapshotStorage& operator=(const SnapshotStorage&) = delete;
    virtual ~SnapshotStorage() = default;

    /// Overwriting an existing part fails rather than replaces it.
    [[nodiscard]] virtual bool store(std::int64_t snapshot_id,
                                     std::int64_t sequence,
                                     std::int64_t timestamp,
                                     SnapshotModule module,
                                     std::int32_t instance,
                                     std::span<const std::byte> body) = 0;

    [[nodiscard]] virtual std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                                     SnapshotModule module,
                                                                     std::int32_t instance) = 0;

    [[nodiscard]] virtual bool exists(std::int64_t snapshot_id,
                                      SnapshotModule module,
                                      std::int32_t instance) = 0;

    [[nodiscard]] virtual bool start_journal(std::int64_t snapshot_id) = 0;

    [[nodiscard]] virtual bool append_journal(std::span<const std::byte> block) = 0;

    [[nodiscard]] virtual bool append_journal_unsynced(std::span<const std::byte> block) {
        return append_journal(block);
    }
    [[nodiscard]] virtual bool sync_journal() { return true; }

    [[nodiscard]] virtual std::error_code journal_error() const { return {}; }

    [[nodiscard]] virtual std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) = 0;

    /// Per partition: a torn frame can only end a partition (a restart begins a new one), and
    /// concatenated it would sit mid-stream and look like damage.
    [[nodiscard]] virtual std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t snapshot_id) {
        std::optional<std::vector<std::byte>> whole = read_journal(snapshot_id);
        if (!whole.has_value()) {
            return std::nullopt;
        }
        std::vector<std::vector<std::byte>> parts;
        parts.push_back(std::move(*whole));
        return parts;
    }

    [[nodiscard]] virtual bool sync_journal_parts(std::int64_t /*base*/) { return true; }

    /// Sets the journal aside; appending to it would make the next recovery replay both.
    [[nodiscard]] virtual bool discard_journal(std::int64_t snapshot_id) = 0;

    // A standby's journal is trimmed from the front, so its first partition may have any number.

    [[nodiscard]] virtual std::vector<std::int32_t> journal_partitions(std::int64_t base) {
        const std::optional<std::vector<std::vector<std::byte>>> parts = read_journal_parts(base);
        std::vector<std::int32_t> partitions;
        for (std::size_t i = 0; parts.has_value() && i < parts->size(); ++i) {
            partitions.push_back(static_cast<std::int32_t>(i + 1));
        }
        return partitions;
    }
    [[nodiscard]] virtual std::optional<std::vector<std::byte>> read_journal_partition(
        std::int64_t base,
        std::int32_t partition) {
        std::optional<std::vector<std::vector<std::byte>>> parts = read_journal_parts(base);
        if (!parts.has_value() || partition < 1
            || static_cast<std::size_t>(partition) > parts->size()) {
            return std::nullopt;
        }
        return std::move((*parts)[static_cast<std::size_t>(partition - 1)]);
    }
    template <typename Fn>
    bool for_each_journal_partition(std::int64_t base, Fn&& on_partition) {
        const std::vector<std::int32_t> partitions = journal_partitions(base);
        for (std::size_t i = 0; i < partitions.size(); ++i) {
            const auto partition = static_cast<std::int32_t>(i + 1);
            const std::optional<std::vector<std::byte>> bytes =
                read_journal_partition(base, partition);
            if (!bytes.has_value()) {
                throw JournalUnreadable{std::make_error_code(std::errc::no_such_file_or_directory),
                                        "journal for snapshot " + std::to_string(base)
                                            + " is missing partition " + std::to_string(partition)
                                            + " but has partition "
                                            + std::to_string(partitions.back())};
            }
            on_partition(partition, i + 1 == partitions.size(), std::span<const std::byte>{*bytes});
        }
        return !partitions.empty();
    }

    /// Never the partition being appended to.
    [[nodiscard]] virtual bool truncate_journal_partition(std::int64_t /*base*/,
                                                          std::int32_t /*partition*/,
                                                          std::size_t /*bytes*/) {
        return false;
    }
    /// Never the partition being appended to.
    [[nodiscard]] virtual bool drop_journal_partition(std::int64_t /*base*/,
                                                      std::int32_t /*partition*/) {
        return false;
    }
    [[nodiscard]] virtual std::vector<std::int64_t> snapshot_ids(SnapshotModule /*module*/,
                                                                 std::int32_t /*instance*/) {
        return {};
    }
    /// A base's snapshot may be incomplete: the journal moves to it before its parts are stored.
    [[nodiscard]] virtual std::vector<std::int64_t> journal_base_ids() { return {}; }
    [[nodiscard]] virtual bool drop_snapshot(std::int64_t /*snapshot_id*/) { return false; }
    [[nodiscard]] virtual std::optional<std::uint64_t> snapshot_bytes(
        std::int64_t /*snapshot_id*/) {
        return std::nullopt;
    }

    [[nodiscard]] virtual std::optional<std::size_t> read_journal_at(std::int64_t base,
                                                                     std::int32_t partition,
                                                                     std::size_t offset,
                                                                     std::span<std::byte> into) {
        const std::optional<std::vector<std::byte>> whole = read_journal_partition(base, partition);
        if (!whole.has_value()) {
            return std::nullopt;
        }
        if (offset >= whole->size()) {
            return 0;
        }
        const std::size_t count = std::min(into.size(), whole->size() - offset);
        std::copy_n(whole->begin() + static_cast<std::ptrdiff_t>(offset), count, into.begin());
        return count;
    }
    [[nodiscard]] virtual std::optional<std::int64_t> journal_base_now() { return std::nullopt; }

    /// An unreadable frame below this store's own appends is damage, not a write in progress.
    struct JournalPosition {
        std::int64_t base = 0;
        std::int32_t partition = 0;
        std::size_t written = 0;
    };
    [[nodiscard]] virtual std::optional<JournalPosition> journal_position_now() {
        return std::nullopt;
    }
};

class NullSnapshotStorage final : public SnapshotStorage {
public:
    [[nodiscard]] bool store(std::int64_t,
                             std::int64_t,
                             std::int64_t,
                             SnapshotModule,
                             std::int32_t,
                             std::span<const std::byte>) override {
        return true;
    }
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t,
                                                             SnapshotModule,
                                                             std::int32_t) override {
        return std::nullopt;
    }
    [[nodiscard]] bool exists(std::int64_t, SnapshotModule, std::int32_t) override { return false; }
    [[nodiscard]] bool start_journal(std::int64_t) override { return true; }
    [[nodiscard]] bool append_journal(std::span<const std::byte>) override { return true; }
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(std::int64_t) override {
        return std::nullopt;
    }
    [[nodiscard]] bool discard_journal(std::int64_t) override { return true; }
    [[nodiscard]] std::vector<std::int32_t> journal_partitions(std::int64_t) override { return {}; }
};

class MemorySnapshotStorage final : public SnapshotStorage {
public:
    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override;
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override;
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override;
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override;
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override;
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override;
    [[nodiscard]] bool truncate_journal_partition(std::int64_t base,
                                                  std::int32_t partition,
                                                  std::size_t bytes) override;
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override;
    [[nodiscard]] std::vector<std::int64_t> snapshot_ids(SnapshotModule module,
                                                         std::int32_t instance) override;
    [[nodiscard]] std::vector<std::int64_t> journal_base_ids() override;
    [[nodiscard]] bool drop_snapshot(std::int64_t snapshot_id) override;
    [[nodiscard]] std::optional<std::uint64_t> snapshot_bytes(std::int64_t snapshot_id) override;
    [[nodiscard]] std::optional<std::size_t> read_journal_at(std::int64_t base,
                                                             std::int32_t partition,
                                                             std::size_t offset,
                                                             std::span<std::byte> into) override;
    [[nodiscard]] std::optional<std::int64_t> journal_base_now() override;
    [[nodiscard]] std::optional<JournalPosition> journal_position_now() override;

    [[nodiscard]] std::size_t discarded_journal_count() const;

    struct LogEntry {
        std::int64_t sequence = 0;
        std::int64_t timestamp = 0;
        std::int64_t snapshot_id = 0;
        SnapshotModule module = SnapshotModule::RISK_ENGINE;
        std::int32_t instance = 0;

        friend bool operator==(const LogEntry&, const LogEntry&) = default;
    };

    [[nodiscard]] std::vector<LogEntry> log() const;
    [[nodiscard]] std::size_t snapshot_count() const;

private:
    [[nodiscard]] static std::string key(std::int64_t snapshot_id,
                                         SnapshotModule module,
                                         std::int32_t instance);

    mutable std::mutex mutex_;

    std::vector<LogEntry> log_;
    std::vector<std::pair<std::string, std::vector<std::byte>>> snapshots_;
    std::int64_t journal_base_ = 0;
    std::vector<std::pair<std::int64_t, std::vector<std::byte>>> journals_;
    std::vector<std::pair<std::int64_t, std::vector<std::byte>>> discarded_;
};

class JournalObserver {
public:
    virtual ~JournalObserver() = default;
    /// On the syncing thread; the writer may append more meanwhile.
    virtual void before_sync(const std::filesystem::path& file,
                             std::uint64_t synced,
                             std::uint64_t written) = 0;
    virtual int fail_sync() { return 0; }
};

/// Files: `{exchange}_{id}_{tag}{instance}.snapshot`,
/// `{exchange}_{base}_{partition:%04X}.journal`, and the audit log `{exchange}.audit`.
class FileSnapshotStorage final : public SnapshotStorage {
public:
    /// `exchange_id` must be filesystem-safe; it is not sanitised.
    FileSnapshotStorage(std::filesystem::path folder, std::string exchange_id);
    ~FileSnapshotStorage() override;
    FileSnapshotStorage(const FileSnapshotStorage&) = delete;
    FileSnapshotStorage& operator=(const FileSnapshotStorage&) = delete;

    [[nodiscard]] bool store(std::int64_t snapshot_id,
                             std::int64_t sequence,
                             std::int64_t timestamp,
                             SnapshotModule module,
                             std::int32_t instance,
                             std::span<const std::byte> body) override;
    [[nodiscard]] std::optional<std::vector<std::byte>> load(std::int64_t snapshot_id,
                                                             SnapshotModule module,
                                                             std::int32_t instance) override;
    [[nodiscard]] bool exists(std::int64_t snapshot_id,
                              SnapshotModule module,
                              std::int32_t instance) override;
    [[nodiscard]] bool start_journal(std::int64_t snapshot_id) override;
    [[nodiscard]] bool append_journal(std::span<const std::byte> block) override;
    [[nodiscard]] bool append_journal_unsynced(std::span<const std::byte> block) override;
    [[nodiscard]] bool sync_journal() override;
    [[nodiscard]] std::error_code journal_error() const override;
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal(
        std::int64_t snapshot_id) override;
    [[nodiscard]] bool discard_journal(std::int64_t snapshot_id) override;
    [[nodiscard]] bool sync_journal_parts(std::int64_t base) override;
    [[nodiscard]] std::optional<std::vector<std::vector<std::byte>>> read_journal_parts(
        std::int64_t snapshot_id) override;
    [[nodiscard]] std::vector<std::int32_t> journal_partitions(std::int64_t base) override;
    [[nodiscard]] std::optional<std::vector<std::byte>> read_journal_partition(
        std::int64_t base,
        std::int32_t partition) override;
    [[nodiscard]] bool truncate_journal_partition(std::int64_t base,
                                                  std::int32_t partition,
                                                  std::size_t bytes) override;
    [[nodiscard]] bool drop_journal_partition(std::int64_t base, std::int32_t partition) override;
    [[nodiscard]] std::vector<std::int64_t> snapshot_ids(SnapshotModule module,
                                                         std::int32_t instance) override;
    [[nodiscard]] std::vector<std::int64_t> journal_base_ids() override;
    [[nodiscard]] bool drop_snapshot(std::int64_t snapshot_id) override;
    [[nodiscard]] std::optional<std::uint64_t> snapshot_bytes(std::int64_t snapshot_id) override;
    [[nodiscard]] std::optional<std::size_t> read_journal_at(std::int64_t base,
                                                             std::int32_t partition,
                                                             std::size_t offset,
                                                             std::span<std::byte> into) override;
    [[nodiscard]] std::optional<std::int64_t> journal_base_now() override;
    [[nodiscard]] std::optional<JournalPosition> journal_position_now() override;

    void set_max_journal_file_size(std::size_t bytes) noexcept { max_file_size_ = bytes; }

    /// Set before the core starts: the journal thread reads it without a lock.
    void set_journal_observer(JournalObserver* observer) noexcept { observer_ = observer; }

    /// Set before the core starts; a file is deleted only once archived.
    void set_archive(const Archive* archive) noexcept { archive_ = archive; }

    [[nodiscard]] std::filesystem::path snapshot_path(std::int64_t snapshot_id,
                                                      SnapshotModule module,
                                                      std::int32_t instance) const;
    [[nodiscard]] std::filesystem::path journal_path(std::int64_t base,
                                                     std::int32_t partition) const;
    [[nodiscard]] std::filesystem::path main_log_path() const;

private:
    [[nodiscard]] std::int32_t highest_partition(std::int64_t snapshot_id) const;
    [[nodiscard]] std::vector<std::int32_t> listed_partitions(std::int64_t base) const;

    [[nodiscard]] bool append_main_log(std::int64_t snapshot_id,
                                       std::int64_t sequence,
                                       std::int64_t timestamp,
                                       SnapshotModule module,
                                       std::int32_t instance);

    std::filesystem::path folder_;
    std::string exchange_id_;
    std::size_t max_file_size_ = 4'000UL * 1024UL * 1024UL - 256UL * 1024UL;

    std::mutex mutex_; ///< the main log, appended by every shard

    // `journal_mutex_` guards the state below, not held across a write or sync. `sync_mutex_`
    // serialises syncs; a sync uses a dup'd descriptor that stays open whatever the writer does.
    std::mutex journal_mutex_;
    std::mutex sync_mutex_;
    /// Bumped with the partition or base: a sync that finishes after says nothing of the new file.
    std::uint64_t journal_generation_ = 0;
    std::int64_t journal_base_ = 0;
    std::int32_t journal_partition_ = 1;
    std::size_t journal_written_ = 0;
    std::size_t journal_synced_ = 0;
    bool journal_dirty_ = false;
    JournalObserver* observer_ = nullptr;
    const Archive* archive_ = nullptr;

    int journal_fd_ = -1;
    void close_journal() noexcept;

    /// Sticky: on Linux a second fsync succeeds over the pages a failed writeback dropped.
    bool journal_sync_failed_ = false;

    /// Atomic: the writer and the syncer may both fail.
    std::atomic<int> journal_errno_{0};
    void journal_failed(int error) noexcept;
};

} // namespace oeme::core
