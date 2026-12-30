// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/storage.hpp"

#include "oeme/core/common/crc32.hpp"
#include "oeme/core/common/failpoint.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <fstream>
#include <limits>
#include <sstream>
#include <system_error>

// POSIX, not iostreams: the standard library cannot express create-new or durable writes.
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace oeme::core {

// The key function: the vtable is emitted once, here, in a source with RTTI.
JournalUnreadable::~JournalUnreadable() = default;

std::string MemorySnapshotStorage::key(std::int64_t snapshot_id,
                                       SnapshotModule module,
                                       std::int32_t instance) {
    return std::to_string(snapshot_id) + "_" + std::string{file_tag(module)}
           + std::to_string(instance);
}

bool MemorySnapshotStorage::store(std::int64_t snapshot_id,
                                  std::int64_t sequence,
                                  std::int64_t timestamp,
                                  SnapshotModule module,
                                  std::int32_t instance,
                                  std::span<const std::byte> body) {
    const std::lock_guard<std::mutex> guard{mutex_};

    const std::string name = key(snapshot_id, module, instance);
    const auto existing = std::ranges::find_if(
        snapshots_, [&name](const auto& entry) { return entry.first == name; });
    if (existing != snapshots_.end()) {
        return false;
    }

    snapshots_.emplace_back(name, std::vector<std::byte>{body.begin(), body.end()});
    log_.push_back(LogEntry{.sequence = sequence,
                            .timestamp = timestamp,
                            .snapshot_id = snapshot_id,
                            .module = module,
                            .instance = instance});
    return true;
}

std::optional<std::vector<std::byte>> MemorySnapshotStorage::load(std::int64_t snapshot_id,
                                                                  SnapshotModule module,
                                                                  std::int32_t instance) {
    const std::lock_guard<std::mutex> guard{mutex_};

    const std::string name = key(snapshot_id, module, instance);
    const auto found = std::ranges::find_if(
        snapshots_, [&name](const auto& entry) { return entry.first == name; });
    if (found == snapshots_.end()) {
        return std::nullopt;
    }
    return found->second;
}

bool MemorySnapshotStorage::exists(std::int64_t snapshot_id,
                                   SnapshotModule module,
                                   std::int32_t instance) {
    return load(snapshot_id, module, instance).has_value();
}

std::vector<MemorySnapshotStorage::LogEntry> MemorySnapshotStorage::log() const {
    const std::lock_guard<std::mutex> guard{mutex_};
    return log_;
}

std::size_t MemorySnapshotStorage::snapshot_count() const {
    const std::lock_guard<std::mutex> guard{mutex_};
    return snapshots_.size();
}

bool MemorySnapshotStorage::start_journal(std::int64_t snapshot_id) {
    const std::lock_guard<std::mutex> guard{mutex_};

    // As on disk, a journal with nothing appended does not exist.
    journal_base_ = snapshot_id;
    return true;
}

bool MemorySnapshotStorage::append_journal(std::span<const std::byte> block) {
    if (block.empty()) {
        return true;
    }
    const std::lock_guard<std::mutex> guard{mutex_};
    const auto found = std::ranges::find_if(
        journals_, [this](const auto& entry) { return entry.first == journal_base_; });
    if (found == journals_.end()) {
        journals_.emplace_back(journal_base_, std::vector<std::byte>{block.begin(), block.end()});
        return true;
    }
    found->second.insert(found->second.end(), block.begin(), block.end());
    return true;
}

std::optional<std::vector<std::byte>> MemorySnapshotStorage::read_journal(
    std::int64_t snapshot_id) {
    const std::lock_guard<std::mutex> guard{mutex_};

    const auto found = std::ranges::find_if(
        journals_, [snapshot_id](const auto& entry) { return entry.first == snapshot_id; });
    if (found == journals_.end()) {
        return std::nullopt;
    }
    return found->second;
}

bool MemorySnapshotStorage::truncate_journal_partition(std::int64_t base,
                                                       std::int32_t partition,
                                                       std::size_t bytes) {
    const std::lock_guard<std::mutex> guard{mutex_};
    const auto found =
        std::ranges::find_if(journals_, [base](const auto& entry) { return entry.first == base; });
    if (partition != 1 || found == journals_.end() || bytes > found->second.size()) {
        return false;
    }
    found->second.resize(bytes);
    return true;
}

bool MemorySnapshotStorage::discard_journal(std::int64_t snapshot_id) {
    const std::lock_guard<std::mutex> guard{mutex_};
    const auto found = std::ranges::find_if(
        journals_, [snapshot_id](const auto& entry) { return entry.first == snapshot_id; });
    if (found != journals_.end()) {
        discarded_.push_back(std::move(*found));
        journals_.erase(found);
    }
    return true;
}

std::vector<std::int64_t> MemorySnapshotStorage::snapshot_ids(SnapshotModule module,
                                                              std::int32_t instance) {
    const std::string suffix = "_" + std::string{file_tag(module)} + std::to_string(instance);
    std::vector<std::int64_t> ids;
    const std::lock_guard<std::mutex> guard{mutex_};
    for (const auto& entry : snapshots_) {
        if (entry.first.size() > suffix.size() && entry.first.ends_with(suffix)) {
            ids.push_back(std::stoll(entry.first.substr(0, entry.first.size() - suffix.size())));
        }
    }
    std::ranges::sort(ids);
    return ids;
}

std::vector<std::int64_t> MemorySnapshotStorage::journal_base_ids() {
    // Empty journals included, as the disk store lists a file cut to 0 bytes.
    std::vector<std::int64_t> bases;
    const std::lock_guard<std::mutex> guard{mutex_};
    for (const auto& entry : journals_) {
        bases.push_back(entry.first);
    }
    std::ranges::sort(bases);
    return bases;
}

bool MemorySnapshotStorage::drop_snapshot(std::int64_t snapshot_id) {
    const std::string prefix = std::to_string(snapshot_id) + "_";
    const std::lock_guard<std::mutex> guard{mutex_};
    std::erase_if(snapshots_,
                  [&prefix](const auto& entry) { return entry.first.starts_with(prefix); });
    return true;
}

std::optional<std::uint64_t> MemorySnapshotStorage::snapshot_bytes(std::int64_t snapshot_id) {
    const std::string prefix = std::to_string(snapshot_id) + "_";
    const std::lock_guard<std::mutex> guard{mutex_};
    std::uint64_t total = 0;
    for (const auto& entry : snapshots_) {
        if (entry.first.starts_with(prefix)) {
            total += entry.second.size();
        }
    }
    return total;
}

std::optional<std::size_t> MemorySnapshotStorage::read_journal_at(std::int64_t base,
                                                                  std::int32_t partition,
                                                                  std::size_t offset,
                                                                  std::span<std::byte> into) {
    const std::lock_guard<std::mutex> guard{mutex_};
    const auto found =
        std::ranges::find_if(journals_, [base](const auto& entry) { return entry.first == base; });
    if (partition != 1 || found == journals_.end()) {
        return std::nullopt;
    }
    const std::vector<std::byte>& bytes = found->second;
    if (offset >= bytes.size()) {
        return 0;
    }
    const std::size_t count = std::min(into.size(), bytes.size() - offset);
    std::copy_n(bytes.begin() + static_cast<std::ptrdiff_t>(offset), count, into.begin());
    return count;
}

std::optional<std::int64_t> MemorySnapshotStorage::journal_base_now() {
    const std::lock_guard<std::mutex> guard{mutex_};
    return journal_base_;
}

std::optional<SnapshotStorage::JournalPosition> MemorySnapshotStorage::journal_position_now() {
    const std::lock_guard<std::mutex> guard{mutex_};
    const std::int64_t base = journal_base_;
    const auto found =
        std::ranges::find_if(journals_, [base](const auto& entry) { return entry.first == base; });
    return JournalPosition{.base = base,
                           .partition = 1,
                           .written = found == journals_.end() ? 0 : found->second.size()};
}

std::size_t MemorySnapshotStorage::discarded_journal_count() const {
    const std::lock_guard<std::mutex> guard{mutex_};
    return discarded_.size();
}

namespace {

// At least four hex digits, more when needed: wrapping past `FFFF` would reuse a name.
std::string partition_suffix(std::int32_t partition) {
    const char* digits = "0123456789ABCDEF";
    auto value = static_cast<std::uint32_t>(partition);

    std::string out;
    do {
        out.push_back(digits[value & 0xFU]);
        value >>= 4;
    } while (value != 0);

    while (out.size() < 4) {
        out.push_back('0');
    }
    std::ranges::reverse(out);
    return out;
}

class Fd {
public:
    explicit Fd(int fd) noexcept : fd_{fd} {}
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    ~Fd() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }
    [[nodiscard]] int get() const noexcept { return fd_; }

private:
    int fd_;
};

bool write_all(int fd, std::span<const std::byte> bytes) {
    const auto* at = reinterpret_cast<const char*>(bytes.data());
    std::size_t left = bytes.size();
    while (left > 0) {
        const ::ssize_t written = ::write(fd, at, left);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        at += written;
        left -= static_cast<std::size_t>(written);
    }
    return true;
}

// Written a slice at a time, each slice's writeback awaited before the next, so journal syncs on
// the same drive queue behind one slice rather than the whole part.
bool write_paced(int fd, std::span<const std::byte> bytes, std::uint64_t offset) {
    constexpr std::size_t kSlice = std::size_t{1} << 20U;
    for (std::size_t at = 0; at < bytes.size(); at += kSlice) {
        const std::span<const std::byte> slice =
            bytes.subspan(at, std::min(kSlice, bytes.size() - at));
        if (!write_all(fd, slice)) {
            return false;
        }
#ifdef __linux__
        // Advice only: a failed writeback is reported by the `fsync` that follows.
        static_cast<void>(::sync_file_range(
            fd, static_cast<std::int64_t>(offset + at), static_cast<std::int64_t>(slice.size()),
            SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER));
#else
        static_cast<void>(offset);
#endif
    }
    return true;
}

// `fsync` on a file does not cover its name.
int sync_directory_error(const std::filesystem::path& folder) {
    const Fd dir{::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
    if (!dir.valid()) {
        return errno;
    }
    return ::fsync(dir.get()) == 0 ? 0 : errno;
}

bool sync_directory(const std::filesystem::path& folder) {
    return sync_directory_error(folder) == 0;
}

// Snapshot file header, 16 bytes big-endian: "ECS"+version (4), body length (8), body CRC-32 (4).
constexpr std::uint64_t kSnapshotFileTag = 0x4543'5301U;
constexpr std::size_t kSnapshotFileHeaderBytes = 16;

enum class ReadOutcome { MISSING, READ, FAILED };

// "Not there" and "there but unreadable" differ: confusing them would let recovery succeed on a
// short replay.
ReadOutcome read_file(const std::filesystem::path& path,
                      std::vector<std::byte>& bytes,
                      std::error_code& why) {
    bytes.clear();
    const bool exists = std::filesystem::exists(path, why);
    if (why) {
        return ReadOutcome::FAILED;
    }
    if (!exists) {
        return ReadOutcome::MISSING;
    }

    const auto stream_failed = [&why] {
        why = errno != 0 ? std::error_code{errno, std::generic_category()}
                         : std::make_error_code(std::errc::io_error);
        return ReadOutcome::FAILED;
    };
    errno = 0;
    std::ifstream in{path, std::ios::binary};
    if (!in) {
        return stream_failed();
    }
    std::array<char, 65536> buffer{};
    while (in.read(buffer.data(), static_cast<std::streamsize>(buffer.size())) || in.gcount() > 0) {
        const auto* start = reinterpret_cast<const std::byte*>(buffer.data());
        bytes.insert(bytes.end(), start, start + in.gcount());
        if (!in) {
            break;
        }
    }
    return in.bad() ? stream_failed() : ReadOutcome::READ;
}

std::optional<std::vector<std::byte>> read_file(const std::filesystem::path& path) {
    std::vector<std::byte> bytes;
    std::error_code why;
    if (read_file(path, bytes, why) != ReadOutcome::READ) {
        return std::nullopt;
    }
    return bytes;
}

} // namespace

FileSnapshotStorage::FileSnapshotStorage(std::filesystem::path folder, std::string exchange_id)
    : folder_{std::move(folder)}, exchange_id_{std::move(exchange_id)} {
    // Not raised here: a store without its folder fails every write instead.
    std::error_code ec;
    std::filesystem::create_directories(folder_, ec);
}

FileSnapshotStorage::~FileSnapshotStorage() {
    close_journal();
}

void FileSnapshotStorage::close_journal() noexcept {
    if (journal_fd_ >= 0) {
        ::close(journal_fd_);
        journal_fd_ = -1;
    }
}

void FileSnapshotStorage::journal_failed(int error) noexcept {
    // EIO when no errno was left, so the failure never reads as "none".
    journal_errno_.store(error != 0 ? error : EIO, std::memory_order_relaxed);
}

std::error_code FileSnapshotStorage::journal_error() const {
    const int error = journal_errno_.load(std::memory_order_relaxed);
    return error == 0 ? std::error_code{} : std::error_code{error, std::generic_category()};
}

std::filesystem::path FileSnapshotStorage::snapshot_path(std::int64_t snapshot_id,
                                                         SnapshotModule module,
                                                         std::int32_t instance) const {
    return folder_
           / (exchange_id_ + "_" + std::to_string(snapshot_id) + "_" + std::string{file_tag(module)}
              + std::to_string(instance) + std::string{kSnapshotExtension});
}

std::filesystem::path FileSnapshotStorage::journal_path(std::int64_t base,
                                                        std::int32_t partition) const {
    return folder_
           / (exchange_id_ + "_" + std::to_string(base) + "_" + partition_suffix(partition)
              + std::string{kJournalExtension});
}

std::filesystem::path FileSnapshotStorage::main_log_path() const {
    return folder_ / (exchange_id_ + std::string{kAuditExtension});
}

bool FileSnapshotStorage::store(std::int64_t snapshot_id,
                                std::int64_t sequence,
                                std::int64_t timestamp,
                                SnapshotModule module,
                                std::int32_t instance,
                                std::span<const std::byte> body) {
    const std::filesystem::path path = snapshot_path(snapshot_id, module, instance);
    // A scratch name per writer, so two writers racing for one id never share a file.
    static std::atomic<std::uint64_t> scratch_counter{0};
    const std::filesystem::path scratch =
        path.string() + "." + std::to_string(::getpid()) + "-"
        + std::to_string(scratch_counter.fetch_add(1, std::memory_order_relaxed)) + ".tmp";

    // Named only when whole and on disk, so a crash cannot leave a truncated file holding the id.
    {
        const Fd file{failpoint::pass("snapshot.open")
                          ? ::open(scratch.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644)
                          : -1};
        if (!file.valid()) {
            return false;
        }

        std::array<std::byte, kSnapshotFileHeaderBytes> header{};
        const auto put = [&header](std::size_t at, std::uint64_t value, std::size_t width) {
            for (std::size_t i = 0; i < width; ++i) {
                header[at + i] = static_cast<std::byte>((value >> (8 * (width - 1 - i))) & 0xFFU);
            }
        };
        put(0, kSnapshotFileTag, 4);
        put(4, body.size(), 8);
        put(12, crc32(body), 4);

        if (!failpoint::pass("snapshot.write") || !write_all(file.get(), header)
            || !write_paced(file.get(), body, header.size()) || !failpoint::pass("snapshot.sync")
            || ::fsync(file.get()) != 0) {
            ::unlink(scratch.c_str());
            return false;
        }
    }

    // `link` is an atomic create-new: unlike `rename`, it fails if the name exists. No lock:
    // each module instance owns its file name.
    const bool linked =
        failpoint::pass("snapshot.link") && ::link(scratch.c_str(), path.c_str()) == 0;
    ::unlink(scratch.c_str());
    if (!linked) {
        return false;
    }
    if (!sync_directory(folder_)) {
        ::unlink(path.c_str());
        return false;
    }

    // The audit line only once the bytes are durable; if it fails the snapshot is removed, so no
    // file exists under an id reported as not written.
    if (!append_main_log(snapshot_id, sequence, timestamp, module, instance)) {
        // Synced, or a crash would bring the file back.
        ::unlink(path.c_str());
        static_cast<void>(sync_directory(folder_));
        return false;
    }
    return true;
}

bool FileSnapshotStorage::append_main_log(std::int64_t snapshot_id,
                                          std::int64_t sequence,
                                          std::int64_t timestamp,
                                          SnapshotModule module,
                                          std::int32_t instance) {
    // Wall-clock time, for operators only: the state machine never sees it.
    const auto wall_clock_millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count();

    std::ostringstream line;
    line << wall_clock_millis << " seq=" << sequence << " timestampNs=" << timestamp
         << " snapshotId=" << snapshot_id << " type=" << file_tag(module)
         << " instance=" << instance << '\n';
    const std::string text = line.str();
    const std::span<const std::byte> bytes{reinterpret_cast<const std::byte*>(text.data()),
                                           text.size()};

    // `O_APPEND` keeps concurrent lines whole but does not cover the two syncs that follow.
    const std::lock_guard<std::mutex> guard{mutex_};

    const Fd log{::open(main_log_path().c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644)};
    if (!log.valid()) {
        return false;
    }
    return write_all(log.get(), bytes) && ::fsync(log.get()) == 0 && sync_directory(folder_);
}

std::optional<std::vector<std::byte>> FileSnapshotStorage::load(std::int64_t snapshot_id,
                                                                SnapshotModule module,
                                                                std::int32_t instance) {
    std::optional<std::vector<std::byte>> file =
        read_file(snapshot_path(snapshot_id, module, instance));
    if (!file.has_value() || file->size() < kSnapshotFileHeaderBytes) {
        return std::nullopt;
    }

    const auto get = [&file](std::size_t at, std::size_t width) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < width; ++i) {
            value = (value << 8) | static_cast<std::uint64_t>((*file)[at + i]);
        }
        return value;
    };
    const std::span<const std::byte> body =
        std::span<const std::byte>{*file}.subspan(kSnapshotFileHeaderBytes);

    if (get(0, 4) != kSnapshotFileTag || get(4, 8) != body.size() || get(12, 4) != crc32(body)) {
        return std::nullopt;
    }
    return std::vector<std::byte>{body.begin(), body.end()};
}

bool FileSnapshotStorage::exists(std::int64_t snapshot_id,
                                 SnapshotModule module,
                                 std::int32_t instance) {
    std::error_code ec;
    return std::filesystem::exists(snapshot_path(snapshot_id, module, instance), ec);
}

bool FileSnapshotStorage::start_journal(std::int64_t snapshot_id) {
    // An existing base resumes after its highest partition, so a recovered core appends to the
    // journal it replayed rather than over it. No file exists until the first block.
    if (!sync_journal()) { // what the last base still holds unsynced
        return false;
    }
    std::lock_guard lock{journal_mutex_};
    journal_base_ = snapshot_id;
    journal_written_ = 0;
    journal_synced_ = 0;
    ++journal_generation_;

    // After the highest, not the first free number: a trimmed journal has gaps before what it
    // keeps. An unlistable folder fails at the first block instead.
    try {
        journal_partition_ = highest_partition(snapshot_id) + 1;
    } catch (const JournalUnreadable&) {
        journal_partition_ = 1;
    }
    return true;
}

bool FileSnapshotStorage::append_journal(std::span<const std::byte> block) {
    return append_journal_unsynced(block) && sync_journal();
}

bool FileSnapshotStorage::append_journal_unsynced(std::span<const std::byte> block) {
    if (block.empty()) {
        return true;
    }

    // Checked before the write, so a block is never split (the size is a rotation point, not a
    // cap). A partition is synced before it is left, so a sync only ever covers one file.
    bool full = false;
    {
        std::lock_guard lock{journal_mutex_};
        full = journal_written_ >= max_file_size_;
    }
    if (full) {
        if (!sync_journal()) {
            return false;
        }
        std::lock_guard lock{journal_mutex_};
        ++journal_partition_;
        journal_written_ = 0;
        journal_synced_ = 0;
        ++journal_generation_;
    }

    bool first_block = false;
    int fd = -1;
    {
        std::lock_guard lock{journal_mutex_};
        if (journal_sync_failed_) {
            return false;
        }
        first_block = journal_written_ == 0;
        if (first_block) {
            close_journal();
        }
        if (journal_fd_ < 0) {
            const int flags =
                O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC | (first_block ? O_EXCL : 0);
            const std::filesystem::path path = journal_path(journal_base_, journal_partition_);
            journal_fd_ = failpoint::pass("journal.open") ? ::open(path.c_str(), flags, 0644) : -1;
            if (journal_fd_ < 0) {
                journal_failed(errno);
                return false;
            }
        }
        fd = journal_fd_;
    }

    // Outside the lock: only this thread closes or replaces the descriptor.
    if (!failpoint::pass("journal.write") || !write_all(fd, block)) {
        journal_failed(errno); // before the close, which may change errno
        std::lock_guard lock{journal_mutex_};
        close_journal();
        return false;
    }
    {
        std::lock_guard lock{journal_mutex_};
        journal_written_ += block.size();
        journal_dirty_ = true;
    }
    if (first_block) {
        if (const int error = sync_directory_error(folder_); error != 0) {
            journal_failed(error);
            return false;
        }
    }
    return true;
}

bool FileSnapshotStorage::sync_journal() {
    // Covers what was written when the state is read; later appends go to the next sync.
    // `fdatasync` persists the length an append changed.
    std::lock_guard serial{sync_mutex_};
    int fd = -1;
    std::size_t synced = 0;
    std::size_t written = 0;
    std::uint64_t generation = 0;
    std::filesystem::path file;
    {
        std::lock_guard lock{journal_mutex_};
        if (journal_sync_failed_) {
            return false;
        }
        if (!journal_dirty_) {
            return true;
        }
        if (journal_fd_ < 0) {
            journal_failed(EBADF); // written to, and the descriptor closed since
            return false;
        }
        if ((fd = ::dup(journal_fd_)) < 0) {
            journal_failed(errno);
            return false;
        }
        synced = journal_synced_;
        written = journal_written_;
        generation = journal_generation_;
        journal_dirty_ = false;
        if (observer_ != nullptr) {
            file = journal_path(journal_base_, journal_partition_);
        }
    }
    int forced = 0;
    if (observer_ != nullptr) {
        observer_->before_sync(file, synced, written);
        forced = observer_->fail_sync();
    }
    const bool done = forced == 0 && failpoint::pass("journal.sync") && ::fdatasync(fd) == 0;
    if (!done) {
        journal_failed(forced != 0 ? forced : errno); // before the close, which may change errno
    }
    ::close(fd);

    std::lock_guard lock{journal_mutex_};
    if (!done) {
        // Journaling ends here. The writer's descriptor stays open: a write may be in progress and
        // its number could be reused. Not reopened: Linux reports a failed writeback only once.
        journal_sync_failed_ = true;
        journal_dirty_ = true;
        return false;
    }
    if (generation == journal_generation_) {
        journal_synced_ = std::max(journal_synced_, written);
    }
    return true;
}

std::optional<std::vector<std::byte>> FileSnapshotStorage::read_journal(std::int64_t snapshot_id) {
    const std::optional<std::vector<std::vector<std::byte>>> parts =
        read_journal_parts(snapshot_id);
    if (!parts.has_value()) {
        return std::nullopt;
    }
    std::vector<std::byte> all;
    for (const std::vector<std::byte>& part : *parts) {
        all.insert(all.end(), part.begin(), part.end());
    }
    return all;
}

std::optional<std::vector<std::vector<std::byte>>> FileSnapshotStorage::read_journal_parts(
    std::int64_t snapshot_id) {
    // A gap with partitions after it is a hole, refused rather than replayed short.
    std::vector<std::vector<std::byte>> all;
    std::vector<std::byte> part;
    std::int32_t partition = 1;

    for (;; ++partition) {
        const std::filesystem::path path = journal_path(snapshot_id, partition);
        std::error_code why;
        const ReadOutcome outcome = read_file(path, part, why);
        if (outcome == ReadOutcome::FAILED) {
            throw JournalUnreadable{why, "journal partition " + path.string() + " cannot be read"};
        }
        if (outcome == ReadOutcome::MISSING) {
            break;
        }
        all.push_back(part);
    }

    if (const std::int32_t beyond = highest_partition(snapshot_id); beyond > partition) {
        throw JournalUnreadable{std::make_error_code(std::errc::no_such_file_or_directory),
                                "journal for snapshot " + std::to_string(snapshot_id)
                                    + " is missing partition " + std::to_string(partition)
                                    + " but has partition " + std::to_string(beyond)};
    }

    if (partition == 1) {
        return std::nullopt;
    }
    return all;
}

std::int32_t FileSnapshotStorage::highest_partition(std::int64_t snapshot_id) const {
    const std::vector<std::int32_t> partitions = listed_partitions(snapshot_id);
    return partitions.empty() ? 0 : partitions.back();
}

namespace {

std::optional<std::int64_t> number_between(const std::string& name,
                                           const std::string& prefix,
                                           const std::string& suffix,
                                           int base) {
    if (name.size() <= prefix.size() + suffix.size() || !name.starts_with(prefix)
        || !name.ends_with(suffix)) {
        return std::nullopt;
    }
    const std::string digits =
        name.substr(prefix.size(), name.size() - prefix.size() - suffix.size());
    const char* allowed = base == 16 ? "0123456789ABCDEF" : "-0123456789";
    if (digits.size() > 18 || digits.find_first_not_of(allowed) != std::string::npos) {
        return std::nullopt;
    }
    try {
        return std::stoll(digits, nullptr, base);
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

/// Read with `increment(ec)`: a range-for throws on a listing error, which no caller catches.
struct Listing {
    std::vector<std::filesystem::directory_entry> entries;
    std::error_code opened;
    std::error_code listing;
};

Listing list_folder(const std::filesystem::path& folder) {
    Listing out;
    std::filesystem::directory_iterator it{folder, out.opened};
    if (out.opened) {
        return out;
    }
    const std::filesystem::directory_iterator end;
    while (it != end) {
        out.entries.push_back(*it);
        if (!failpoint::pass("folder.list")) {
            out.listing = std::error_code{errno, std::generic_category()};
            break;
        }
        it.increment(out.listing);
        if (out.listing) {
            break;
        }
    }
    return out;
}

} // namespace

bool FileSnapshotStorage::sync_journal_parts(std::int64_t base) {
    // Own descriptors: this process may never have opened them. A failure is recorded but does
    // not end journaling; the caller decides.
    std::vector<std::int32_t> partitions;
    try {
        partitions = journal_partitions(base);
    } catch (const JournalUnreadable& error) {
        journal_failed(error.code().value());
        return false;
    }
    std::lock_guard serial{sync_mutex_};
    for (const std::int32_t partition : partitions) {
        const std::filesystem::path file = journal_path(base, partition);
        const Fd fd{::open(file.c_str(), O_RDONLY | O_CLOEXEC)};
        if (!fd.valid()) {
            journal_failed(errno);
            return false;
        }
        int forced = 0;
        if (observer_ != nullptr) {
            std::error_code ec;
            const std::uintmax_t size = std::filesystem::file_size(file, ec);
            observer_->before_sync(file, 0, ec ? 0 : static_cast<std::uint64_t>(size));
            forced = observer_->fail_sync();
        }
        if (forced != 0 || !failpoint::pass("journal.sync") || ::fdatasync(fd.get()) != 0) {
            journal_failed(forced != 0 ? forced : errno);
            return false;
        }
    }
    if (const int error = sync_directory_error(folder_); error != 0) {
        journal_failed(error);
        return false;
    }
    return true;
}

std::vector<std::int32_t> FileSnapshotStorage::journal_partitions(std::int64_t base) {
    return listed_partitions(base);
}

std::vector<std::int32_t> FileSnapshotStorage::listed_partitions(std::int64_t base) const {
    const std::string prefix = exchange_id_ + "_" + std::to_string(base) + "_";
    std::vector<std::int32_t> partitions;
    const Listing listed = list_folder(folder_);
    for (const std::filesystem::directory_entry& entry : listed.entries) {
        const std::filesystem::path name = entry.path().filename();
        const auto number =
            number_between(name.string(), prefix, std::string{kJournalExtension}, 16);
        if (!number.has_value()) {
            continue;
        }
        // Only names this store would write: "00001" or a number past int32 only look like one.
        if (*number < 1 || *number > std::numeric_limits<std::int32_t>::max()) {
            continue;
        }
        const auto partition = static_cast<std::int32_t>(*number);
        if (journal_path(base, partition).filename() == name) {
            partitions.push_back(partition);
        }
    }
    if (listed.opened) {
        // A missing folder has no journal; one that exists but cannot be listed is unreadable.
        std::error_code status;
        if (std::filesystem::exists(folder_, status) || status) {
            throw JournalUnreadable{listed.opened,
                                    "journal folder " + folder_.string() + " cannot be listed"};
        }
    }
    if (listed.listing) {
        // Listed in part: a partition left out would read as a hole, or as no journal.
        throw JournalUnreadable{listed.listing,
                                "journal folder " + folder_.string() + " cannot be listed"};
    }
    std::ranges::sort(partitions);
    return partitions;
}

std::vector<std::int64_t> FileSnapshotStorage::journal_base_ids() {
    const std::string prefix = exchange_id_ + "_";
    std::vector<std::int64_t> bases;
    const Listing listed = list_folder(folder_);
    if (listed.listing) {
        // Some of it listed: a base left out could be one the journal went on in.
        throw JournalUnreadable{listed.listing,
                                "journal folder " + folder_.string() + " cannot be listed"};
    }
    for (const std::filesystem::directory_entry& entry : listed.entries) {
        const std::string name = entry.path().filename().string();
        const std::size_t cut = name.rfind('_');
        if (cut == std::string::npos || cut < prefix.size() || !name.starts_with(prefix)) {
            continue;
        }
        const auto base = number_between(name, prefix, name.substr(cut), 10);
        const auto partition =
            number_between(name, name.substr(0, cut + 1), std::string{kJournalExtension}, 16);
        if (!base.has_value() || !partition.has_value() || *partition < 1
            || *partition > std::numeric_limits<std::int32_t>::max()) {
            continue;
        }
        // Only names this store would write.
        if (journal_path(*base, static_cast<std::int32_t>(*partition)).filename() == name) {
            bases.push_back(*base);
        }
    }
    std::ranges::sort(bases);
    const auto [repeated, end] = std::ranges::unique(bases);
    bases.erase(repeated, end);
    return bases;
}

std::optional<std::vector<std::byte>> FileSnapshotStorage::read_journal_partition(
    std::int64_t base,
    std::int32_t partition) {
    std::vector<std::byte> bytes;
    const std::filesystem::path path = journal_path(base, partition);
    std::error_code why;
    const ReadOutcome outcome = read_file(path, bytes, why);
    if (outcome == ReadOutcome::FAILED) {
        throw JournalUnreadable{why, "journal partition " + path.string() + " cannot be read"};
    }
    if (outcome == ReadOutcome::MISSING) {
        return std::nullopt;
    }
    return bytes;
}

std::optional<std::size_t> FileSnapshotStorage::read_journal_at(std::int64_t base,
                                                                std::int32_t partition,
                                                                std::size_t offset,
                                                                std::span<std::byte> into) {
    // Its own descriptor: the writer's may be closed and replaced meanwhile.
    const Fd file{::open(journal_path(base, partition).c_str(), O_RDONLY | O_CLOEXEC)};
    if (!file.valid()) {
        return std::nullopt;
    }
    std::size_t done = 0;
    while (done < into.size()) {
        const ::ssize_t got = ::pread(file.get(), into.data() + done, into.size() - done,
                                      static_cast<::off_t>(offset + done));
        if (got < 0) {
            if (errno == EINTR) {
                continue;
            }
            return std::nullopt;
        }
        if (got == 0) {
            break;
        }
        done += static_cast<std::size_t>(got);
    }
    return done;
}

std::optional<std::int64_t> FileSnapshotStorage::journal_base_now() {
    std::lock_guard lock{journal_mutex_};
    return journal_base_;
}

std::optional<SnapshotStorage::JournalPosition> FileSnapshotStorage::journal_position_now() {
    std::lock_guard lock{journal_mutex_};
    return JournalPosition{
        .base = journal_base_, .partition = journal_partition_, .written = journal_written_};
}

bool FileSnapshotStorage::truncate_journal_partition(std::int64_t base,
                                                     std::int32_t partition,
                                                     std::size_t bytes) {
    {
        std::lock_guard lock{journal_mutex_};
        if (journal_fd_ >= 0 && base == journal_base_ && partition == journal_partition_) {
            return false;
        }
    }
    const std::filesystem::path path = journal_path(base, partition);
    const Fd fd{::open(path.c_str(), O_WRONLY | O_CLOEXEC)};
    if (!fd.valid()) {
        return false;
    }
    struct stat st{};
    if (::fstat(fd.get(), &st) != 0 || static_cast<std::uintmax_t>(st.st_size) < bytes) {
        return false;
    }
    return ::ftruncate(fd.get(), static_cast<off_t>(bytes)) == 0 && ::fdatasync(fd.get()) == 0;
}

bool FileSnapshotStorage::drop_journal_partition(std::int64_t base, std::int32_t partition) {
    {
        std::lock_guard lock{journal_mutex_};
        if (base == journal_base_ && partition == journal_partition_) {
            return false;
        }
    }
    const std::filesystem::path path = journal_path(base, partition);
    if (archive_ != nullptr && !archive_->may_drop(path)) {
        return false;
    }
    if (!failpoint::pass("retention.delete") || (::unlink(path.c_str()) != 0 && errno != ENOENT)) {
        return false;
    }
    if (archive_ != nullptr) {
        archive_->dropped(path);
    }
    return sync_directory(folder_);
}

std::vector<std::int64_t> FileSnapshotStorage::snapshot_ids(SnapshotModule module,
                                                            std::int32_t instance) {
    const std::string prefix = exchange_id_ + "_";
    const std::string suffix = "_" + std::string{file_tag(module)} + std::to_string(instance)
                               + std::string{kSnapshotExtension};
    std::vector<std::int64_t> ids;
    const Listing listed = list_folder(folder_);
    if (listed.listing) {
        // Some of it listed: the newest snapshot could be the one left out.
        throw JournalUnreadable{listed.listing,
                                "snapshot folder " + folder_.string() + " cannot be listed"};
    }
    for (const std::filesystem::directory_entry& entry : listed.entries) {
        const std::filesystem::path name = entry.path().filename();
        // Only names this store would write: "5-3" only looks like 5.
        if (const auto id = number_between(name.string(), prefix, suffix, 10);
            id.has_value() && snapshot_path(*id, module, instance).filename() == name) {
            ids.push_back(*id);
        }
    }
    std::ranges::sort(ids);
    return ids;
}

bool FileSnapshotStorage::drop_snapshot(std::int64_t snapshot_id) {
    const std::string prefix = exchange_id_ + "_" + std::to_string(snapshot_id) + "_";
    std::vector<std::filesystem::path> parts;
    const Listing listed = list_folder(folder_);
    if (listed.opened || listed.listing) {
        return false; // a part not listed would be left behind
    }
    for (const std::filesystem::directory_entry& entry : listed.entries) {
        const std::string name = entry.path().filename().string();
        if (name.starts_with(prefix) && is_snapshot_part_tail(name.substr(prefix.size()))) {
            parts.push_back(entry.path());
        }
    }
    // Every part copied or none deleted: half a snapshot loads nowhere.
    if (archive_ != nullptr && !std::ranges::all_of(parts, [&](const auto& part) {
            return archive_->may_drop(part);
        })) {
        return false;
    }
    bool all = true;
    for (const std::filesystem::path& part : parts) {
        const bool gone =
            failpoint::pass("retention.delete") && (::unlink(part.c_str()) == 0 || errno == ENOENT);
        if (gone && archive_ != nullptr) {
            archive_->dropped(part);
        }
        all = gone && all;
    }
    return all && (parts.empty() || sync_directory(folder_));
}

std::optional<std::uint64_t> FileSnapshotStorage::snapshot_bytes(std::int64_t snapshot_id) {
    const std::string prefix = exchange_id_ + "_" + std::to_string(snapshot_id) + "_";
    const Listing listed = list_folder(folder_);
    if (listed.opened || listed.listing) {
        return std::nullopt;
    }
    std::uint64_t total = 0;
    for (const std::filesystem::directory_entry& entry : listed.entries) {
        const std::string name = entry.path().filename().string();
        if (name.starts_with(prefix) && is_snapshot_part_tail(name.substr(prefix.size()))) {
            std::error_code ec;
            const std::uintmax_t size = entry.file_size(ec);
            if (ec) {
                return std::nullopt;
            }
            total += size;
        }
    }
    return total;
}

bool FileSnapshotStorage::discard_journal(std::int64_t snapshot_id) {
    {
        std::lock_guard lock{journal_mutex_};
        if (snapshot_id == journal_base_) {
            close_journal(); // the file is about to be renamed
            journal_written_ = 0;
            journal_synced_ = 0;
            journal_dirty_ = false;
            journal_partition_ = 1;
            ++journal_generation_;
        }
    }
    // Renamed, not deleted; the generation suffix keeps a base discarded twice.
    std::vector<std::int32_t> partitions;
    try {
        partitions = journal_partitions(snapshot_id);
    } catch (const JournalUnreadable&) {
        return false;
    }
    const auto target = [this, snapshot_id](std::int32_t partition, std::int32_t generation) {
        return std::filesystem::path{journal_path(snapshot_id, partition).string() + ".discarded-"
                                     + std::to_string(generation)};
    };
    // Free for every partition present, since the first need not be 1.
    std::error_code ec;
    std::int32_t generation = 1;
    for (bool taken = true; taken;) {
        taken = false;
        for (const std::int32_t partition : partitions) {
            if (std::filesystem::exists(target(partition, generation), ec)) {
                taken = true;
                ++generation;
                break;
            }
        }
    }

    bool moved = false;
    for (const std::int32_t partition : partitions) {
        const std::filesystem::path path = journal_path(snapshot_id, partition);
        const std::filesystem::path to = target(partition, generation);
        if (std::filesystem::exists(to, ec)) {
            return false; // never over an earlier discard
        }
        std::filesystem::rename(path, to, ec);
        if (ec) {
            return false;
        }
        moved = true;
    }
    return !moved || sync_directory(folder_);
}

} // namespace oeme::core
