// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/node.hpp"

#include "oeme/app/admin.hpp"
#include "oeme/app/futures_desk.hpp"
#include "oeme/app/live_settings.hpp"
#include "oeme/app/systemd.hpp"
#include "oeme/app/witness.hpp"

#include "oeme/config/profile.hpp"

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/common/release.hpp"
#include "oeme/core/common/wall_clock.hpp"
#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/node/jitter_monitor.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/node/metrics_server.hpp"
#include "oeme/core/node/stall_watch.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/archive.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/core_clock.hpp"
#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/seed.hpp"
#include "oeme/core/replication/shipper.hpp"

#include "oeme/gateway/feed.hpp"
#include "oeme/gateway/gateway.hpp"

#include <fcntl.h>
#include <sys/resource.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <system_error>
#include <thread>

namespace oeme::app {

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using core::CommandResultCode;
using core::OrderCommand;
using core::OrderCommandType;
using core::PipelinedExchangeCore;

constexpr int kFollowAgain = -2;

std::int64_t wall_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::int64_t ms_since(Clock::time_point since) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - since).count();
}

/// Held from going back across a promotion or a recovery.
std::int64_t wall_ns() {
    return core::wall_clock_ns();
}

std::int64_t steady_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
        .count();
}

template <typename E>
E enum_named(std::string_view name, E otherwise) {
    for (const auto& entry : core::EnumTraits<E>::entries) {
        if (entry.name == name) {
            return entry.value;
        }
    }
    return otherwise;
}

std::vector<std::pair<std::string, std::uint16_t>> addresses_of(const std::string& text) {
    std::vector<std::pair<std::string, std::uint16_t>> out;
    std::stringstream in{text};
    std::string one;
    while (std::getline(in, one, ',')) {
        const std::size_t first = one.find_first_not_of(' ');
        const std::size_t last = one.find_last_not_of(' ');
        if (first == std::string::npos) {
            continue;
        }
        if (auto where = host_port(one.substr(first, last - first + 1))) {
            out.push_back(*where);
        }
    }
    return out;
}

bool tell_old_primary(const std::vector<std::pair<std::string, std::uint16_t>>& addresses,
                      std::uint64_t epoch,
                      std::uint64_t fingerprint,
                      const core::PeerKey& key) {
    std::unique_ptr<core::ReplicationLink> link;
    for (const auto& [host, port] : addresses) {
        if ((link = core::tcp_connect(host, port, 200ms)) != nullptr) {
            break;
        }
    }
    if (link == nullptr) {
        return false;
    }
    core::MessageAssembler incoming;
    core::PeerSession session;
    bool told = core::greet_primary(*link, key, epoch, -1, fingerprint, 200ms, incoming, session)
                == core::Greeted::OK;
    if (told && !key.authenticates()) {
        // Without a key any port takes a HELLO: only a closed link proves a primary heard it.
        told = false;
        std::array<std::byte, 256> drain{};
        const auto until = Clock::now() + 200ms;
        while (!told && Clock::now() < until) {
            const std::ptrdiff_t got = link->receive(drain);
            told = got < 0;
            if (got == 0) {
                std::this_thread::sleep_for(1ms);
            }
        }
    } else {
        std::this_thread::sleep_for(50ms);
    }
    link->close();
    return told;
}

core::StandbyReplica::Ack ack_named(const std::string& name) {
    if (name == "WRITTEN") {
        return core::StandbyReplica::Ack::WRITTEN;
    }
    if (name == "DURABLE") {
        return core::StandbyReplica::Ack::DURABLE;
    }
    return core::StandbyReplica::Ack::RECEIVED;
}

std::unique_ptr<core::FileSnapshotStorage> make_store(const config::NodeConfig& config,
                                                      std::uint64_t epoch,
                                                      const core::Archive* archive) {
    const std::filesystem::path folder = run_folder(config, epoch);
    std::filesystem::create_directories(folder);
    auto store = std::make_unique<core::FileSnapshotStorage>(folder, config.name);
    store->set_archive(archive);
    if (config.journal_partition_mb > 0) {
        store->set_max_journal_file_size(static_cast<std::size_t>(config.journal_partition_mb)
                                         << 20);
    }
    return store;
}

std::unique_ptr<PipelinedExchangeCore> make_core(const config::NodeConfig& config,
                                                 std::uint64_t epoch) {
    core::PipelineConfig pipeline = config.pipeline;
    pipeline.replica_epoch = epoch;
    return std::make_unique<PipelinedExchangeCore>(config.core, pipeline);
}

void add_metric(std::string& text,
                std::string_view name,
                std::string_view type,
                std::uint64_t value) {
    text += "# TYPE oeme_";
    text += name;
    text += ' ';
    text += type;
    text += "\noeme_";
    text += name;
    text += ' ';
    text += std::to_string(value);
    text += '\n';
}

/// The last pass runs after serving, so the stop snapshot is archived before the node exits.
class Archiver {
public:
    Archiver(const config::NodeConfig& config, LifecycleLog& log)
        : archive_{config.journal_dir, config.name, config.journal_archive_command},
          poll_{config.journal_archive_poll_ms},
          log_{&log} {}
    Archiver(const Archiver&) = delete;
    Archiver& operator=(const Archiver&) = delete;
    ~Archiver() { stop(); }

    void start() {
        thread_ = std::thread{[this] { loop(); }};
    }
    void stop() {
        {
            const std::lock_guard lock{mutex_};
            stopping_ = true;
        }
        wake_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    [[nodiscard]] const core::Archive& archive() const noexcept { return archive_; }

    void set_poll(std::chrono::milliseconds poll) {
        {
            const std::lock_guard lock{mutex_};
            poll_ = poll;
        }
        wake_.notify_all();
    }

    void metrics(std::string& text) const {
        add_metric(text, "archive_files_total", "counter", archived_.load());
        add_metric(text, "archive_failures_total", "counter", failures_.load());
        add_metric(text, "archive_pending_files", "gauge", pending_.load());
        add_metric(text, "archive_oldest_pending_seconds", "gauge", oldest_s_.load());
    }

private:
    void loop() {
        std::unique_lock lock{mutex_};
        while (!stopping_) {
            lock.unlock();
            pass();
            lock.lock();
            wake_.wait_for(lock, poll_, [this] { return stopping_; });
        }
        lock.unlock();
        pass();
    }

    void pass() {
        const core::ArchivePass pass = archive_.run();
        archived_.fetch_add(pass.archived);
        pending_.store(pass.pending);
        oldest_s_.store(static_cast<std::uint64_t>(pass.oldest_pending_s));
        if (pass.failed != 0) {
            failures_.fetch_add(1);
            // Logged once per failure, not per poll, until a file is copied.
            if (failing_.empty() || pass.archived != 0) {
                log_->event("archive_failed",
                            {{"file", pass.failed_file},
                             {"status", static_cast<std::int64_t>(pass.failed_status)},
                             {"pending", static_cast<std::int64_t>(pass.pending)}});
                failing_ = pass.failed_file;
            }
        } else if (!failing_.empty()) {
            log_->event("archive_resumed",
                        {{"archived", static_cast<std::int64_t>(pass.archived)}});
            failing_.clear();
        }
    }

    core::Archive archive_;
    std::chrono::milliseconds poll_;
    LifecycleLog* log_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::thread thread_;
    std::string failing_;
    std::atomic<std::uint64_t> archived_{0};
    std::atomic<std::uint64_t> failures_{0};
    std::atomic<std::uint64_t> pending_{0};
    std::atomic<std::uint64_t> oldest_s_{0};
};

std::string_view name_of(PipelinedExchangeCore::ProbeOutcome outcome) {
    using Outcome = PipelinedExchangeCore::ProbeOutcome;
    switch (outcome) {
    case Outcome::MATCHED:
        return "matched";
    case Outcome::MISMATCHED:
        return "MISMATCHED";
    case Outcome::UNMARKED:
        return "unmarked: the standby had not applied the marked sequence";
    case Outcome::UNANSWERED:
        return "unanswered";
    }
    return "unknown";
}

/// The admin thread's.
struct LiveConfig {
    std::mutex mutex;
    config::NodeConfig config;
};

class Prober {
public:
    Prober(PipelinedExchangeCore& core, std::chrono::seconds every, LifecycleLog& log)
        : core_{&core}, every_{every}, log_{&log} {}
    Prober(const Prober&) = delete;
    Prober& operator=(const Prober&) = delete;
    ~Prober() { stop(); }

    void start() {
        thread_ = std::thread{[this] { loop(); }};
    }
    void stop() {
        {
            const std::lock_guard lock{mutex_};
            stopping_ = true;
        }
        wake_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    PipelinedExchangeCore::ProbeOutcome probe_now() {
        const std::lock_guard one{probing_};
        return probe();
    }

    void metrics(std::string& text) const {
        text += "# TYPE oeme_replication_probes_total counter\n";
        const auto line = [&text](std::string_view outcome, std::uint64_t count) {
            text += "oeme_replication_probes_total{outcome=\"";
            text += outcome;
            text += "\"} " + std::to_string(count) + "\n";
        };
        line("matched", matched_.load());
        line("mismatched", mismatched_.load());
        line("unmarked", unmarked_.load());
        line("unanswered", unanswered_.load());
    }

private:
    void loop() {
        std::unique_lock lock{mutex_};
        while (!wake_.wait_for(lock, every_, [this] { return stopping_; })) {
            lock.unlock();
            if (core_->replica_connected()) {
                const std::lock_guard one{probing_};
                static_cast<void>(probe());
            }
            lock.lock();
        }
    }

    PipelinedExchangeCore::ProbeOutcome probe() {
        using Outcome = PipelinedExchangeCore::ProbeOutcome;
        const auto began = Clock::now();
        const Outcome outcome = core_->probe_standby(10s);
        switch (outcome) {
        case Outcome::MATCHED:
            matched_.fetch_add(1);
            break;
        case Outcome::MISMATCHED:
            mismatched_.fetch_add(1);
            log_->event("state_differs", {{"ms", ms_since(began)}});
            break;
        case Outcome::UNMARKED:
            unmarked_.fetch_add(1);
            break;
        case Outcome::UNANSWERED:
            unanswered_.fetch_add(1);
            break;
        }
        return outcome;
    }

    PipelinedExchangeCore* core_;
    std::chrono::seconds every_;
    LifecycleLog* log_;
    std::mutex mutex_;
    std::mutex probing_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::thread thread_;
    std::atomic<std::uint64_t> matched_{0};
    std::atomic<std::uint64_t> mismatched_{0};
    std::atomic<std::uint64_t> unmarked_{0};
    std::atomic<std::uint64_t> unanswered_{0};
};

std::string hex16(std::uint64_t value) {
    char text[17];
    std::snprintf(text, sizeof(text), "%016llx", static_cast<unsigned long long>(value));
    return text;
}

/// A snapshot that was not whole may have left parts or a journal: the id is past both.
std::int64_t first_free_snapshot(core::FileSnapshotStorage& store, std::int64_t newest) {
    std::int64_t highest = newest;
    for (const std::int64_t id : store.snapshot_ids(core::SnapshotModule::RISK_ENGINE, 0)) {
        highest = std::max(highest, id);
    }
    for (const std::int64_t id : store.snapshot_ids(core::SnapshotModule::MATCHING_ENGINE, 0)) {
        highest = std::max(highest, id);
    }
    for (const std::int64_t id : store.snapshot_ids(core::SnapshotModule::SESSIONS, 0)) {
        highest = std::max(highest, id);
    }
    for (const std::int64_t id : store.journal_base_ids()) {
        highest = std::max(highest, id);
    }
    return highest + 1;
}

std::int64_t journal_commands(core::FileSnapshotStorage& store, std::int64_t base) {
    std::int64_t commands = 0;
    try {
        for (const std::int32_t partition : store.journal_partitions(base)) {
            const std::optional<std::vector<std::byte>> bytes =
                store.read_journal_partition(base, partition);
            if (!bytes.has_value()) {
                return -1;
            }
            const core::JournalEnd end =
                core::read_journal(*bytes, [&](const OrderCommand&, std::int64_t) { ++commands; });
            if (end == core::JournalEnd::CORRUPT || end == core::JournalEnd::WRONG_VERSION) {
                return -1;
            }
        }
    } catch (const core::JournalUnreadable&) {
        return -1;
    }
    return commands;
}

void disk_metrics(std::string& text, const std::string& journal_dir) {
    struct statvfs fs{};
    if (journal_dir.empty() || ::statvfs(journal_dir.c_str(), &fs) != 0) {
        return;
    }
    add_metric(text, "journal_dir_free_bytes", "gauge",
               static_cast<std::uint64_t>(fs.f_bavail) * fs.f_frsize);
    add_metric(text, "journal_dir_size_bytes", "gauge",
               static_cast<std::uint64_t>(fs.f_blocks) * fs.f_frsize);
}

void process_metrics(std::string& text) {
    std::ifstream status{"/proc/self/status"};
    std::string line;
    std::uint64_t resident_kb = 0;
    std::uint64_t threads = 0;
    while (std::getline(status, line)) {
        std::istringstream fields{line};
        std::string key;
        fields >> key;
        if (key == "VmRSS:") {
            fields >> resident_kb;
        } else if (key == "Threads:") {
            fields >> threads;
        }
    }
    std::uint64_t open = 0;
    std::error_code error;
    for (std::filesystem::directory_iterator it{"/proc/self/fd", error}, end; !error && it != end;
         it.increment(error)) {
        ++open;
    }
    if (resident_kb != 0) {
        add_metric(text, "process_resident_memory_bytes", "gauge", resident_kb * 1024);
    }
    if (threads != 0) {
        add_metric(text, "process_threads", "gauge", threads);
    }
    if (!error) {
        // Less the one the listing itself held open.
        add_metric(text, "process_open_fds", "gauge", open > 0 ? open - 1 : 0);
    }
    struct rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) == 0 && limit.rlim_cur != RLIM_INFINITY) {
        add_metric(text, "process_max_fds", "gauge", limit.rlim_cur);
    }
}

/// Written on the admin thread and, for added symbols, the results stage; read under the lock.
/// Entries are never erased and specs never change, so a spec handed out stays valid.
struct SymbolRegistry {
    std::mutex mutex;
    std::map<std::int32_t, KnownSymbol> symbols;
    /// Not empty while a reload's transfer is in flight; the results stage takes it at its end.
    std::vector<KnownSymbol> adding;
    core::CoreClock<PipelinedExchangeCore>* clock = nullptr;
};

/// Status as last set; a volatility halt inside a trading command is not read (hot path).
struct StatusBoard {
    std::mutex mutex;
    std::map<std::int32_t, core::SymbolStatus> status;
    /// The admin thread's.
    std::map<std::int32_t, core::SymbolStatus> before_halt_all;

    /// On the results stage's thread.
    void on_result(const OrderCommand& cmd, const core::EventPoolView& events) {
        std::optional<core::SymbolStatus> now;
        switch (cmd.command) {
        case OrderCommandType::SET_SYMBOL_STATUS:
        case OrderCommandType::UNCROSS:
            if (cmd.result_code == CommandResultCode::SUCCESS && cmd.size >= INT8_MIN
                && cmd.size <= INT8_MAX) {
                now = core::from_code<core::SymbolStatus>(static_cast<std::int8_t>(cmd.size));
            }
            break;
        case OrderCommandType::SETTLE_SYMBOL:
            if (cmd.result_code == CommandResultCode::SUCCESS) {
                const std::lock_guard lock{mutex};
                const auto it = status.find(cmd.symbol);
                if (it == status.end() || it->second != core::SymbolStatus::DELISTED) {
                    status[cmd.symbol] = core::SymbolStatus::CLOSED;
                }
            }
            return;
        case OrderCommandType::TIME_TICK:
            for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent;
                 ref = events[ref].next) {
                const core::MatcherTradeEvent& event = events[ref];
                if (event.event_type == core::MatcherEventType::STATUS_CHANGED
                    && event.size >= INT8_MIN && event.size <= INT8_MAX) {
                    now = core::from_code<core::SymbolStatus>(static_cast<std::int8_t>(event.size));
                }
            }
            break;
        default:
            return;
        }
        if (now.has_value()) {
            const std::lock_guard lock{mutex};
            status[cmd.symbol] = *now;
        }
    }
};

/// The added symbols join everything before any later result, whatever the reload answers. The
/// clock's and desk's locks are never held while their owner submits, so this never waits.
void symbols_added(const OrderCommand& cmd,
                   SymbolRegistry& known,
                   StatusBoard& board,
                   gateway::Feed* feed,
                   FuturesDesk* desk) {
    std::vector<KnownSymbol> adding;
    {
        const std::lock_guard lock{known.mutex};
        adding.swap(known.adding);
        if (cmd.result_code != CommandResultCode::SUCCESS) {
            return;
        }
        for (const KnownSymbol& symbol : adding) {
            known.symbols.try_emplace(symbol.spec.symbol_id, symbol);
            if (known.clock != nullptr) {
                known.clock->track(symbol.spec.symbol_id);
            }
        }
    }
    {
        const std::lock_guard lock{board.mutex};
        for (const KnownSymbol& symbol : adding) {
            board.status.try_emplace(symbol.spec.symbol_id, core::SymbolStatus::TRADING);
        }
    }
    for (const KnownSymbol& symbol : adding) {
        if (feed != nullptr) {
            feed->add_symbol(symbol.spec);
        }
        if (desk != nullptr) {
            desk->add(symbol.spec);
        }
    }
    if (desk != nullptr && !adding.empty()) {
        desk->start();
    }
}

} // namespace

int exit_code_for(const core::StageFailure& failure) {
    return failure.what.ends_with("; fenced") ? kExitHalted : kExitFailed;
}

FolderState folder_state(config::NodeConfig config) {
    FolderState out;
    if (config.role == "WITNESS" || config.journal_dir.empty()) {
        out.error = "a witness, or no journal.dir: no folder holds a state";
        return out;
    }
    const NodeStateFile state =
        read_node_state_file(std::filesystem::path{config.journal_dir} / "node.state");
    if (!state.error.empty()) {
        out.error = state.error;
        return out;
    }
    if (state.state.has_value()) {
        config.role = state.state->role;
        config.epoch = static_cast<std::int64_t>(state.state->epoch);
    }
    out.role = config.role;
    out.epoch = static_cast<std::uint64_t>(config.epoch);
    const std::filesystem::path folder = run_folder(config, out.epoch);
    if (!std::filesystem::is_directory(folder)) {
        out.error = "no run folder " + folder.string();
        return out;
    }
    try {
        core::FileSnapshotStorage store{folder, config.name};
        std::unique_ptr<PipelinedExchangeCore> core;
        if (config.role == "STANDBY" || config.role == "REPLICA") {
            core = make_core(config, out.epoch + 1);
            if (!core::StandbyReplica::restore(*core, store, 0).has_value()) {
                out.error = "the standby's folder holds nothing it can start from";
                return out;
            }
        } else {
            core = make_core(config, out.epoch);
            core->set_storage(store);
            std::vector<std::int64_t> ids = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
            if (ids.empty()) {
                out.error = "no whole snapshot in " + folder.string();
                return out;
            }
            const std::int64_t id = std::ranges::max(ids);
            const auto descriptor = PipelinedExchangeCore::read_descriptor(store, id);
            if (descriptor.has_value() && descriptor->fingerprint != core->fingerprint()) {
                // A stop snapshot no journal follows, under accept_rules' rules, is one to start.
                if (config.accept_rules != hex16(descriptor->fingerprint)
                    || journal_commands(store, id) != 0) {
                    out.error = "the snapshot was taken under other rules";
                    return out;
                }
                core->accept_rules_of(descriptor->fingerprint);
            }
            if (!core->recover(id)) {
                out.error = "recovery refused: damage, or a journal that cannot be read";
                return out;
            }
        }
        core->settle_replay();
        out.sequence = core->replayed();
        out.hash = core->state_hash_stopped().combined();
    } catch (const std::exception& error) {
        out.error = error.what();
    }
    return out;
}

FirstStart first_start(config::NodeConfig config) {
    FirstStart out;
    if (config.role == "WITNESS") {
        return out;
    }
    if (config.journal_dir.empty()) {
        out.first = config.role == "PRIMARY";
        return out;
    }
    const NodeStateFile state =
        read_node_state_file(std::filesystem::path{config.journal_dir} / "node.state");
    if (!state.error.empty()) {
        out.error = state.error;
        return out;
    }
    if (state.state.has_value()) {
        config.role = state.state->role;
        config.epoch = static_cast<std::int64_t>(state.state->epoch);
    }
    if (config.role != "PRIMARY") {
        return out;
    }
    const std::filesystem::path folder =
        run_folder(config, static_cast<std::uint64_t>(config.epoch));
    std::error_code error;
    const std::filesystem::file_status status = std::filesystem::status(folder, error);
    if (status.type() == std::filesystem::file_type::not_found) {
        out.first = true;
        return out;
    }
    if (error || status.type() != std::filesystem::file_type::directory) {
        out.error = folder.string() + ": cannot be looked at"
                    + (error ? ": " + error.message() : std::string{" as a folder"});
        return out;
    }
    try {
        core::FileSnapshotStorage store{folder, config.name};
        out.first = store.snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0).empty();
    } catch (const std::exception& failure) {
        out.error = folder.string() + ": " + failure.what();
    }
    return out;
}

NodeStateFile read_node_state_file(const std::filesystem::path& file) {
    NodeStateFile out;
    std::error_code error;
    const std::filesystem::file_status status = std::filesystem::status(file, error);
    if (status.type() == std::filesystem::file_type::not_found) {
        return out;
    }
    const std::string named = file.string() + ": ";
    if (error) {
        out.error = named + "cannot be looked at: " + error.message();
        return out;
    }
    std::ifstream in{file};
    if (!in.is_open()) {
        out.error = named + "cannot be read";
        return out;
    }
    NodeState state;
    std::string key;
    while (in >> key) {
        if (key == "role") {
            in >> state.role;
        } else if (key == "epoch") {
            in >> state.epoch;
        } else {
            out.error = named + "holds \"" + key + "\", not a role and an epoch";
            return out;
        }
    }
    if (in.bad() || (in.fail() && !in.eof())) {
        out.error = named + "cannot be read to its end, or its epoch is not a number";
        return out;
    }
    if (state.role != "PRIMARY" && state.role != "STANDBY" && state.role != "REPLICA") {
        out.error = named + "names no role PRIMARY, STANDBY or REPLICA";
        return out;
    }
    if (state.epoch == 0) {
        out.error = named + "names no epoch";
        return out;
    }
    out.state = std::move(state);
    return out;
}

std::optional<NodeState> read_node_state(const std::filesystem::path& file) {
    return read_node_state_file(file).state;
}

bool write_node_state(const std::filesystem::path& file, const NodeState& state) {
    // Synced before the rename, the folder after it: after a crash the file is the old state or
    // the new, never empty, and a written epoch never comes back (the fencing depends on it).
    const std::filesystem::path temp = file.string() + ".new";
    const std::string text = "role " + state.role + "\nepoch " + std::to_string(state.epoch) + "\n";
    {
        const int fd = ::open(temp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0) {
            return false;
        }
        std::size_t done = 0;
        bool ok = true;
        while (ok && done < text.size()) {
            const ::ssize_t wrote = ::write(fd, text.data() + done, text.size() - done);
            if (wrote < 0 && errno == EINTR) {
                continue;
            }
            ok = wrote > 0;
            done += ok ? static_cast<std::size_t>(wrote) : 0;
        }
        ok = ok && ::fsync(fd) == 0;
        ok = ::close(fd) == 0 && ok;
        if (!ok) {
            return false;
        }
    }
    if (!core::failpoint::pass("node.state.write")) {
        return false;
    }
    std::error_code error;
    std::filesystem::rename(temp, file, error);
    if (error) {
        return false;
    }
    const std::filesystem::path folder =
        file.has_parent_path() ? file.parent_path() : std::filesystem::path{"."};
    const int dir = ::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) {
        return false;
    }
    const bool synced = ::fsync(dir) == 0;
    ::close(dir);
    return synced;
}

JournalDamageFound find_journal_damage(PipelinedExchangeCore& core,
                                       core::SnapshotStorage& store,
                                       std::int64_t snapshot) {
    JournalDamageFound out;
    // Only the chain `recover` follows: damage in a base it does not reach is not this start's.
    std::vector<std::int64_t> chain;
    std::int64_t base = snapshot;
    std::int64_t last = -1;
    try {
        for (;;) {
            const std::vector<std::int32_t> partitions = store.journal_partitions(base);
            bool ends_with_persist = false;
            std::int64_t persisted_id = 0;
            for (std::size_t i = 0; i < partitions.size(); ++i) {
                const std::int32_t partition = partitions[i];
                // Recovery refuses the first missing partition, so after a hole nothing is a tail.
                const std::int32_t expected = static_cast<std::int32_t>(i + 1);
                if (partition != expected) {
                    out.none = false;
                    out.error = "base " + std::to_string(base) + " has no partition "
                                + std::to_string(expected);
                    return out;
                }
                const std::optional<std::vector<std::byte>> bytes =
                    store.read_journal_partition(base, partition);
                if (!bytes.has_value()) {
                    out.none = false;
                    out.error = "base " + std::to_string(base) + " has no partition "
                                + std::to_string(partition);
                    return out;
                }
                std::size_t stopped_at = 0;
                const core::JournalEnd end = core::read_journal(
                    *bytes,
                    [&](const OrderCommand& cmd, std::int64_t sequence) {
                        last = sequence;
                        ends_with_persist = cmd.command == OrderCommandType::PERSIST_STATE_RISK;
                        persisted_id = cmd.order_id;
                    },
                    &stopped_at);
                if (end == core::JournalEnd::CLEAN || end == core::JournalEnd::TORN_TAIL) {
                    continue;
                }
                out.none = false;
                if (end == core::JournalEnd::WRONG_VERSION) {
                    out.error = "base " + std::to_string(base) + " partition "
                                + std::to_string(partition) + " holds a frame of another version";
                    return out;
                }
                out.base = base;
                out.partition = partition;
                out.offset = stopped_at;
                out.size = bytes->size();
                out.last_kept = last;
                chain.push_back(base);
                out.at_tail = i + 1 == partitions.size() && !core.journal_went_on_elsewhere(chain);
                return out;
            }
            chain.push_back(base);
            // Snapshot ids are never reused, so a chain that comes back to a base is not one.
            if (!ends_with_persist || std::ranges::find(chain, persisted_id) != chain.end()
                || !core.journal_moved_to(persisted_id)) {
                return out;
            }
            base = persisted_id;
        }
    } catch (const core::JournalUnreadable& error) {
        out.none = false;
        out.error = error.what();
    }
    return out;
}

WriteProgress::WriteProgress(std::filesystem::path folder,
                             std::int64_t snapshot,
                             std::function<void()> tick)
    : folder_{std::move(folder)}, snapshot_{std::to_string(snapshot)}, tick_{std::move(tick)} {
    if (tick_ && !folder_.empty()) {
        thread_ = std::thread{[this] { loop(); }};
    }
}

WriteProgress::~WriteProgress() {
    {
        const std::lock_guard lock{mutex_};
        done_ = true;
    }
    wake_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
}

void WriteProgress::loop() {
    std::uint64_t last = bytes();
    std::unique_lock lock{mutex_};
    while (!wake_.wait_for(lock, kLook, [this] { return done_; })) {
        lock.unlock();
        if (const std::uint64_t now = bytes(); now != last) {
            last = now;
            tick_();
        }
        lock.lock();
    }
}

std::uint64_t WriteProgress::bytes() const {
    std::uint64_t total = 0;
    std::error_code error;
    for (std::filesystem::directory_iterator at{folder_, error}, end; !error && at != end;
         at.increment(error)) {
        // `{exchange}_{id}_{tag}{instance}.snapshot`, and a scratch file of it with more after.
        const std::string name = at->path().filename().string();
        const std::size_t extension = name.find(core::kSnapshotExtension);
        const std::size_t tag =
            extension == std::string::npos ? extension : name.rfind('_', extension);
        const std::size_t id =
            tag == std::string::npos || tag == 0 ? std::string::npos : name.rfind('_', tag - 1);
        if (id == std::string::npos || name.compare(id + 1, tag - id - 1, snapshot_) != 0) {
            continue;
        }
        std::error_code sized;
        const std::uintmax_t size = at->file_size(sized);
        if (!sized) {
            total += static_cast<std::uint64_t>(size);
        }
    }
    return total;
}

std::filesystem::path run_folder(const config::NodeConfig& config, std::uint64_t epoch) {
    return std::filesystem::path{config.journal_dir} / ("run-" + std::to_string(epoch));
}

std::vector<std::string> reference_errors(const config::NodeConfig& config,
                                          const config::ReferenceData& data) {
    std::vector<std::string> errors;
    for (const config::ReferenceSymbol& symbol : data.symbols) {
        const std::string at = "symbol " + std::to_string(symbol.spec.symbol_id);
        if (symbol.spec.is_futures() && !config.core.risk.margin_trading_enabled) {
            errors.push_back(at + ": a futures contract needs core.margin_trading");
        }
        if (symbol.shard >= config.pipeline.matching_shards) {
            errors.push_back(at + ": shard " + std::to_string(symbol.shard) + " is not one of the "
                             + std::to_string(config.pipeline.matching_shards)
                             + " matching shards");
        }
    }
    if (config::profile::production(config)) {
        for (std::string& found : config::profile::findings(config, data)) {
            errors.push_back(std::move(found));
        }
    }
    return errors;
}

std::vector<OrderCommand> reference_commands(const config::ReferenceData& data,
                                             std::int64_t timestamp) {
    std::vector<OrderCommand> out;
    const auto command = [&](OrderCommandType type) -> OrderCommand& {
        OrderCommand& cmd = out.emplace_back();
        cmd.command = type;
        cmd.timestamp = timestamp;
        return cmd;
    };
    if (!data.symbols.empty()) {
        core::AddSymbolsCommand add;
        for (const config::ReferenceSymbol& symbol : data.symbols) {
            add.symbols.push_back(symbol.spec);
        }
        const std::vector<core::BinaryFrame> frames =
            core::split_into_frames(core::pack_payload(core::serialize(add)));
        for (const core::BinaryFrame& frame : frames) {
            OrderCommand& cmd = command(OrderCommandType::BINARY_DATA_COMMAND);
            cmd.user_cookie = 1; // the transfer's id
            cmd.symbol = frame.last ? -1 : 0;
            cmd.order_id = frame.words[0];
            cmd.price = frame.words[1];
            cmd.reserve_bid_price = frame.words[2];
            cmd.size = frame.words[3];
            cmd.uid = frame.words[4];
        }
        for (const config::ReferenceSymbol& symbol : data.symbols) {
            if (symbol.status != "TRADING") {
                OrderCommand& cmd = command(OrderCommandType::SET_SYMBOL_STATUS);
                cmd.symbol = symbol.spec.symbol_id;
                cmd.size = core::to_code(enum_named(symbol.status, core::SymbolStatus::TRADING));
            }
            if (symbol.shard >= 0) {
                OrderCommand& cmd = command(OrderCommandType::MOVE_SYMBOL);
                cmd.symbol = symbol.spec.symbol_id;
                cmd.size = symbol.shard;
            }
            if (symbol.halt_bps != 0) {
                OrderCommand& cmd = command(OrderCommandType::SET_VOLATILITY_HALT);
                cmd.symbol = symbol.spec.symbol_id;
                cmd.price = symbol.halt_bps;
                cmd.size = symbol.halt_auction_s * 1'000'000'000;
                cmd.order_id = symbol.halt_reference_s * 1'000'000'000;
            }
        }
    }
    for (const config::ReferenceAccountClass& rules : data.account_classes) {
        OrderCommand& cmd = command(OrderCommandType::SET_ACCOUNT_CLASS_RULES);
        cmd.symbol = static_cast<std::int32_t>(rules.id);
        cmd.order_id = rules.groups;
        cmd.size = rules.max_orders;
        cmd.price = rules.max_position;
        // The mode in the low byte, the fee discount above it.
        cmd.reserve_bid_price = core::to_code(enum_named(rules.mode, core::AccountMode::TRADE))
                                | (rules.fee_discount_bps << 8);
    }
    for (const config::ReferenceAccounts& accounts : data.accounts) {
        for (std::int64_t uid = accounts.uid; uid < accounts.uid + accounts.count; ++uid) {
            command(OrderCommandType::ADD_USER).uid = uid;
            if (accounts.account_class != 0) {
                OrderCommand& cmd = command(OrderCommandType::SET_ACCOUNT_CLASS);
                cmd.uid = uid;
                cmd.size = accounts.account_class;
            }
        }
    }
    std::int64_t transaction = 1;
    for (const config::ReferenceDeposit& deposit : data.deposits) {
        for (std::int64_t uid = deposit.uid; uid < deposit.uid + deposit.count; ++uid) {
            OrderCommand& cmd = command(OrderCommandType::BALANCE_ADJUSTMENT);
            cmd.uid = uid;
            cmd.symbol = static_cast<std::int32_t>(deposit.currency);
            cmd.price = deposit.amount;
            cmd.order_id = transaction++;
            cmd.order_type = static_cast<core::OrderType>(
                core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
        }
    }
    return out;
}

std::vector<std::string> spec_differences(const core::CoreSymbolSpecification& was,
                                          const core::CoreSymbolSpecification& to) {
    std::vector<std::string> out;
    const auto field = [&out](const char* name, const auto& a, const auto& b) {
        if (a != b) {
            out.emplace_back(name);
        }
    };
    field("type", was.type, to.type);
    field("base_currency", was.base_currency, to.base_currency);
    field("quote_currency", was.quote_currency, to.quote_currency);
    field("base_scale", was.base_scale_k, to.base_scale_k);
    field("quote_scale", was.quote_scale_k, to.quote_scale_k);
    field("taker_fee", was.taker_fee, to.taker_fee);
    field("maker_fee", was.maker_fee, to.maker_fee);
    field("fee_mode", was.fee_mode, to.fee_mode);
    field("margin_buy", was.margin_buy, to.margin_buy);
    field("margin_sell", was.margin_sell, to.margin_sell);
    field("maintenance_margin_bps", was.maintenance_margin_bps, to.maintenance_margin_bps);
    field("initial_margin_bps", was.initial_margin_bps, to.initial_margin_bps);
    field("liquidation_fee_bps", was.liquidation_fee_bps, to.liquidation_fee_bps);
    field("expiry_time", was.expiry_time, to.expiry_time);
    field("max_order_size", was.max_order_size, to.max_order_size);
    field("max_order_notional", was.max_order_notional, to.max_order_notional);
    field("min_price", was.min_price, to.min_price);
    field("max_price", was.max_price, to.max_price);
    field("band_bps", was.band_bps, to.band_bps);
    field("max_orders", was.max_orders, to.max_orders);
    field("price_tick", was.price_tick, to.price_tick);
    field("group", was.group, to.group);
    // Every field `operator==` compares but `symbol_id`; a new specification field goes here too.
    return out;
}

ReferenceChange reference_change(const std::map<std::int32_t, KnownSymbol>& known,
                                 const config::ReferenceData& file,
                                 std::int64_t timestamp) {
    ReferenceChange change;
    std::vector<OrderCommand> later;
    const auto command = [&](OrderCommandType type, std::int32_t symbol) -> OrderCommand& {
        OrderCommand& cmd = later.emplace_back();
        cmd.command = type;
        cmd.timestamp = timestamp;
        cmd.symbol = symbol;
        return cmd;
    };
    std::map<std::int32_t, bool> in_file;
    for (const config::ReferenceSymbol& symbol : file.symbols) {
        const std::int32_t id = symbol.spec.symbol_id;
        in_file[id] = true;
        const auto found = known.find(id);
        if (found == known.end()) {
            change.added.symbols.push_back(symbol);
            continue;
        }
        const KnownSymbol& now = found->second;
        const bool delist = symbol.status == "DELISTED";
        std::vector<std::string> fields = spec_differences(now.spec, symbol.spec);
        if (now.delisted && !delist) {
            fields.emplace_back("status (DELISTED is never left)");
        }
        if (!fields.empty()) {
            std::string line = "symbol " + std::to_string(id) + ": ";
            for (std::size_t i = 0; i < fields.size(); ++i) {
                line += (i == 0 ? "" : ", ") + fields[i];
            }
            change.refused.push_back(line + " changed; refused, nothing done for it");
            continue;
        }
        if (delist && !now.delisted) {
            change.delisted.push_back(id);
            command(OrderCommandType::SET_SYMBOL_STATUS, id).size =
                core::to_code(core::SymbolStatus::DELISTED);
            command(OrderCommandType::CANCEL_SYMBOL_ORDERS, id);
            continue;
        }
        if (!delist
            && (symbol.halt_bps != now.halt_bps || symbol.halt_auction_s != now.halt_auction_s
                || symbol.halt_reference_s != now.halt_reference_s)) {
            change.halts.push_back(id);
            OrderCommand& cmd = command(OrderCommandType::SET_VOLATILITY_HALT, id);
            cmd.price = symbol.halt_bps;
            cmd.size = symbol.halt_auction_s * 1'000'000'000;
            cmd.order_id = symbol.halt_reference_s * 1'000'000'000;
        }
    }
    for (const auto& [id, unused] : known) {
        if (!in_file.contains(id)) {
            change.missing.push_back(id);
        }
    }
    change.commands = reference_commands(change.added, timestamp);
    change.commands.insert(change.commands.end(), later.begin(), later.end());
    return change;
}

void shipper_metrics(std::string& text, const core::JournalShipper::Counters& c) {
    const auto counter = [&text](const char* name, std::uint64_t value) {
        text += std::string{"# TYPE "} + name + " counter\n" + name + " " + std::to_string(value)
                + "\n";
    };
    text += "# TYPE oeme_replica_connected gauge\noeme_replica_connected "
            + std::to_string(c.connected) + "\n";
    text += "# TYPE oeme_replica_sent gauge\noeme_replica_sent " + std::to_string(c.behind) + "\n";
    counter("oeme_replica_connections_total", c.connections);
    counter("oeme_replica_frames_total", c.frames);
    counter("oeme_replica_bytes_total", c.bytes);
    counter("oeme_replica_seeds_total", c.seeds);
    counter("oeme_replica_next_runs_total", c.next_runs);
    counter("oeme_replica_seeds_needed_total", c.seeds_needed);
    counter("oeme_replica_refused_total", c.refused);
}

struct Node::Impl {
    std::mutex mutex;
    std::function<std::string()> render;
    std::unique_ptr<core::MetricsServer> metrics;
    std::unique_ptr<core::JitterMonitor> jitter;
    /// Read at the start, so that a promotion cannot fail on them.
    std::vector<gateway::SessionConfig> sessions;
    std::shared_ptr<gateway::TradeHistory> trades;
    /// Fed by replay too, so a promoted standby has what its primary sent.
    std::shared_ptr<gateway::Dispatch> dispatch;
    std::unique_ptr<gateway::Gateway> gateway;
    std::unique_ptr<gateway::Feed> feed;
    FuturesDesk* desk = nullptr;
    AdminServer* admin = nullptr;
    /// Read at the start, so a promotion cannot fail on it.
    std::optional<std::map<std::int64_t, Operator>> operators;
    Prober* prober = nullptr;
    core::JournalShipper* shipper = nullptr;
    std::string journal_dir;
    std::string balance;
    /// Outlives the role: every store the roles make asks it.
    std::unique_ptr<Archiver> archiver;

    [[nodiscard]] const core::Archive* archive() const {
        return archiver != nullptr ? &archiver->archive() : nullptr;
    }
    core::PeerKey key;

    SystemdNotifier systemd;
    std::atomic<std::int64_t> tick_ns{0};
    std::atomic<std::int64_t> stall_ns{0};
    std::atomic<bool> taking{false};
    /// From the stop on the watchdog is always fed: the drain's bound is the watch.
    std::atomic<bool> stopping{false};
    /// Valid only while `clock_skew_known`.
    std::atomic<std::int64_t> clock_skew_ns{0};
    std::atomic<bool> clock_skew_known{false};
    /// Under `mutex`.
    std::string role;
    /// Under `mutex`.
    std::string stalled;
    std::int64_t stalled_since_ns = 0;

    void tick() { tick_ns.store(steady_ns()); }
    void set_role(std::string now) {
        const std::lock_guard lock{mutex};
        role = std::move(now);
    }
    std::string liveness() {
        const std::int64_t tick = tick_ns.load();
        const std::int64_t bound = stall_ns.load();
        const std::int64_t now = steady_ns();
        if (tick != 0 && bound > 0 && now - tick > bound) {
            return "the role's loop has not run for " + std::to_string((now - tick) / 1'000'000)
                   + " ms";
        }
        const std::lock_guard lock{mutex};
        if (!stalled.empty()) {
            return "stage " + stalled + " holds work and has not moved for "
                   + std::to_string((now - stalled_since_ns) / 1'000'000) + " ms";
        }
        return {};
    }

    void say(std::function<std::string()> source) {
        const std::lock_guard lock{mutex};
        render = std::move(source);
    }
    /// The metrics server first, since it reads the others; each stop may be called again.
    void stop_threads() {
        if (metrics != nullptr) {
            metrics->stop();
        }
        if (archiver != nullptr) {
            archiver->stop();
        }
        if (jitter != nullptr) {
            jitter->stop();
        }
    }
    /// Before the members go: a scrape under way reads them.
    ~Impl() { stop_threads(); }
    Impl() = default;
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    /// Declared after what the render reads, so the render is taken away first.
    struct Unsay {
        Impl* impl;
        ~Unsay() { impl->say({}); }
    };
    /// Declared right after its object, so the pointer is cleared before the object goes.
    template <typename T>
    struct Unseen {
        Impl* impl;
        T* Impl::* field;
        ~Unseen() {
            const std::lock_guard lock{impl->mutex};
            impl->*field = nullptr;
        }
    };
    /// Under the mutex: the serving thread makes and drops the gateway and the feed under it.
    std::string text() {
        const std::lock_guard lock{mutex};
        std::string out = render ? render() : std::string{};
        if (jitter != nullptr) {
            out += core::jitter_metrics(*jitter);
        }
        if (gateway != nullptr) {
            out += gateway->metrics_text();
        }
        if (feed != nullptr) {
            out += feed->metrics_text();
        }
        if (desk != nullptr) {
            out += desk->metrics_text();
        }
        if (admin != nullptr) {
            out += admin->metrics_text();
        }
        if (prober != nullptr) {
            prober->metrics(out);
        }
        if (shipper != nullptr) {
            shipper_metrics(out, shipper->counters());
        }
        out += balance;
        if (archiver != nullptr) {
            archiver->metrics(out);
        }
        disk_metrics(out, journal_dir);
        process_metrics(out);
        if (!role.empty()) {
            out += "# TYPE oeme_role gauge\noeme_role{role=\"" + role + "\"} 1\n";
        }
        if (!stalled.empty()) {
            out += "# TYPE oeme_stage_stalled gauge\noeme_stage_stalled{stage=\"" + stalled
                   + "\"} 1\n";
        }
        clock_metrics(out);
        return out;
    }
    void clock_metrics(std::string& out) const {
        const auto seconds = [](std::int64_t ns) {
            return std::to_string(static_cast<double>(ns) / 1e9);
        };
        if (clock_skew_known.load()) {
            out += "# HELP oeme_clock_skew_seconds This clock less the primary's, from the "
                   "last stamp applied; positive, this clock is ahead. Includes the replay's lag.\n"
                   "# TYPE oeme_clock_skew_seconds gauge\noeme_clock_skew_seconds "
                   + seconds(clock_skew_ns.load()) + "\n";
        }
        const std::int64_t held = core::wall_clock_floor() - core::wall_clock_reading_ns();
        out += "# HELP oeme_clock_held_seconds How far the node's time stands ahead of its own "
               "clock, held at the last stamp it took over; 0 once the clock passed it.\n"
               "# TYPE oeme_clock_held_seconds gauge\noeme_clock_held_seconds "
               + seconds(std::max<std::int64_t>(held, 0)) + "\n";
    }
};

Node::Node(config::NodeConfig config,
           config::ReferenceData reference,
           LifecycleLog& log,
           NodeHooks hooks)
    : config_{std::move(config)},
      reference_{std::move(reference)},
      log_{&log},
      hooks_{std::move(hooks)},
      impl_{std::make_unique<Impl>()} {}

Node::~Node() = default;

std::string Node::role() const {
    return promoted_.load() ? "PRIMARY" : config_.role;
}

std::string Node::liveness() const {
    return impl_->liveness();
}

bool Node::taking() const noexcept {
    return impl_->taking.load();
}

void Node::stalled(const std::string& stage) {
    std::string was;
    {
        const std::lock_guard lock{impl_->mutex};
        if (impl_->stalled == stage) {
            return;
        }
        was = std::exchange(impl_->stalled, stage);
        impl_->stalled_since_ns = steady_ns() - (stage.empty() ? 0 : impl_->stall_ns.load());
    }
    if (!stage.empty()) {
        log_->event("stage_stalled",
                    {{"stage", stage}, {"s", impl_->stall_ns.load() / 1'000'000'000}});
    } else {
        log_->event("stage_moving", {{"stage", was}});
    }
}

std::pair<std::int32_t, std::string> Node::reload_sessions(std::chrono::milliseconds gateway_wait) {
    constexpr auto kSuccess = static_cast<std::int32_t>(CommandResultCode::SUCCESS);
    constexpr auto kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);
    constexpr auto kNotServing = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
    if (impl_->dispatch == nullptr) {
        return {kNotServing, "no gateway here"};
    }
    const gateway::SessionsFile file = gateway::read_sessions(config_.gateway_sessions);
    if (!file.errors.empty()) {
        std::string text = "nothing changed:\n";
        for (const std::string& error : file.errors) {
            text += error + "\n";
        }
        return {kField, text};
    }
    for (const std::string& warning : file.warnings) {
        log_->event("sessions_warning", {{"why", warning}});
    }
    gateway::Gateway* gate = nullptr;
    gateway::SessionsChange change;
    {
        const std::lock_guard lock{impl_->mutex};
        change = gateway::change_sessions(impl_->sessions, file.sessions);
        gate = impl_->gateway.get();
    }
    std::vector<gateway::SessionConfig> added;
    for (const gateway::SessionConfig& session : change.sessions) {
        if (std::ranges::find(change.added, session.id) != change.added.end()) {
            added.push_back(session);
        }
    }
    impl_->dispatch->add_sessions(added);
    if (gate != nullptr && !gate->reload(change.sessions, gateway_wait)) {
        // A task the gateway had not taken is never run, so the sessions in force stay.
        return {kNotServing, "the gateway did not take the change in time; the change is not "
                             "committed, and the gateway keeps the sessions in force: run "
                             "reload-sessions again"};
    }
    {
        const std::lock_guard lock{impl_->mutex};
        impl_->sessions = change.sessions;
    }
    const auto ids = [](const std::vector<std::uint32_t>& list) {
        std::string out;
        for (const std::uint32_t id : list) {
            out += (out.empty() ? "" : " ") + std::to_string(id);
        }
        return out.empty() ? std::string{"none"} : out;
    };
    std::string text = "added " + ids(change.added) + "; changed " + ids(change.changed)
                       + "; removed " + ids(change.removed) + "\n";
    for (const std::string& refused : change.refused) {
        text += refused + "\n";
    }
    for (const std::string& warning : file.warnings) {
        text += "warning: " + warning + "\n";
    }
    log_->event("sessions_reloaded",
                {{"added", ids(change.added)},
                 {"changed", ids(change.changed)},
                 {"removed", ids(change.removed)},
                 {"refused", static_cast<std::int64_t>(change.refused.size())}});
    return {change.refused.empty() ? kSuccess : kField, text};
}

void Node::notify_systemd(std::string_view state) {
    static_cast<void>(impl_->systemd.notify(state));
}

int Node::run(NodeSignals& signals) {
    if (config_.role != "WITNESS" && !config_.journal_dir.empty()) {
        // A promotion since the configuration wins; an unreadable file refuses the start.
        const NodeStateFile file =
            read_node_state_file(std::filesystem::path{config_.journal_dir} / "node.state");
        if (!file.error.empty()) {
            log_->set_role(config_.role);
            log_->event("cannot_start",
                        {{"why", "node.state: " + file.error
                                     + "; put it right or remove it, "
                                       "knowing the epoch it held, before the next start"}});
            return kExitCannotStart;
        }
        if (const std::optional<NodeState>& state = file.state) {
            const bool differs = state->role != config_.role
                                 || static_cast<std::int64_t>(state->epoch) != config_.epoch;
            const std::string configured = config_.role;
            config_.role = state->role;
            config_.epoch = static_cast<std::int64_t>(state->epoch);
            log_->set_role(config_.role);
            if (differs) {
                log_->event("state_file",
                            {{"configured_role", configured}, {"epoch", config_.epoch}});
            }
        }
    }
    log_->set_role(config_.role);
    impl_->set_role(config_.role);
    impl_->stall_ns.store(config_.stall_s * 1'000'000'000);
    epoch_.store(static_cast<std::uint64_t>(config_.epoch));
    char fingerprint[17];
    std::snprintf(fingerprint, sizeof(fingerprint), "%016llx",
                  static_cast<unsigned long long>(core::config_fingerprint(config_.core)));
    const core::ReleaseIdentity release = core::release_identity();
    log_->event("starting", {{"epoch", config_.epoch},
                             {"fingerprint", std::string_view{fingerprint}},
                             {"version", release.version},
                             {"commit", release.commit}});
    if (truncate_tail_ && config_.role != "PRIMARY") {
        log_->event("cannot_start", {{"why", "--truncate-damaged-tail is for a primary's start"},
                                     {"role", config_.role}});
        return kExitCannotStart;
    }
    try {
        // On every way out, the threads that read the node stop here, before its members go.
        struct ThreadsStopped {
            Impl* impl;
            ~ThreadsStopped() { impl->stop_threads(); }
        } threads_stopped{impl_.get()};
        if (!config_.replication_key_file.empty()) {
            core::PeerKeyFile key = core::read_peer_key(config_.replication_key_file);
            if (!key.error.empty()) {
                log_->event("cannot_start", {{"why", "replication.key_file: " + key.error}});
                return kExitCannotStart;
            }
            impl_->key = core::PeerKey{.secret = std::move(key.secret),
                                       .cluster = config_.replication_cluster,
                                       .frame_mac = config_.replication_frame_mac};
            log_->event("peers_authenticated",
                        {{"cluster", config_.replication_cluster},
                         {"frame_mac", config_.replication_frame_mac ? 1 : 0}});
        } else if (config_.role != "PRIMARY" || config_.pipeline.replication
                   || !config_.witness_address.empty()) {
            log_->event("peers_unauthenticated",
                        {{"why", "no replication.key_file: whoever reaches the replication and "
                                 "witness ports is believed"}});
        }
        if (config_.jitter && config_.role != "WITNESS") {
            impl_->jitter = std::make_unique<core::JitterMonitor>(core::JitterMonitor::Config{
                .cpu = config_.jitter_cpu,
                .threshold = std::chrono::nanoseconds{config_.jitter_threshold_ns},
                .interval = std::chrono::milliseconds{config_.jitter_interval_ms}});
            if (!impl_->jitter->start()) {
                log_->event("cannot_start",
                            {{"why", "jitter thread: " + impl_->jitter->failure()}});
                return kExitCannotStart;
            }
        }
        if (config_.metrics_port != 0) {
            std::vector<core::MetricsServer::Probe> probes{
                {"/livez", [this] { return impl_->liveness(); }},
                {"/readyz", [this]() -> std::string {
                     if (impl_->taking.load()) {
                         return {};
                     }
                     return impl_->stopping.load() ? "stopping" : "takes no orders";
                 }}};
            impl_->metrics = std::make_unique<core::MetricsServer>(
                static_cast<std::uint16_t>(config_.metrics_port), [this] { return impl_->text(); },
                [this] { return ready_.load(); }, config_.metrics_address, std::move(probes));
        }
        // From the stop on, the drain's bound and the unit's stop timeout are the watch.
        std::atomic<bool> watchdog_stop{false};
        std::thread watchdog;
        if (impl_->systemd.enabled() && impl_->systemd.watchdog().count() > 0) {
            const auto every = std::chrono::duration_cast<std::chrono::milliseconds>(
                impl_->systemd.watchdog() / 2);
            watchdog = std::thread{[this, every, &watchdog_stop] {
                auto next = Clock::now();
                while (!watchdog_stop.load()) {
                    if (Clock::now() >= next) {
                        if (impl_->stopping.load() || impl_->liveness().empty()) {
                            notify_systemd("WATCHDOG=1");
                        }
                        next = Clock::now() + every;
                    }
                    std::this_thread::sleep_for(std::min<std::chrono::milliseconds>(every, 100ms));
                }
            }};
        }
        struct WatchdogStop {
            std::atomic<bool>* stop;
            std::thread* thread;
            ~WatchdogStop() {
                stop->store(true);
                if (thread->joinable()) {
                    thread->join();
                }
            }
        } watchdog_stop_at_exit{&watchdog_stop, &watchdog};
        if (config_.role != "WITNESS" && config_.gateway_port != 0) {
            gateway::SessionsFile sessions = gateway::read_sessions(config_.gateway_sessions);
            if (!sessions.errors.empty()) {
                for (const std::string& error : sessions.errors) {
                    log_->event("cannot_start", {{"why", "gateway.sessions: " + error}});
                }
                return kExitCannotStart;
            }
            for (const std::string& warning : sessions.warnings) {
                log_->event("sessions_warning", {{"why", warning}});
            }
            impl_->sessions = std::move(sessions.sessions);
            impl_->dispatch = std::make_shared<gateway::Dispatch>(
                impl_->sessions, static_cast<std::size_t>(config_.gateway_history_messages),
                static_cast<std::size_t>(config_.gateway_drop_copy_history));
        }
        if (config_.role != "WITNESS" && config_.admin && !config_.admin_operators.empty()) {
            OperatorsFile operators = read_operators(config_.admin_operators);
            if (!operators.errors.empty()) {
                for (const std::string& error : operators.errors) {
                    log_->event("cannot_start", {{"why", "admin.operators: " + error}});
                }
                return kExitCannotStart;
            }
            impl_->operators = std::move(operators.by_uid);
        }
        if (config_.role != "WITNESS" && config_.feed_port != 0 && config_.feed_trade_history > 0) {
            impl_->trades = std::make_shared<gateway::TradeHistory>(
                static_cast<std::size_t>(config_.feed_trade_history));
        }
        // Under the mutex, as everything the render reads: the metrics server already serves.
        {
            const std::lock_guard lock{impl_->mutex};
            impl_->journal_dir = config_.journal_dir;
        }
        if (config_.role != "WITNESS" && !config_.journal_dir.empty()
            && !config_.journal_archive_command.empty()) {
            auto made = std::make_unique<Archiver>(config_, *log_);
            made->start();
            const std::lock_guard lock{impl_->mutex};
            impl_->archiver = std::move(made);
        }
        int code = kExitCannotStart;
        if (config_.role != "WITNESS" && config_.journal_dir.empty()) {
            log_->event("cannot_start",
                        {{"why", "journal.dir: a primary and a standby keep their runs there"}});
        } else if (config_.role == "WITNESS") {
            code = run_witness(signals);
        } else if (config_.role == "STANDBY" || config_.role == "REPLICA") {
            code = run_standby(signals);
        } else {
            code = run_primary(signals);
        }
        while (code == kTurnStandby && !signals.stop.load()) {
            config_.role = "STANDBY";
            log_->set_role(config_.role);
            impl_->set_role(config_.role);
            impl_->stopping.store(false);
            promoted_.store(false);
            code = run_standby(signals);
        }
        if (code == kTurnStandby) {
            code = kExitStopped;
        }
        ready_.store(false);
        impl_->taking.store(false);
        impl_->tick_ns.store(0);
        if (impl_->archiver != nullptr) {
            impl_->archiver->stop();
        }
        if (impl_->metrics != nullptr) {
            impl_->metrics->stop();
        }
        if (impl_->jitter != nullptr) {
            impl_->jitter->stop();
        }
        log_->event("exited", {{"code", static_cast<std::int64_t>(code)}});
        return code;
    } catch (const std::exception& error) {
        log_->event("cannot_start", {{"why", error.what()}});
        return kExitCannotStart;
    }
}

int Node::run_witness(NodeSignals& signals) {
    std::filesystem::create_directories(config_.journal_dir);
    WitnessServer witness{
        (std::filesystem::path{config_.journal_dir} / "witness.state").string(),
        config_.witness_listen_address,
        static_cast<std::uint16_t>(config_.witness_port),
        std::chrono::milliseconds{config_.witness_lease_ms},
        static_cast<std::uint64_t>(config_.epoch),
        static_cast<std::uint32_t>(config_.node_id),
        *log_,
        impl_->key,
        WitnessLimits{.idle_timeout = std::chrono::milliseconds{config_.witness_idle_timeout_ms},
                      .per_address =
                          static_cast<std::size_t>(config_.witness_connections_per_address)}};
    impl_->say([&witness] {
        const WitnessState state = witness.state();
        return "# TYPE oeme_witness_epoch gauge\noeme_witness_epoch " + std::to_string(state.epoch)
               + "\n# TYPE oeme_witness_holder gauge\noeme_witness_holder "
               + std::to_string(state.holder)
               + "\n# TYPE oeme_witness_auth_failures_total counter"
                 "\noeme_witness_auth_failures_total "
               + std::to_string(witness.refused())
               + "\n# TYPE oeme_witness_connections_refused_total counter"
                 "\noeme_witness_connections_refused_total "
               + std::to_string(witness.connections_refused())
               + "\n# TYPE oeme_witness_idle_closed_total counter"
                 "\noeme_witness_idle_closed_total "
               + std::to_string(witness.idle_closed()) + "\n";
    });
    const Impl::Unsay unsay{impl_.get()};
    ready_.store(true);
    notify_systemd("READY=1\nSTATUS=witness");
    witness.run(signals.stop);
    impl_->stopping.store(true);
    notify_systemd("STOPPING=1");
    return kExitStopped;
}

namespace {

/// A folder's entries on disk: a name made or removed in it survives a crash once this returns.
bool sync_folder(const std::filesystem::path& folder) {
    const int dir = ::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) {
        return false;
    }
    const bool synced = ::fsync(dir) == 0;
    ::close(dir);
    return synced;
}

bool mark_reference_pending(const std::filesystem::path& folder) {
    const std::filesystem::path file = folder / kReferencePending;
    const std::string_view text = "a first start applies its reference data\n";
    const int fd = ::open(file.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        return false;
    }
    std::size_t done = 0;
    bool ok = true;
    while (ok && done < text.size()) {
        const ::ssize_t wrote = ::write(fd, text.data() + done, text.size() - done);
        if (wrote < 0 && errno == EINTR) {
            continue;
        }
        ok = wrote > 0;
        done += ok ? static_cast<std::size_t>(wrote) : 0;
    }
    ok = ok && ::fsync(fd) == 0;
    ok = ::close(fd) == 0 && ok;
    return ok && sync_folder(folder);
}

bool clear_reference_pending(const std::filesystem::path& folder) {
    std::error_code error;
    std::filesystem::remove(folder / kReferencePending, error);
    return !error && sync_folder(folder);
}

void follow_replay(PipelinedExchangeCore& core,
                   const std::shared_ptr<gateway::Dispatch>& dispatch,
                   const std::shared_ptr<gateway::TradeHistory>& trades) {
    if (dispatch == nullptr && trades == nullptr) {
        return;
    }
    if (dispatch != nullptr) {
        dispatch->set_spec_source(
            [&core](std::int32_t symbol) -> const core::CoreSymbolSpecification* {
                const core::OrderBook* book = core.book(symbol);
                return book != nullptr ? &book->symbol_spec() : nullptr;
            });
    }
    core.set_replay_handler([dispatch = dispatch.get(), trades = trades.get()](
                                const OrderCommand& cmd, const core::EventPoolView& events) {
        if (dispatch != nullptr) {
            dispatch->dispatch(cmd, events, [](const gateway::Answer&) {});
        }
        if (trades != nullptr) {
            trades->record(cmd, events);
        }
    });
}

/// The node's time resumes from the last stamp replayed, so a clock behind cannot take it back.
void hold_time_from_replay(const PipelinedExchangeCore& core, LifecycleLog& log) {
    const std::int64_t last = core.replayed_time();
    core::hold_wall_clock_from(last);
    if (const std::int64_t behind = last - core::wall_clock_reading_ns(); behind > 0) {
        log.event("clock_behind", {{"last_stamp", last}, {"ms", behind / 1'000'000}});
    }
}

/// Before the core runs: replaying is over, and its books are read on no other thread.
void stop_following_replay(PipelinedExchangeCore& core,
                           const std::shared_ptr<gateway::Dispatch>& dispatch) {
    core.set_replay_handler({});
    if (dispatch != nullptr) {
        dispatch->set_spec_source({});
    }
}

class Serving {
public:
    Serving(PipelinedExchangeCore& core,
            core::FileSnapshotStorage& store,
            const config::NodeConfig& config,
            LifecycleLog& log,
            std::int64_t next_snapshot)
        : core_{&core},
          store_{&store},
          config_{&config},
          log_{&log},
          next_snapshot_{next_snapshot},
          last_snapshot_{Clock::now()},
          balance_report_s_{config.balance_report_s},
          snapshot_interval_s_{config.snapshot_interval_s},
          snapshot_keep_{config.snapshot_keep} {}

    void set_schedule(std::int64_t balance_report_s,
                      std::int64_t snapshot_interval_s,
                      std::int64_t snapshot_keep) {
        balance_report_s_.store(balance_report_s);
        snapshot_interval_s_.store(snapshot_interval_s);
        snapshot_keep_.store(snapshot_keep);
    }

    void after_stop_snapshot(std::function<void(std::int64_t)> then) {
        after_stop_snapshot_ = std::move(then);
    }

    void on_balance(std::function<void(std::string)> publish) { publish_ = std::move(publish); }

    void on_round(std::function<void()> round) { round_ = std::move(round); }

    /// No snapshot is begun while a stage is stalled.
    void stalled_from(std::function<std::string()> stage) { stalled_ = std::move(stage); }

    void watch_writes(std::filesystem::path folder, std::function<void()> progress) {
        snapshot_folder_ = std::move(folder);
        write_progress_ = std::move(progress);
    }

    void request_switchover(std::function<bool(std::int64_t)> hand) {
        {
            const std::lock_guard lock{asks_mutex_};
            hand_ = std::move(hand);
        }
        switching_.store(true);
    }
    [[nodiscard]] bool switching() const noexcept { return switching_.load(); }

    /// An exception while serving is a failure; the stop still runs in order while all is there.
    int run(NodeSignals& signals, const std::function<void()>& stopping) {
        try {
            return serve_rounds(signals, stopping);
        } catch (const std::exception& error) {
            return fail_in_order(std::string{"serving: "} + error.what(), stopping);
        } catch (...) {
            return fail_in_order("serving: an exception of no known type", stopping);
        }
    }

    int failed() {
        const core::StageFailure failure = core_->failure();
        const int code = exit_code_for(failure);
        log_->event(code == kExitHalted ? "halted" : "failed", {{"why", failure.what}});
        return code;
    }

private:
    void stop_taking(const std::function<void()>& stopping) {
        if (!stopped_taking_ && stopping) {
            stopped_taking_ = true;
            stopping();
        }
    }

    int fail_in_order(const std::string& why, const std::function<void()>& stopping) {
        log_->event("failed", {{"why", why}});
        close_asks();
        try {
            stop_taking(stopping);
        } catch (const std::exception& error) {
            log_->event("failed", {{"why", std::string{"stopping: "} + error.what()}});
        } catch (...) {
            log_->event("failed", {{"why", "stopping: an exception of no known type"}});
        }
        core_->will_stop();
        core_->stop();
        return core_->failed() ? failed() : kExitFailed;
    }

    int serve_rounds(NodeSignals& signals, const std::function<void()>& stopping) {
        while (!signals.stop.load() && !switching_.load()) {
            if (core_->failed()) {
                const int code = failed();
                close_asks();
                stop_taking(stopping);
                core_->stop();
                return code;
            }
            watch_replication();
            const std::int64_t balance_every = balance_report_s_.load();
            if (balance_every > 0 && publish_
                && Clock::now() - last_balance_ >= std::chrono::seconds{balance_every}) {
                report_balance();
            }
            const std::int64_t snapshot_every = snapshot_interval_s_.load();
            if (snapshot_every > 0 && config_->pipeline.journaling_enabled
                && Clock::now() - last_snapshot_ >= std::chrono::seconds{snapshot_every}) {
                if (const std::string stage = stalled_stage(); !stage.empty()) {
                    // Its persist would wait behind the stalled stage; the next interval retries.
                    last_snapshot_ = Clock::now();
                    log_->event("snapshot_skipped", {{"why", "scheduled"}, {"stage", stage}});
                } else {
                    take_snapshot("scheduled");
                }
            }
            answer_asks();
            if (round_) {
                round_();
            }
            std::this_thread::sleep_for(10ms);
        }
        const bool switching = switching_.load();
        log_->event(switching ? "switching_over" : "stopping");
        close_asks();
        stop_taking(stopping);
        // Drain, then a stop snapshot so the next start replays nothing; a stalled stage skips it.
        const std::int64_t taken = core_->claimed();
        const bool drained =
            taken < 0 || core_->await_for(taken, std::chrono::seconds{config_->stop_drain_s});
        if (!drained && !core_->failed()) {
            const core::PipelinedExchangeCore::StagePositions at = core_->stage_positions();
            log_->event("stop_stalled", {{"stage", core::stage_behind(core::primary_stages(at))},
                                         {"claimed", at.claimed},
                                         {"results", at.results},
                                         {"s", config_->stop_drain_s}});
        }
        // From here a gone or silent standby fails the stop rather than holds it: the snapshot and
        // the core's stop wait for it, and with none would wait for good.
        core_->will_stop();
        bool snapshot_taken = !config_->pipeline.journaling_enabled;
        if (drained && config_->pipeline.journaling_enabled && !core_->failed()) {
            const auto [result, id] = take_snapshot("at_stop");
            snapshot_taken = result == CommandResultCode::SUCCESS;
            if (snapshot_taken && after_stop_snapshot_) {
                after_stop_snapshot_(id);
            }
        }
        bool handed = false;
        if (switching && drained && snapshot_taken && !core_->failed()) {
            // The standby's own acknowledgement: `replicated` passes it when answering alone.
            const std::int64_t last = core_->claimed();
            const core::Replicator* replicator = core_->replicator();
            const auto held = [replicator] {
                return replicator != nullptr ? replicator->acknowledged() : std::int64_t{-1};
            };
            // Whole again: a standby that lost its link right after acknowledging is waited for.
            const auto ready = [replicator] {
                return replicator != nullptr && replicator->connected()
                       && replicator->standby_whole();
            };
            const auto until = Clock::now() + 10s;
            while ((held() < last || !ready()) && Clock::now() < until && !core_->failed()) {
                std::this_thread::sleep_for(1ms);
            }
            std::function<bool(std::int64_t)> hand;
            {
                const std::lock_guard lock{asks_mutex_};
                hand = hand_;
            }
            handed = held() >= last && hand && hand(last);
            log_->event(handed ? "handed_over" : "switchover_failed",
                        {{"last", last},
                         {"replicated", core_->stage_positions().replicated},
                         {"acknowledged", held()}});
        } else if (switching) {
            log_->event("switchover_failed", {{"why", "the stop did not drain or snapshot"}});
        }
        core_->stop();
        if (handed && !core_->failed()) {
            log_->event("stopped", {{"commands", core_->claimed() + 1}});
            return kTurnStandby;
        }
        if (core_->failed()) {
            return failed();
        }
        if (!drained) {
            return kExitFailed;
        }
        log_->event("stopped", {{"commands", core_->claimed() + 1}});
        return kExitStopped;
    }

public:
    /// From any thread; taken on the serving thread between its rounds.
    std::pair<std::int32_t, std::string> snapshot_now() {
        constexpr auto kNotServing = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
        if (!config_->pipeline.journaling_enabled) {
            return {kNotServing,
                    "journaling is off: a snapshot would hold what no journal follows"};
        }
        std::unique_lock lock{asks_mutex_};
        if (asks_closed_) {
            return {kNotServing, "the node is stopping"};
        }
        const std::uint64_t ticket = ++asked_;
        asks_answered_.wait(lock, [&] { return answered_ >= ticket || asks_closed_; });
        if (answered_ < ticket) {
            return {kNotServing, "the node is stopping"};
        }
        return answer_;
    }

private:
    void answer_asks() {
        std::uint64_t asked = 0;
        {
            const std::lock_guard lock{asks_mutex_};
            asked = asked_;
        }
        if (asked == answered_) {
            return;
        }
        if (const std::string stage = stalled_stage(); !stage.empty()) {
            log_->event("snapshot_skipped", {{"why", "asked"}, {"stage", stage}});
            const std::lock_guard lock{asks_mutex_};
            answer_ = {static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING),
                       "stage " + stage + " holds work and does not move: no snapshot now"};
            answered_ = asked;
            asks_answered_.notify_all();
            return;
        }
        const auto [result, id] = take_snapshot("asked");
        const std::lock_guard lock{asks_mutex_};
        answer_ = {core::to_code(result), result == CommandResultCode::SUCCESS
                                              ? "snapshot " + std::to_string(id)
                                              : std::string{core::name(result)}};
        answered_ = asked;
        asks_answered_.notify_all();
    }

    std::atomic<bool> switching_{false};
    std::function<bool(std::int64_t)> hand_; ///< under `asks_mutex_`

    void close_asks() {
        const std::lock_guard lock{asks_mutex_};
        asks_closed_ = true;
        asks_answered_.notify_all();
    }

    std::pair<CommandResultCode, std::int64_t> take_snapshot(std::string_view why) {
        last_snapshot_ = Clock::now();
        const auto began = Clock::now();
        const std::int64_t id = next_snapshot_++;
        // Stamped on the node's clock: a recovery from it holds its time from this stamp.
        CommandResultCode result = CommandResultCode::NEW;
        {
            const WriteProgress progress{snapshot_folder_, id, write_progress_};
            result = core_->snapshot(id, wall_ns());
        }
        const std::int64_t ms = ms_since(began);
        if (result != CommandResultCode::SUCCESS) {
            log_->event("snapshot_failed",
                        {{"id", id}, {"why", why}, {"result", core::name(result)}});
            return {result, id};
        }
        const core::PipelinedExchangeCore::SnapshotStats stats = core_->snapshot_stats();
        log_->event("snapshot",
                    {{"id", id},
                     {"why", why},
                     {"ms", ms},
                     {"pause_us", static_cast<std::int64_t>(stats.last_pause_nanos / 1000U)},
                     {"capture_us", static_cast<std::int64_t>(stats.last_capture_nanos / 1000U)},
                     {"write_ms", static_cast<std::int64_t>(stats.last_write_nanos / 1'000'000U)}});
        retain();
        return {result, id};
    }

    /// The newest `snapshot.keep` snapshots stay; a failure costs only disk.
    void retain() {
        const std::int64_t keep = snapshot_keep_.load();
        if (keep == 0) {
            return;
        }
        std::vector<std::int64_t> ids = store_->snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
        std::ranges::sort(ids);
        while (static_cast<std::int64_t>(ids.size()) > keep) {
            const std::int64_t id = ids.front();
            ids.erase(ids.begin());
            std::size_t partitions = 0;
            for (const std::int32_t partition : store_->journal_partitions(id)) {
                partitions += store_->drop_journal_partition(id, partition) ? 1U : 0U;
            }
            if (store_->drop_snapshot(id)) {
                log_->event("snapshot_dropped",
                            {{"id", id}, {"partitions", static_cast<std::int64_t>(partitions)}});
            }
        }
        // Snapshots cut short before the oldest kept, and their journals, follow nothing kept.
        if (!ids.empty()) {
            for (const std::int64_t id :
                 store_->snapshot_ids(core::SnapshotModule::RISK_ENGINE, 0)) {
                if (id < ids.front()) {
                    static_cast<void>(store_->drop_snapshot(id));
                }
            }
            for (const std::int64_t base : store_->journal_base_ids()) {
                if (base >= ids.front()) {
                    break;
                }
                for (const std::int32_t partition : store_->journal_partitions(base)) {
                    static_cast<void>(store_->drop_journal_partition(base, partition));
                }
            }
        }
    }

    void report_balance() {
        last_balance_ = Clock::now();
        const std::optional<core::TotalCurrencyBalanceReport> report =
            core_->total_balance_report();
        if (!report.has_value()) {
            return;
        }
        std::string text = "# TYPE oeme_currency_imbalance gauge\n";
        for (const std::int32_t currency : report->currencies()) {
            text += "oeme_currency_imbalance{currency=\"" + std::to_string(currency) + "\"} "
                    + std::to_string(report->imbalance(currency)) + "\n";
        }
        text += "# TYPE oeme_currency_total gauge\n";
        const auto parts = [&](std::string_view part,
                               const std::map<std::int32_t, std::int64_t>& totals) {
            for (const auto& [currency, total] : totals) {
                text += "oeme_currency_total{currency=\"" + std::to_string(currency) + "\",part=\""
                        + std::string{part} + "\"} " + std::to_string(total) + "\n";
            }
        };
        parts("accounts", report->account_balances);
        parts("orders", report->orders_balances);
        parts("positions", report->positions_value);
        parts("fees", report->fees);
        parts("adjustments", report->adjustments);
        parts("suspends", report->suspends);
        parts("insurance", report->insurance);
        parts("withdrawal_holds", report->withdrawal_holds);
        text += "# TYPE oeme_balance_report_timestamp_seconds gauge\n"
                "oeme_balance_report_timestamp_seconds "
                + std::to_string(wall_ms() / 1'000) + "\n";
        publish_(std::move(text));
        const bool holds = report->identity_holds();
        if (!holds && balance_held_) {
            for (const std::int32_t currency : report->currencies()) {
                if (report->imbalance(currency) != 0) {
                    log_->event("balance_broken",
                                {{"currency", static_cast<std::int64_t>(currency)},
                                 {"imbalance", report->imbalance(currency)}});
                }
            }
        }
        balance_held_ = holds;
    }

    void watch_replication() {
        const core::Replicator* replicator = core_->replicator();
        if (replicator == nullptr) {
            return;
        }
        const bool connected = replicator->connected();
        const bool degraded = replicator->degraded();
        if (connected != connected_) {
            log_->event(connected ? "standby_connected" : "standby_lost");
            connected_ = connected;
        }
        if (degraded != degraded_) {
            if (degraded) {
                log_->event("answering_alone");
            }
            degraded_ = degraded;
        }
        // Whole as the witness is told: a standby back with less is not, until it has caught up.
        const bool whole = connected && replicator->standby_whole();
        if (whole != whole_) {
            if (whole) {
                log_->event("standby_whole");
            }
            whole_ = whole;
        }
        const std::uint64_t refused = replicator->counters().refused;
        if (refused > refused_) {
            log_->event("standby_refused", {{"refused", static_cast<std::int64_t>(refused)}});
            refused_ = refused;
        }
    }

    [[nodiscard]] std::string stalled_stage() const {
        return stalled_ ? stalled_() : std::string{};
    }

    std::function<void(std::string)> publish_;
    std::function<void()> round_;
    std::function<std::string()> stalled_;
    std::filesystem::path snapshot_folder_;
    std::function<void()> write_progress_;
    Clock::time_point last_balance_{}; ///< long ago: the first report comes as serving starts
    bool balance_held_ = true;
    PipelinedExchangeCore* core_;
    core::FileSnapshotStorage* store_;
    const config::NodeConfig* config_;
    LifecycleLog* log_;
    std::int64_t next_snapshot_;
    Clock::time_point last_snapshot_;
    std::atomic<std::int64_t> balance_report_s_;
    std::atomic<std::int64_t> snapshot_interval_s_;
    std::atomic<std::int64_t> snapshot_keep_;
    bool connected_ = false;
    bool degraded_ = false;
    bool whole_ = false;
    std::uint64_t refused_ = 0;
    std::mutex asks_mutex_;
    std::condition_variable asks_answered_;
    std::uint64_t asked_ = 0; ///< snapshots asked for, under asks_mutex_
    std::uint64_t answered_ = 0; ///< of them answered; written under asks_mutex_
    bool asks_closed_ = false;
    std::pair<std::int32_t, std::string> answer_;
    std::function<void(std::int64_t)> after_stop_snapshot_;
    bool stopped_taking_ = false; ///< the serving thread's
};

std::string history_file(const config::NodeConfig& config, std::uint64_t epoch) {
    return (run_folder(config, epoch) / "gateway.history").string();
}

/// Below `standby.silence_ms`, which catch-up reads can outlast.
constexpr auto kCatchUpHeartbeat = 10ms;

bool heartbeat_if_quiet(core::ReplicationLink& link,
                        core::MessageSeal& seal,
                        std::uint64_t epoch,
                        std::int64_t sequence,
                        Clock::time_point& sent_at,
                        std::vector<std::byte>& scratch) {
    const auto now = Clock::now();
    if (now - sent_at < kCatchUpHeartbeat) {
        return true;
    }
    std::array<std::byte, core::kReplicationHeaderBytes> header{};
    core::encode_replication_header(
        core::ReplicationHeader{.type = core::ReplicationMessage::HEARTBEAT,
                                .sequence = sequence,
                                .epoch = epoch,
                                .payload = 0},
        header.data());
    sent_at = now;
    return core::send_sealed(link, seal, header, {}, scratch);
}

/// Heartbeats keep the standby while the frames it already holds are read past.
std::optional<std::int64_t> send_journal_after(core::ReplicationLink& link,
                                               core::MessageSeal& seal,
                                               core::SnapshotStorage& store,
                                               std::int64_t held,
                                               std::uint64_t epoch) {
    const std::vector<std::int64_t> bases = core::journal_bases(store);
    std::unique_ptr<core::JournalReader> reader;
    std::size_t at = bases.size();
    while (at > 0) {
        --at;
        reader = std::make_unique<core::JournalReader>(store, bases[at]);
        reader->base_zero_begins_run();
        if (reader->seek(held)) {
            break;
        }
        reader.reset();
    }
    if (reader == nullptr) {
        return std::nullopt;
    }
    std::int64_t last = held;
    std::vector<std::byte> scratch;
    auto sent_at = Clock::now();
    for (;;) {
        core::JournalReader::Frame frame;
        const core::JournalReader::Next next = reader->next(frame);
        if (next == core::JournalReader::Next::DAMAGED) {
            return std::nullopt;
        }
        if (next == core::JournalReader::Next::NOT_YET) {
            if (++at >= bases.size()) {
                return last;
            }
            reader = std::make_unique<core::JournalReader>(store, bases[at]);
            if (!reader->begin_at_start()) {
                return last;
            }
            continue;
        }
        if (frame.last <= held || frame.last <= last) {
            if (!heartbeat_if_quiet(link, seal, epoch, last, sent_at, scratch)) {
                return std::nullopt;
            }
            continue;
        }
        std::array<std::byte, core::kReplicationHeaderBytes> header{};
        core::encode_replication_header(
            core::ReplicationHeader{.type = core::ReplicationMessage::FRAME,
                                    .sequence = frame.last,
                                    .epoch = epoch,
                                    .payload = static_cast<std::uint32_t>(frame.bytes.size())},
            header.data());
        if (!core::send_sealed(link, seal, header, frame.bytes, scratch)) {
            return std::nullopt;
        }
        sent_at = Clock::now();
        last = frame.last;
    }
}

bool fetch_from_standby(core::ReplicationLink& link,
                        core::MessageAssembler& incoming,
                        core::PeerSession& session,
                        PipelinedExchangeCore& core,
                        core::SnapshotStorage& store,
                        std::uint64_t epoch,
                        std::int64_t& fetched) {
    std::array<std::byte, core::kReplicationHeaderBytes> ask{};
    core::encode_replication_header(core::ReplicationHeader{.type = core::ReplicationMessage::FETCH,
                                                            .sequence = core.replayed(),
                                                            .epoch = epoch,
                                                            .payload = 0},
                                    ask.data());
    std::vector<std::byte> scratch;
    if (!core::send_sealed(link, session.out, ask, {}, scratch)) {
        return false;
    }
    for (;;) {
        core::ReplicationHeader header;
        std::span<const std::byte> payload;
        if (core::receive_message(link, incoming, session.in, 30s, header, payload)
            != core::Received::MESSAGE) {
            return false;
        }
        if (header.type == core::ReplicationMessage::FETCHED) {
            return header.sequence == core.replayed();
        }
        if (header.type == core::ReplicationMessage::ACK) {
            continue; // what it held, acknowledged on greeting
        }
        if (header.type != core::ReplicationMessage::FRAME || header.epoch != epoch
            || !core::journal_frame_intact(payload) || !store.append_journal(payload)
            || !core.apply_journal_frame(payload)) {
            return false;
        }
        fetched = header.sequence;
    }
}

bool acknowledged(core::ReplicationLink& link,
                  core::MessageAssembler& incoming,
                  core::PeerSession& session,
                  std::uint64_t epoch,
                  std::int64_t sequence) {
    const auto until = Clock::now() + 30s;
    auto sent_at = Clock::now();
    std::vector<std::byte> scratch;
    while (Clock::now() < until) {
        if (!heartbeat_if_quiet(link, session.out, epoch, sequence, sent_at, scratch)) {
            return false;
        }
        core::ReplicationHeader header;
        std::span<const std::byte> payload;
        if (core::receive_message(link, incoming, session.in, kCatchUpHeartbeat, header, payload)
            != core::Received::MESSAGE) {
            continue;
        }
        if (header.type == core::ReplicationMessage::ACK && header.sequence >= sequence) {
            return true;
        }
    }
    return false;
}

} // namespace

int Node::rejoin(std::string_view why) {
    if (config_.standby_of.empty()) {
        log_->event("halted", {{"why", std::string{why} + "; standby.of names nobody to follow"}});
        return kExitHalted;
    }
    if (!write_node_state(
            std::filesystem::path{config_.journal_dir} / "node.state",
            NodeState{.role = "STANDBY", .epoch = static_cast<std::uint64_t>(config_.epoch)})) {
        log_->event("cannot_start", {{"why", "node.state could not be written"}});
        return kExitCannotStart;
    }
    log_->event("rejoining", {{"why", why}, {"of", config_.standby_of}});
    return kTurnStandby;
}

std::optional<int> Node::restart_run(NodeSignals& signals,
                                     PipelinedExchangeCore& core,
                                     std::unique_ptr<core::FileSnapshotStorage>& store) {
    const auto epoch = static_cast<std::uint64_t>(config_.epoch);
    const auto node = static_cast<std::uint32_t>(config_.node_id);
    const auto stopped = [this] {
        log_->event("stopped", {{"held", -1}});
        return kExitStopped;
    };
    const StartExtension extension{impl_->systemd};
    // 1. Who holds the line: a newer epoch at the witness is a standby promoted meanwhile.
    bool alone_answered = false;
    std::optional<WitnessClient> witness;
    if (!config_.witness_address.empty()) {
        notify_systemd("STATUS=asking the witness");
        witness.emplace(config_.witness_address, impl_->key);
        auto said = Clock::now();
        for (;;) {
            if (signals.stop.load()) {
                return stopped();
            }
            const std::optional<WitnessMessage> say =
                witness->ask(Ask::QUERY, node, epoch, 0, 500ms);
            if (say.has_value()) {
                if (say->epoch > epoch || say->node != node) {
                    return rejoin("the witness gave the line to another node");
                }
                // Its standby was not whole: what it answered alone is on this disk only.
                alone_answered = say->applied == 0;
                break;
            }
            if (Clock::now() - said >= 10s) {
                log_->event("waiting_for_witness", {{"witness", config_.witness_address}});
                said = Clock::now();
            }
            std::this_thread::sleep_for(100ms);
        }
    }

    // 2. The standby: whichever of the two holds more brings the other up to it.
    const std::int64_t mine = core.replayed();
    {
        notify_systemd("STATUS=waiting for the standby");
        core::TcpEndpoint endpoint{static_cast<std::uint16_t>(config_.replication_port),
                                   config_.replication_address};
        const auto deadline =
            Clock::now() + std::chrono::seconds{config_.replication_restart_wait_s};
        auto said = Clock::now();
        log_->event("waiting_for_standby",
                    {{"held", mine}, {"s", config_.replication_restart_wait_s}});
        for (;;) {
            if (signals.stop.load()) {
                return stopped();
            }
            if (Clock::now() >= deadline) {
                if (alone_answered || config_.replication_restart_alone) {
                    log_->event("restarting_alone",
                                {{"why", alone_answered ? "the witness says it answered alone"
                                                        : "replication.restart_alone"}});
                    break;
                }
                if (Clock::now() - said >= 10s) {
                    log_->event("waiting_for_standby", {{"held", mine}, {"s", -1}});
                    said = Clock::now();
                }
            }
            std::unique_ptr<core::ReplicationLink> link = endpoint.accept(200ms);
            if (link == nullptr) {
                continue;
            }
            core::MessageAssembler incoming;
            core::PeerSession session;
            core::StandbyGreeting greeting;
            if (core::accept_standby(*link, impl_->key, epoch, core.fingerprint(), 2s, incoming,
                                     session, greeting)
                != core::Greeted::OK) {
                continue;
            }
            if (greeting.epoch > epoch) {
                return rejoin("the standby holds a newer epoch");
            }
            if (greeting.epoch < epoch || greeting.held == core::kSeedRequest) {
                log_->event("standby_met", {{"held", greeting.held},
                                            {"epoch", static_cast<std::int64_t>(greeting.epoch)}});
                break;
            }
            if (greeting.held > mine) {
                std::int64_t fetched = mine;
                if (!fetch_from_standby(*link, incoming, session, core, *store, epoch, fetched)) {
                    // What it held past this disk may have been answered: not without it.
                    log_->event("fetch_failed", {{"held", core.replayed()}});
                    continue;
                }
                if (core.replayed() == mine) {
                    log_->event("standby_met",
                                {{"held", greeting.held},
                                 {"epoch", static_cast<std::int64_t>(greeting.epoch)}});
                } else {
                    log_->event("fetched", {{"from", mine}, {"to", core.replayed()}});
                }
            } else if (greeting.held < mine) {
                const std::optional<std::int64_t> sent =
                    send_journal_after(*link, session.out, *store, greeting.held, epoch);
                if (!sent.has_value() || !acknowledged(*link, incoming, session, epoch, mine)) {
                    log_->event("standby_not_caught_up", {{"held", greeting.held}});
                    break;
                }
                log_->event("standby_caught_up", {{"from", greeting.held}, {"to", mine}});
            } else {
                log_->event("standby_met", {{"held", greeting.held},
                                            {"epoch", static_cast<std::int64_t>(greeting.epoch)}});
            }
            break;
        }
    }

    std::uint64_t next = epoch + 1;
    if (witness.has_value()) {
        notify_systemd("STATUS=advancing the epoch");
        for (;;) {
            if (signals.stop.load()) {
                return stopped();
            }
            const std::optional<WitnessMessage> say =
                witness->ask(Ask::ADVANCE, node, epoch, 0, 500ms);
            if (say.has_value()) {
                if (say->kind == 1) {
                    next = say->epoch;
                    break;
                }
                if (say->epoch > epoch && say->node != node) {
                    return rejoin("the witness gave the line to another node");
                }
            }
            std::this_thread::sleep_for(100ms);
        }
    }
    const std::int64_t last = core.replayed();
    core.settle_replay();
    core.set_previous_run(epoch, last);
    hold_time_from_replay(core, *log_);
    auto next_store = make_store(config_, next, impl_->archive());
    if (!core.begin_run(*next_store, wall_ns()) || !next_store->start_journal(0)) {
        log_->event("cannot_start", {{"why", "the next run could not begin"}});
        return kExitCannotStart;
    }
    if (!write_node_state(std::filesystem::path{config_.journal_dir} / "node.state",
                          NodeState{.role = "PRIMARY", .epoch = next})) {
        log_->event("cannot_start", {{"why", "node.state could not be written"}});
        return kExitCannotStart;
    }
    config_.epoch = static_cast<std::int64_t>(next);
    epoch_.store(next);
    core.set_storage(*next_store);
    store = std::move(next_store);
    log_->event("run_begun", {{"epoch", static_cast<std::int64_t>(next)},
                              {"from", static_cast<std::int64_t>(epoch)},
                              {"held", last}});
    return std::nullopt;
}

int Node::run_primary(NodeSignals& signals) {
    notify_systemd("STATUS=recovering");
    const auto epoch = static_cast<std::uint64_t>(config_.epoch);
    auto store = make_store(config_, epoch, impl_->archive());
    auto core = make_core(config_, epoch);
    core->set_storage(*store);

    std::vector<std::int64_t> ids = store->snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0);
    std::ranges::sort(ids);
    std::int64_t next_snapshot = 1;
    bool fresh = false;
    const auto began = Clock::now();
    if (!ids.empty()) {
        const std::int64_t id = ids.back();
        // A first start whose reference was not all answered would serve without the rest.
        const std::filesystem::path pending = run_folder(config_, epoch) / kReferencePending;
        std::error_code looked;
        const bool unfinished = std::filesystem::exists(pending, looked);
        if (unfinished || looked) {
            log_->event(
                "cannot_start",
                {{"why", looked ? pending.string() + " cannot be looked at: " + looked.message()
                                : "the run's first start did not finish applying its "
                                  "reference data ("
                                      + pending.string()
                                      + "): set the run's folder aside and start again, "
                                        "which begins the run from the reference data"},
                 {"snapshot", id}});
            return kExitCannotStart;
        }
        const auto descriptor = PipelinedExchangeCore::read_descriptor(*store, id);
        if (descriptor.has_value() && descriptor->fingerprint != core->fingerprint()) {
            const std::string was = hex16(descriptor->fingerprint);
            const std::string now = hex16(core->fingerprint());
            // A journal after the snapshot would replay into other answers under new rules.
            if (config_.accept_rules != was || journal_commands(*store, id) != 0) {
                log_->event("cannot_start", {{"why", "the snapshot was taken under other rules"},
                                             {"snapshot", id},
                                             {"rules", was},
                                             {"these_rules", now}});
                return kExitCannotStart;
            }
            core->accept_rules_of(descriptor->fingerprint);
            log_->event("rules_changed", {{"snapshot", id}, {"from", was}, {"to", now}});
        }
        if (impl_->dispatch != nullptr
            && impl_->dispatch->history().load(history_file(config_, epoch), epoch, id)) {
            log_->event(
                "history_loaded",
                {{"snapshot", id},
                 {"messages", static_cast<std::int64_t>(impl_->dispatch->history().held())}});
        }
        core::JournalDamage damage = core::JournalDamage::REFUSE;
        if (truncate_tail_) {
            // Damage at the very end is a power cut's unacknowledged frames; else nothing is cut.
            const JournalDamageFound found = find_journal_damage(*core, *store, id);
            if (!found.error.empty() || (!found.none && !found.at_tail)) {
                log_->event("cannot_start",
                            {{"why", "--truncate-damaged-tail: the damage is not the tail of the "
                                     "journal's last partition; nothing cut"},
                             {"snapshot", id},
                             {"base", found.base},
                             {"partition", static_cast<std::int64_t>(found.partition)},
                             {"at_byte", static_cast<std::int64_t>(found.offset)},
                             {"error", found.error}});
                return kExitCannotStart;
            }
            if (found.none) {
                log_->event("journal_tail_whole", {{"snapshot", id}});
            } else {
                log_->event("journal_tail_cut",
                            {{"snapshot", id},
                             {"base", found.base},
                             {"partition", static_cast<std::int64_t>(found.partition)},
                             {"at_byte", static_cast<std::int64_t>(found.offset)},
                             {"bytes", static_cast<std::int64_t>(found.size - found.offset)},
                             {"last_kept", found.last_kept},
                             {"from", found.last_kept + 1}});
                damage = core::JournalDamage::TRUNCATE_LAST_PARTITION;
            }
        }
        follow_replay(*core, impl_->dispatch, impl_->trades);
        // `recover` cuts only what this found, and refuses a cut it would not make.
        const bool recovered = core->recover(id, true, damage);
        stop_following_replay(*core, impl_->dispatch);
        if (!recovered) {
            // Group commit can leave damage before unsynced frames: nothing acknowledged is lost.
            constexpr const char* kRunbook =
                "oeme-journal dump on the run folder says where the damage is; with a standby "
                "that holds the line, promote it and seed this node again from an empty folder";
            constexpr const char* kRunbookAndCut =
                "oeme-journal dump on the run folder says where the damage is; with a standby "
                "that holds the line, promote it and seed this node again from an empty folder; "
                "damage after a power cut that lies past the last command acknowledged is cut by "
                "one start with --truncate-damaged-tail";
            log_->event("cannot_start",
                        {{"why", "recovery refused: damage, or a journal that cannot be read"},
                         {"snapshot", id},
                         {"see", truncate_tail_ ? kRunbook : kRunbookAndCut}});
            return kExitCannotStart;
        }
        next_snapshot = first_free_snapshot(*store, id);
        log_->event("recovered", {{"snapshot", id}, {"ms", ms_since(began)}});
        if (!config_.pipeline.replication) {
            hold_time_from_replay(*core, *log_);
        } else {
            // A new run follows either way; `kExitStopped` (0) means stopped while waiting.
            if (const std::optional<int> code = restart_run(signals, *core, store)) {
                return *code;
            }
            next_snapshot = 1;
        }
    } else {
        if (const std::vector<std::string> errors = reference_errors(config_, reference_);
            !errors.empty()) {
            for (const std::string& error : errors) {
                log_->event("cannot_start", {{"why", "reference data: " + error}});
            }
            return kExitCannotStart;
        }
        // Until the reference data is answered, a marker beside snapshot 0 refuses recovery.
        if (!reference_.empty() && !mark_reference_pending(run_folder(config_, epoch))) {
            log_->event("cannot_start",
                        {{"why", "the run's reference marker could not be written"},
                         {"file", (run_folder(config_, epoch) / kReferencePending).string()}});
            return kExitCannotStart;
        }
        if (!core->begin_run(*store, wall_ns()) || !store->start_journal(0)) {
            log_->event("cannot_start",
                        {{"why", "the run's first snapshot or journal could not be written"}});
            return kExitCannotStart;
        }
        fresh = true;
        log_->event("run_begun", {{"epoch", static_cast<std::int64_t>(epoch)}});
    }
    return serve(signals, std::move(core), std::move(store), next_snapshot, fresh);
}

int Node::serve(NodeSignals& signals,
                std::unique_ptr<PipelinedExchangeCore> core,
                std::unique_ptr<core::FileSnapshotStorage> store,
                std::int64_t next_snapshot,
                bool apply_reference) {
    const auto epoch = epoch_.load();
    std::unique_ptr<core::TcpEndpoint> async_endpoint;
    if (config_.replication_async_port != 0) {
        async_endpoint = std::make_unique<core::TcpEndpoint>(
            static_cast<std::uint16_t>(config_.replication_async_port),
            config_.replication_address);
    }
    std::unique_ptr<core::TcpEndpoint> endpoint;
    if (config_.pipeline.replication) {
        endpoint = std::make_unique<core::TcpEndpoint>(
            static_cast<std::uint16_t>(config_.replication_port), config_.replication_address);
        core->set_replication(*endpoint);
        core->set_peer_key(impl_->key);
        core->set_epoch(epoch);
    }
    std::unique_ptr<LeaseKeeper> lease;
    if (!config_.witness_address.empty()) {
        // Answers alone only while the witness grants the role; renews only while it progresses.
        lease = std::make_unique<LeaseKeeper>(
            *core, config_.witness_address, static_cast<std::uint32_t>(config_.node_id), epoch,
            *log_, impl_->key, std::chrono::milliseconds{config_.witness_progress_ms});
        core->set_lease(lease->until());
        core->set_progress(lease->progress_until());
        if (!lease->start(10s)) {
            log_->event("cannot_start", {{"why", "the witness did not grant the lease"}});
            return kExitCannotStart;
        }
    }
    gateway::Gateway* gate = nullptr;
    if (config_.gateway_port != 0) {
        const std::lock_guard lock{impl_->mutex};
        impl_->gateway = std::make_unique<gateway::Gateway>(gateway::GatewayConfig{
            .address = config_.gateway_address,
            .port = static_cast<std::uint16_t>(config_.gateway_port),
            .sessions = impl_->sessions,
            .resend_messages = static_cast<std::size_t>(config_.gateway_resend_messages),
            .dispatch = impl_->dispatch,
            .expiry = config_.tick_ms > 0,
            .heartbeat_ms = config_.gateway_heartbeat_ms,
            .idle_timeout_ms = config_.gateway_idle_timeout_ms,
            .login_timeout_ms = config_.gateway_login_timeout_ms,
            .first_bytes_ms = config_.gateway_first_bytes_ms,
            .waiting_per_address = static_cast<std::size_t>(config_.gateway_waiting_per_address),
            .send_buffer_kb = static_cast<std::size_t>(config_.gateway_send_buffer_kb),
            .answer_spill_limit = static_cast<std::size_t>(config_.gateway_answer_spill_limit),
            .cpu = static_cast<int>(config_.gateway_cpu),
            .spin = config_.gateway_spin,
            .proxy_protocol = config_.gateway_proxy_protocol,
            // A run begun elsewhere may hold orders of sessions whose clients never come back here.
            .absent_cancel_ms = apply_reference ? 0 : config_.gateway_reconnect_grace_ms,
            .on_auth =
                [this](const gateway::AuthEvent& e) {
                    if (e.what == "session_login_refusals_unlogged") {
                        log_->event(e.what, {{"count", e.suppressed}});
                        return;
                    }
                    log_->event(e.what, {{"session", static_cast<std::int64_t>(e.session)},
                                         {"account", e.account},
                                         {"address", e.address},
                                         {"reason", e.reason},
                                         {"key", e.key}});
                },
            .account_order_rate = config_.gateway_account_order_rate,
            .account_order_burst = config_.gateway_account_order_burst,
            .account_cancel_rate = config_.gateway_account_cancel_rate,
            .account_cancel_burst = config_.gateway_account_cancel_burst,
            .busy_percent = config_.gateway_busy_percent});
        gate = impl_->gateway.get();
    }
    gateway::Feed* feed = nullptr;
    if (config_.feed_port != 0) {
        const std::lock_guard lock{impl_->mutex};
        impl_->feed = std::make_unique<gateway::Feed>(gateway::FeedConfig{
            .address = config_.feed_address,
            .port = static_cast<std::uint16_t>(config_.feed_port),
            .queue_bytes = static_cast<std::size_t>(config_.feed_queue_mb) << 20,
            .send_buffer_kb = static_cast<std::size_t>(config_.feed_send_buffer_kb),
            .max_depth = static_cast<std::uint16_t>(config_.feed_max_depth),
            .connections_per_address =
                static_cast<std::size_t>(config_.feed_connections_per_address),
            .subscribe_timeout_ms = config_.feed_subscribe_timeout_ms,
            .cpu = static_cast<int>(config_.feed_cpu),
            .proxy_protocol = config_.feed_proxy_protocol,
            .epoch = epoch,
            .started = std::chrono::duration_cast<std::chrono::nanoseconds>(
                           std::chrono::system_clock::now().time_since_epoch())
                           .count(),
            .trades = impl_->trades,
            .max_subscribers = static_cast<std::size_t>(config_.feed_max_subscribers),
            .buffer_budget_bytes = static_cast<std::size_t>(config_.feed_buffer_budget_mb) << 20,
            .retransmit_batches = static_cast<std::size_t>(config_.feed_retransmit_batches),
            .stats_ms = config_.feed_stats_ms,
            .conflate_bytes = static_cast<std::size_t>(config_.feed_conflate_kb) << 10});
        feed = impl_->feed.get();
    }
    std::atomic<bool> applying{apply_reference};
    std::atomic<std::int64_t> refused{0};
    std::atomic<std::int64_t> first_refused{-1};
    // Set once the loop exists and cleared before it goes; the admin thread reads it.
    std::atomic<Serving*> serving_now{nullptr};
    std::unique_ptr<AdminServer> admin;
    if (config_.admin) {
        admin = std::make_unique<AdminServer>(
            (std::filesystem::path{config_.journal_dir} / "admin.sock").string(), *core, *log_,
            [&serving_now]() -> std::pair<std::int32_t, std::string> {
                Serving* const serving = serving_now.load();
                if (serving == nullptr) {
                    return {static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING),
                            "the node is not serving"};
                }
                return serving->snapshot_now();
            });
    }
    AdminServer* const admin_now = admin.get();
    if (admin_now != nullptr) {
        admin_now->set_adjust_limit(config_.admin_adjust_limit);
        admin_now->set_client_timeout(std::chrono::milliseconds{config_.admin_client_timeout_ms});
        admin_now->set_socket_group(config_.admin_socket_group);
        if (impl_->operators.has_value()) {
            admin_now->set_operators(*impl_->operators);
        }
    }
    // The metrics stop reading the channel before it goes, on every way out of here.
    struct AdminMetricsOff {
        Impl* impl;
        ~AdminMetricsOff() {
            const std::lock_guard lock{impl->mutex};
            impl->admin = nullptr;
        }
    } admin_metrics_off{impl_.get()};
    std::unique_ptr<FuturesDesk> desk;
    if (config_.futures_mark_ms > 0) {
        desk = std::make_unique<FuturesDesk>(
            *core, FuturesDeskConfig{.interval = std::chrono::milliseconds{config_.futures_mark_ms},
                                     .marks_from_book = config_.futures_mark_source == "BOOK",
                                     .liquidation_band_bps = config_.futures_liquidation_band_bps,
                                     .funding_interval_s = config_.futures_funding_interval_s,
                                     .funding_cap_bps = config_.futures_funding_cap_bps});
        desk->set_log(log_);
    }
    FuturesDesk* const desk_now = desk.get();
    // On every way out the metrics stop reading the desk, prober and shipper before they go.
    const Impl::Unseen<FuturesDesk> desk_unseen{impl_.get(), &Impl::desk};
    const auto known = std::make_shared<SymbolRegistry>();
    const auto board = std::make_shared<StatusBoard>();
    core->set_results_handler([this, gate, feed, admin_now, desk_now, known, board, &applying,
                               &refused, &first_refused](const OrderCommand& cmd,
                                                         const core::EventPoolView& events) {
        if (applying.load(std::memory_order_relaxed)) {
            if (cmd.result_code != CommandResultCode::SUCCESS
                && cmd.result_code != CommandResultCode::ACCEPTED) {
                if (refused.fetch_add(1) == 0) {
                    first_refused.store(static_cast<std::int64_t>(core::to_code(cmd.result_code)));
                }
            }
            return;
        }
        if (cmd.command == OrderCommandType::BINARY_DATA_COMMAND && cmd.symbol == -1
            && AdminServer::owns(cmd)) [[unlikely]] {
            // The symbols a reload registered join before any result of theirs.
            symbols_added(cmd, *known, *board, feed, desk_now);
        }
        if (feed != nullptr) {
            feed->on_result(cmd, events);
        }
        if (gate != nullptr) {
            gate->on_result(cmd, events);
        }
        board->on_result(cmd, events);
        if (admin_now != nullptr && AdminServer::owns(cmd)) {
            admin_now->on_result(cmd);
        }
        if (desk_now != nullptr) {
            desk_now->on_result(cmd, events);
        }
        if (hooks_.results) {
            hooks_.results(cmd, events);
        }
    });
    // A stalled stage cannot hold a report query longer than a stop's drain.
    core->set_query_wait(std::chrono::seconds{config_.stop_drain_s});
    core->start();
    impl_->say([&core, keeper = lease.get()] {
        return core::primary_metrics(*core) + (keeper != nullptr ? keeper->metrics_text() : "");
    });
    // If the core still runs (an exception) it stops here first: its results stage calls these.
    struct NetworkStop {
        Impl* impl;
        std::atomic<std::uint16_t>* ports[2];
        std::unique_ptr<PipelinedExchangeCore>* core;
        ~NetworkStop() {
            ports[0]->store(0);
            ports[1]->store(0);
            impl->say({});
            if (*core != nullptr && (*core)->running()) {
                try {
                    (*core)->will_stop();
                    (*core)->stop();
                } catch (...) { // NOLINT(bugprone-empty-catch): a destructor; the caller logs
                }
            }
            // Stopped where a scrape may still read their counters; let go under the mutex.
            std::unique_ptr<gateway::Gateway> gone_gateway;
            std::unique_ptr<gateway::Feed> gone_feed;
            if (impl->gateway != nullptr) {
                impl->gateway->stop();
            }
            if (impl->feed != nullptr) {
                impl->feed->stop();
            }
            {
                const std::lock_guard lock{impl->mutex};
                gone_gateway = std::move(impl->gateway);
                gone_feed = std::move(impl->feed);
            }
        }
    } network_stop{impl_.get(), {&gateway_port_, &feed_port_}, &core};

    if (apply_reference && !reference_.empty()) {
        const std::vector<OrderCommand> commands = reference_commands(reference_, wall_ns());
        std::int64_t last = -1;
        constexpr std::size_t kBatch = 4'096;
        for (std::size_t at = 0; at < commands.size(); at += kBatch) {
            const std::size_t n = std::min(kBatch, commands.size() - at);
            last = core->submit_service(std::span<const OrderCommand>{commands}.subspan(at, n));
            if (last == PipelinedExchangeCore::kRefused) {
                break;
            }
        }
        if (last == PipelinedExchangeCore::kRefused || !core->await(last) || refused.load() != 0) {
            log_->event("cannot_start", {{"why", "the reference data was refused"},
                                         {"refused", refused.load()},
                                         {"first_result", first_refused.load()}});
            // Neither the metrics nor the lease keeper reads the core after this: it goes next.
            impl_->say({});
            if (lease != nullptr) {
                lease->stop();
            }
            core->stop();
            // A run without all its reference data is set aside; the next start begins it again.
            core.reset();
            store.reset();
            const std::filesystem::path folder = run_folder(config_, epoch);
            const std::filesystem::path aside =
                folder.string() + ".refused-" + std::to_string(wall_ms());
            std::error_code error;
            std::filesystem::rename(folder, aside, error);
            log_->event("run_set_aside", {{"folder", aside.string()}, {"moved", error ? 0 : 1}});
            return kExitCannotStart;
        }
        // Answered, so durable: the run is begun. A marker left would refuse the next start.
        if (!clear_reference_pending(run_folder(config_, epoch))) {
            log_->event("cannot_start",
                        {{"why", "the reference data was applied, and its marker could not be "
                                 "removed"},
                         {"file", (run_folder(config_, epoch) / kReferencePending).string()}});
            core->stop();
            return kExitCannotStart;
        }
        log_->event("reference_applied",
                    {{"commands", static_cast<std::int64_t>(commands.size())},
                     {"symbols", static_cast<std::int64_t>(reference_.symbols.size())}});
    }
    // Nothing in flight: the books as they stand are where the clock, fees and feed begin.
    const std::vector<const core::OrderBook*> books = core->books();
    std::vector<std::int32_t> symbols;
    gateway::FeeTable fees;
    for (const core::OrderBook* book : books) {
        symbols.push_back(book->symbol_spec().symbol_id);
        fees.set(book->symbol_spec());
        {
            const std::lock_guard lock{board->mutex};
            board->status[book->symbol_spec().symbol_id] = book->status();
        }
        const core::AuctionState& halt = book->auction();
        const std::lock_guard lock{known->mutex};
        known->symbols[book->symbol_spec().symbol_id] =
            KnownSymbol{.spec = book->symbol_spec(),
                        .delisted = book->status() == core::SymbolStatus::DELISTED,
                        .halt_bps = halt.halt_bps,
                        .halt_auction_s = halt.halt_auction_ns / 1'000'000'000,
                        .halt_reference_s = halt.reference_every_ns / 1'000'000'000};
        if (desk != nullptr) {
            desk->watch(book->symbol_spec());
        }
    }
    if (impl_->dispatch != nullptr) {
        impl_->dispatch->set_fees(std::move(fees));
        impl_->dispatch->set_spec_source(
            [known](std::int32_t symbol) -> const core::CoreSymbolSpecification* {
                const std::lock_guard lock{known->mutex};
                const auto found = known->symbols.find(symbol);
                return found != known->symbols.end() ? &found->second.spec : nullptr;
            });
    }
    if (feed != nullptr) {
        feed->follow(books);
        std::string error;
        if (!feed->start(error)) {
            log_->event("cannot_start", {{"why", error}});
            core->stop();
            return kExitCannotStart;
        }
        feed_port_.store(feed->port());
        log_->event("feed_listening", {{"port", static_cast<std::int64_t>(feed->port())}});
    }
    applying.store(false);
    if (gate != nullptr) {
        std::string error;
        if (!gate->start(*core, epoch, error)) {
            log_->event("cannot_start", {{"why", error}});
            core->stop();
            return kExitCannotStart;
        }
        gateway_port_.store(gate->port());
        log_->event("gateway_listening",
                    {{"port", static_cast<std::int64_t>(gate->port())},
                     {"sessions", static_cast<std::int64_t>(impl_->sessions.size())}});
    }
    // Every book, not only the reference data's, which a promoted standby never read.
    std::unique_ptr<core::CoreClock<PipelinedExchangeCore>> clock;
    if (config_.tick_ms > 0) {
        clock = std::make_unique<core::CoreClock<PipelinedExchangeCore>>(*core);
        for (const std::int32_t symbol : symbols) {
            clock->track(symbol);
        }
        clock->start(std::chrono::milliseconds{config_.tick_ms});
        const std::lock_guard lock{known->mutex};
        known->clock = clock.get();
    }
    // The registry lets go of the clock before it goes, on every way out of here.
    struct ClockOff {
        SymbolRegistry* registry;
        ~ClockOff() {
            const std::lock_guard lock{registry->mutex};
            registry->clock = nullptr;
        }
    } clock_off{known.get()};
    if (desk != nullptr) {
        desk->arm();
        desk->start();
        const std::lock_guard lock{impl_->mutex};
        impl_->desk = desk.get();
    }
    Serving serving{*core, *store, config_, *log_, next_snapshot};
    serving_now.store(&serving);
    if (impl_->dispatch != nullptr) {
        serving.after_stop_snapshot([this, epoch](std::int64_t id) {
            if (!impl_->dispatch->history().save(history_file(config_, epoch), epoch, id)) {
                log_->event("history_not_saved", {{"snapshot", id}});
            }
        });
    }
    serving.on_balance([this](std::string text) {
        const std::lock_guard lock{impl_->mutex};
        impl_->balance = std::move(text);
    });
    // Not during the stop: from then the drain's bound is the watch.
    serving.watch_writes(run_folder(config_, epoch), [this] {
        if (!impl_->stopping.load()) {
            impl_->tick();
        }
    });
    serving.stalled_from([this] {
        const std::lock_guard lock{impl_->mutex};
        return impl_->stalled;
    });
    core::StallWatch watch;
    serving.on_round([this, &core, &watch] {
        impl_->tick();
        stalled(watch.observe(core::primary_stages(core->stage_positions()), Clock::now(),
                              std::chrono::nanoseconds{impl_->stall_ns.load()}));
    });
    std::unique_ptr<Prober> prober;
    const Impl::Unseen<Prober> prober_unseen{impl_.get(), &Impl::prober};
    if (config_.pipeline.replication && config_.replication_probe_s > 0) {
        prober = std::make_unique<Prober>(*core, std::chrono::seconds{config_.replication_probe_s},
                                          *log_);
        prober->start();
        const std::lock_guard lock{impl_->mutex};
        impl_->prober = prober.get();
    }
    LiveConfig live;
    // Its handlers read the loop, the prober and `live`, so the channel stops before they go.
    struct AdminStop {
        AdminServer* admin;
        std::atomic<Serving*>* serving;
        ~AdminStop() {
            if (admin != nullptr) {
                admin->stop();
            }
            serving->store(nullptr);
        }
    } admin_stop{admin.get(), &serving_now};
    live.config = config_;
    if (admin != nullptr) {
        static constexpr auto kSuccess = static_cast<std::int32_t>(CommandResultCode::SUCCESS);
        static constexpr auto kField = static_cast<std::int32_t>(wire::GatewayResult::FIELD);
        static constexpr auto kNotServing =
            static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
        static constexpr auto kAccepted = static_cast<std::int32_t>(CommandResultCode::ACCEPTED);
        static constexpr auto kBusy = static_cast<std::int32_t>(wire::GatewayResult::BUSY);
        using Answer = std::pair<std::int32_t, std::string>;
        admin->on(wire::AdminAction::SET, [this, &live, &serving, gate, admin_now,
                                           desk_now = desk.get()](const wire::AdminRequest&,
                                                                  std::string_view text) {
            const std::lock_guard lock{live.mutex};
            SettingChange change = change_setting(live.config, text);
            if (!change.path.empty()) {
                const config::NodeConfig& c = live.config;
                serving.set_schedule(c.balance_report_s, c.snapshot_interval_s, c.snapshot_keep);
                impl_->stall_ns.store(c.stall_s * 1'000'000'000);
                if (impl_->archiver != nullptr) {
                    impl_->archiver->set_poll(std::chrono::milliseconds{c.journal_archive_poll_ms});
                }
                if (gate != nullptr) {
                    gate->set_timers(c.gateway_heartbeat_ms, c.gateway_idle_timeout_ms);
                    gate->set_busy_percent(c.gateway_busy_percent);
                }
                admin_now->set_adjust_limit(c.admin_adjust_limit);
                admin_now->set_client_timeout(std::chrono::milliseconds{c.admin_client_timeout_ms});
                if (desk_now != nullptr) {
                    desk_now->set_limits(c.futures_liquidation_band_bps, c.futures_funding_cap_bps);
                }
                log_->event("setting_changed", {{"setting", change.path}, {"to", change.text}});
            }
            return Answer{change.result, std::move(change.text)};
        });
        admin->on(wire::AdminAction::SESSIONS, [gate](const wire::AdminRequest&, std::string_view) {
            if (gate == nullptr) {
                return Answer{kNotServing, "no gateway here"};
            }
            const auto views = gate->sessions_now();
            if (!views.has_value()) {
                return Answer{kNotServing, "the gateway did not answer"};
            }
            std::string text;
            for (const gateway::SessionView& s : *views) {
                text += "session " + std::to_string(s.id) + " account " + std::to_string(s.account)
                        + (s.role != gateway::SessionRole::TRADE
                               ? " " + std::string{gateway::role_name(s.role)}
                               : std::string{})
                        + (s.keys > 1 ? " two-keys" : "")
                        + (s.cancel_on_disconnect ? " cancel-on-disconnect" : "")
                        + (s.disabled ? " DISABLED" : "")
                        + (s.connected ? " connected from " + s.address : " not connected")
                        + " next out " + std::to_string(s.next_out_seq) + " last in "
                        + std::to_string(s.last_client_seq) + "\n";
            }
            return Answer{kSuccess, text.empty() ? std::string{"no sessions\n"} : text};
        });
        admin->on(wire::AdminAction::KICK,
                  [gate](const wire::AdminRequest& request, std::string_view) {
                      if (gate == nullptr) {
                          return Answer{kNotServing, "no gateway here"};
                      }
                      if (request.value <= 0 || request.value > 0xFFFF'FFFF) {
                          return Answer{kField, "kick wants session=N"};
                      }
                      const auto kicked = gate->kick(static_cast<std::uint32_t>(request.value));
                      if (!kicked.has_value()) {
                          return Answer{kNotServing, "the gateway did not answer"};
                      }
                      return *kicked ? Answer{kSuccess, "closed"}
                                     : Answer{kField, "session " + std::to_string(request.value)
                                                          + " has no connection here"};
                  });
        admin->on(
            wire::AdminAction::RELOAD_SESSIONS,
            [this](const wire::AdminRequest&, std::string_view) { return reload_sessions(); });
        admin->on(wire::AdminAction::SWITCHOVER, [this, &serving, &core, lease_now = lease.get()](
                                                     const wire::AdminRequest&, std::string_view) {
            if (!config_.pipeline.replication) {
                return Answer{kNotServing, "no replication here"};
            }
            if (config_.standby_of.empty()) {
                return Answer{kField, "standby.of names nobody for this node to follow after it"};
            }
            if (!core->replica_connected() || !core->replicator()->standby_whole()) {
                return Answer{kNotServing, "the standby is not connected, or not whole"};
            }
            if (serving.switching()) {
                return Answer{kNotServing, "a switchover is under way"};
            }
            serving.request_switchover([this, &core, lease_now](std::int64_t last) {
                // Asked again right before the release: the drain may have lost the standby.
                const core::Replicator* replicator = core->replicator();
                if (replicator == nullptr || !replicator->connected()
                    || !replicator->standby_whole() || replicator->acknowledged() < last) {
                    log_->event("switchover_failed",
                                {{"why", "the standby does not hold everything answered"}});
                    return false;
                }
                if (lease_now != nullptr && !lease_now->release(2s)) {
                    log_->event("switchover_failed",
                                {{"why", "the witness took no release, or the standby was not "
                                         "whole"}});
                    return false;
                }
                if (!core->handover(last)) {
                    return false;
                }
                // A HANDOVER lost with its link is sent again to a standby back within the wait;
                // done once a link that carried it went and no standby came back.
                const auto until = Clock::now() + 10s;
                while (!replicator->handover_taken() && Clock::now() < until && !core->failed()) {
                    std::this_thread::sleep_for(1ms);
                }
                return replicator->handover_taken();
            });
            return Answer{kSuccess, "switching over: this node stops taking orders, hands the role "
                                    "to its standby once it holds everything, and follows it"};
        });
        admin->on(wire::AdminAction::RELOAD_REFERENCE, [this, known, admin_now = admin.get()](
                                                           const wire::AdminRequest&,
                                                           std::string_view) {
            if (config_.reference.empty()) {
                return Answer{kNotServing, "no reference file: node.reference is empty"};
            }
            {
                // An earlier transfer in flight owns `adding` until its last frame. Only this
                // thread fills it, so it cannot fill between here and the change below.
                const std::lock_guard lock{known->mutex};
                if (!known->adding.empty()) {
                    return Answer{kBusy, "busy: the symbols' transfer of an earlier "
                                         "reload-reference is not answered yet; await-result "
                                         "on its ticket says when it is, then reload again\n"};
                }
            }
            config::LoadedReference file = config::load_reference(config_.reference);
            for (std::string& error : reference_errors(config_, file.data)) {
                file.errors.push_back(std::move(error));
            }
            if (!file.ok()) {
                std::string text = "nothing changed:\n";
                for (const std::string& error : file.errors) {
                    text += error + "\n";
                }
                log_->event("reference_reload_failed",
                            {{"file", config_.reference},
                             {"errors", static_cast<std::int64_t>(file.errors.size())},
                             {"first", file.errors.front()}});
                return Answer{kField, text};
            }
            ReferenceChange change;
            {
                const std::lock_guard lock{known->mutex};
                change = reference_change(known->symbols, file.data, wall_ns());
                for (const config::ReferenceSymbol& symbol : change.added.symbols) {
                    known->adding.push_back(
                        KnownSymbol{.spec = symbol.spec,
                                    .delisted = symbol.status == "DELISTED",
                                    .halt_bps = symbol.halt_bps,
                                    .halt_auction_s = symbol.halt_auction_s,
                                    .halt_reference_s = symbol.halt_reference_s});
                }
            }
            std::optional<AdminServer::Unanswered> unanswered;
            const std::vector<std::int32_t> results =
                admin_now->run_commands(change.commands, &unanswered);
            // The results stage takes the symbols if the last frame applies later.
            const bool transfer_in_flight = unanswered.has_value() && unanswered->applies
                                            && change.commands[unanswered->index].command
                                                   == OrderCommandType::BINARY_DATA_COMMAND;
            if (!transfer_in_flight) {
                const std::lock_guard lock{known->mutex};
                known->adding.clear();
            }
            std::int32_t result = kSuccess;
            for (const std::int32_t one : results) {
                if (one != kSuccess && one != kAccepted) {
                    result = one;
                }
            }
            // Unanswered but sequenced: ACCEPTED with its ticket, unless it applies nothing.
            if (unanswered.has_value() && result == kSuccess) {
                result = unanswered->applies ? kAccepted : kNotServing;
            }
            if (results.size() < change.commands.size() && result == kSuccess) {
                result = kNotServing;
            }
            if (result == kSuccess) {
                // A spec the gateway may hold is never written again.
                const std::lock_guard lock{known->mutex};
                for (const std::int32_t id : change.delisted) {
                    known->symbols[id].delisted = true;
                }
                for (const config::ReferenceSymbol& symbol : file.data.symbols) {
                    if (std::ranges::find(change.halts, symbol.spec.symbol_id)
                        != change.halts.end()) {
                        KnownSymbol& now = known->symbols[symbol.spec.symbol_id];
                        now.halt_bps = symbol.halt_bps;
                        now.halt_auction_s = symbol.halt_auction_s;
                        now.halt_reference_s = symbol.halt_reference_s;
                    }
                }
            }
            const auto ids = [](const std::vector<std::int32_t>& list) {
                std::string out;
                for (const std::int32_t id : list) {
                    out += (out.empty() ? "" : " ") + std::to_string(id);
                }
                return out.empty() ? std::string{"none"} : out;
            };
            std::vector<std::int32_t> added;
            for (const config::ReferenceSymbol& symbol : change.added.symbols) {
                added.push_back(symbol.spec.symbol_id);
            }
            std::string text = "added " + ids(added) + "; delisted " + ids(change.delisted)
                               + "; halts changed " + ids(change.halts) + "; not in the file "
                               + ids(change.missing) + "\n";
            for (const std::string& refusal : change.refused) {
                text += refusal + "\n";
                log_->event("reference_change_refused", {{"detail", refusal}});
            }
            if (unanswered.has_value()) {
                text += "stopped at command " + std::to_string(unanswered->index + 1) + " of "
                        + std::to_string(change.commands.size()) + ", not answered within 10 s: "
                        + "sequence " + std::to_string(unanswered->sequence);
                if (!unanswered->applies) {
                    text += ", a frame of the symbols' transfer before its last; the frames after "
                            "it were not sent, so the transfer applies nothing\n";
                } else if (unanswered->ticket != 0) {
                    text += " ticket " + std::to_string(unanswered->ticket)
                            + "; it may still apply, and the commands after it were not sent. "
                              "await-result value="
                            + std::to_string(unanswered->ticket) + " says whether it applied\n";
                    if (transfer_in_flight) {
                        text += "if the symbols' transfer applies, the gateway, the feed, the "
                                "clock and the futures desk take its symbols as it does\n";
                    }
                } else {
                    text += "; the node is stopping before its answer, and the state after the "
                            "restart says whether it applied\n";
                }
            } else if (result != kSuccess) {
                text += "stopped at command " + std::to_string(results.size()) + " of "
                        + std::to_string(change.commands.size()) + ": "
                        + std::string{wire::result_name(result)} + "\n";
            }
            log_->event("reference_reloaded",
                        {{"result", wire::result_name(result)},
                         {"added", ids(added)},
                         {"delisted", ids(change.delisted)},
                         {"halts", ids(change.halts)},
                         {"refused", static_cast<std::int64_t>(change.refused.size())},
                         {"missing", ids(change.missing)},
                         {"commands", static_cast<std::int64_t>(change.commands.size())}});
            return Answer{result == kSuccess && !change.refused.empty() ? kField : result, text};
        });
        // Unanswered within 10 s: ACCEPTED with its ticket, and the symbols after it are not sent.
        const auto unanswered_text = [](std::int32_t id, const AdminServer::Unanswered& gone,
                                        const std::vector<std::int32_t>& not_reached) {
            std::string out = "symbol " + std::to_string(id)
                              + ": ACCEPTED, not answered within 10 s: sequence "
                              + std::to_string(gone.sequence);
            out += gone.ticket != 0 ? " ticket " + std::to_string(gone.ticket)
                                          + "; await-result says whether it applied\n"
                                    : "; the node is stopping before its answer\n";
            if (!not_reached.empty()) {
                out += "not sent, the run stopped there:";
                for (const std::int32_t other : not_reached) {
                    out += " " + std::to_string(other);
                }
                out += "\n";
            }
            return out;
        };
        // A journaled SET_SYMBOL_STATUS each, so a standby promoted midway holds what was done.
        admin->on(wire::AdminAction::HALT_ALL, [this, board, unanswered_text,
                                                admin_now = admin.get()](const wire::AdminRequest&,
                                                                         std::string_view) {
            std::vector<std::pair<std::int32_t, core::SymbolStatus>> halting;
            {
                const std::lock_guard lock{board->mutex};
                for (const auto& [id, status] : board->status) {
                    if (status == core::SymbolStatus::TRADING
                        || status == core::SymbolStatus::AUCTION) {
                        halting.emplace_back(id, status);
                    }
                }
            }
            std::int32_t result = kSuccess;
            std::string failed;
            std::string before;
            std::int64_t halted = 0;
            for (std::size_t at = 0; at < halting.size(); ++at) {
                const auto& [id, was] = halting[at];
                OrderCommand cmd{};
                cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
                cmd.timestamp = wall_ns();
                cmd.symbol = id;
                cmd.size = core::to_code(core::SymbolStatus::HALTED);
                std::optional<AdminServer::Unanswered> unanswered;
                const std::vector<std::int32_t> results =
                    admin_now->run_commands({cmd}, &unanswered);
                const std::int32_t one = results.empty() ? kNotServing : results.front();
                if (unanswered.has_value()) {
                    // Kept for resume-all, which puts a symbol back only if it is HALTED by then.
                    {
                        const std::lock_guard lock{board->mutex};
                        board->before_halt_all.try_emplace(id, was);
                    }
                    std::vector<std::int32_t> not_reached;
                    for (std::size_t later = at + 1; later < halting.size(); ++later) {
                        not_reached.push_back(halting[later].first);
                    }
                    result = result == kSuccess ? kAccepted : result;
                    failed += unanswered_text(id, *unanswered, not_reached);
                    break;
                }
                if (one == kSuccess) {
                    ++halted;
                    const std::lock_guard lock{board->mutex};
                    board->before_halt_all.try_emplace(id, was);
                    before += (before.empty() ? "" : " ") + std::to_string(id) + ":"
                              + std::string{core::name(was)};
                    continue;
                }
                result = result == kSuccess ? one : result;
                failed += "symbol " + std::to_string(id) + ": "
                          + std::string{wire::result_name(one)} + ", not halted\n";
            }
            // Logged: this node's memory of them does not outlive a restart or a failover.
            log_->event("halt_all", {{"halted", halted},
                                     {"failed", static_cast<std::int64_t>(halting.size()) - halted},
                                     {"before", before}});
            std::size_t held = 0;
            {
                const std::lock_guard lock{board->mutex};
                held = board->before_halt_all.size();
            }
            return Answer{result, "halted " + std::to_string(halted) + " of "
                                      + std::to_string(halting.size())
                                      + " symbols trading or in an auction; " + std::to_string(held)
                                      + " for resume-all to put back\n" + failed};
        });
        admin->on(wire::AdminAction::RESUME_ALL, [this, board, unanswered_text,
                                                  admin_now = admin.get()](
                                                     const wire::AdminRequest&, std::string_view) {
            std::map<std::int32_t, core::SymbolStatus> record;
            std::map<std::int32_t, core::SymbolStatus> now;
            {
                const std::lock_guard lock{board->mutex};
                record = board->before_halt_all;
                now = board->status;
            }
            if (record.empty()) {
                return Answer{kField,
                              "no halt-all in force on this node: resume symbols one by one (after "
                              "a restart or a failover, the halt_all line of the old node's "
                              "lifecycle log has the statuses they had)\n"};
            }
            const auto status_command = [](std::int32_t id, core::SymbolStatus to) {
                OrderCommand cmd{};
                cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
                cmd.timestamp = wall_ns();
                cmd.symbol = id;
                cmd.size = core::to_code(to);
                return cmd;
            };
            std::int32_t result = kSuccess;
            std::string lines;
            std::int64_t resumed = 0;
            std::map<std::int32_t, core::SymbolStatus> remaining;
            bool stopped = false;
            for (const auto& [id, was] : record) {
                if (stopped) {
                    remaining.emplace(id, was);
                    continue;
                }
                const auto found = now.find(id);
                if (found == now.end() || found->second != core::SymbolStatus::HALTED) {
                    lines += "symbol " + std::to_string(id) + ": "
                             + std::string{found == now.end() ? std::string_view{"unknown"}
                                                              : core::name(found->second)}
                             + " since halt-all, left as it is\n";
                    continue;
                }
                std::optional<AdminServer::Unanswered> unanswered;
                std::vector<std::int32_t> results =
                    admin_now->run_commands({status_command(id, was)}, &unanswered);
                std::int32_t one = results.empty() ? kNotServing : results.front();
                constexpr auto kInvalidStatus =
                    static_cast<std::int32_t>(CommandResultCode::SYMBOL_MGMT_INVALID_STATUS);
                if (!unanswered.has_value() && one == kInvalidStatus
                    && was == core::SymbolStatus::TRADING) {
                    // A crossed book leaves its auction only by an uncross: back to AUCTION.
                    results = admin_now->run_commands(
                        {status_command(id, core::SymbolStatus::AUCTION)}, &unanswered);
                    one = results.empty() ? kNotServing : results.front();
                    if (one == kSuccess) {
                        lines += "symbol " + std::to_string(id)
                                 + ": its book is crossed, put in AUCTION: uncross it\n";
                    }
                }
                if (unanswered.has_value()) {
                    remaining.emplace(id, was);
                    std::vector<std::int32_t> not_reached;
                    for (auto later = record.upper_bound(id); later != record.end(); ++later) {
                        not_reached.push_back(later->first);
                    }
                    result = result == kSuccess ? kAccepted : result;
                    lines += unanswered_text(id, *unanswered, not_reached);
                    stopped = true;
                    continue;
                }
                if (one == kSuccess) {
                    ++resumed;
                    continue;
                }
                remaining.emplace(id, was);
                result = result == kSuccess ? one : result;
                lines += "symbol " + std::to_string(id) + ": " + std::string{wire::result_name(one)}
                         + ", still halted; resume-all again tries it again\n";
            }
            {
                const std::lock_guard lock{board->mutex};
                board->before_halt_all = remaining;
            }
            log_->event(
                "resume_all",
                {{"resumed", resumed},
                 {"left", static_cast<std::int64_t>(record.size() - remaining.size()) - resumed},
                 {"failed", static_cast<std::int64_t>(remaining.size())}});
            return Answer{result, "resumed " + std::to_string(resumed) + " of "
                                      + std::to_string(record.size()) + " symbols halt-all halted\n"
                                      + lines};
        });
        admin->on(wire::AdminAction::PROBE, [&prober](const wire::AdminRequest&, std::string_view) {
            if (prober == nullptr) {
                return Answer{kNotServing,
                              "no probes here: replication or replication.probe_s is off"};
            }
            const PipelinedExchangeCore::ProbeOutcome outcome = prober->probe_now();
            return Answer{outcome == PipelinedExchangeCore::ProbeOutcome::MATCHED ? kSuccess
                                                                                  : kField,
                          std::string{name_of(outcome)}};
        });
        std::string error;
        if (!admin->start(error)) {
            log_->event("cannot_start", {{"why", error}});
            if (prober != nullptr) {
                prober->stop();
            }
            if (desk != nullptr) {
                desk->stop();
            }
            {
                // Neither outlives this return: the metrics must not read them.
                const std::lock_guard lock{impl_->mutex};
                impl_->prober = nullptr;
                impl_->desk = nullptr;
            }
            core->stop();
            return kExitCannotStart;
        }
        log_->event("admin_listening",
                    {{"socket", config_.journal_dir + "/admin.sock"},
                     {"group", config_.admin_socket_group},
                     {"operators", impl_->operators.has_value()
                                       ? static_cast<std::int64_t>(impl_->operators->size())
                                       : std::int64_t{-1}}});
        const std::lock_guard lock{impl_->mutex};
        impl_->admin = admin.get();
    }
    std::unique_ptr<core::JournalShipper> shipper;
    const Impl::Unseen<core::JournalShipper> shipper_unseen{impl_.get(), &Impl::shipper};
    if (async_endpoint != nullptr) {
        PipelinedExchangeCore* serving_core = core.get();
        core::FileSnapshotStorage* journal = store.get();
        shipper = std::make_unique<core::JournalShipper>(
            core::JournalShipper::Config{
                .key = impl_->key, .epoch = epoch, .fingerprint = core->fingerprint()},
            std::move(async_endpoint), *journal,
            core::JournalShipper::Sources{
                .answered = [serving_core] { return serving_core->answered(); },
                .seed = [journal] { return PipelinedExchangeCore::newest_seed(*journal); },
                .previous = [serving_core]() -> std::optional<core::JournalShipper::PreviousRun> {
                    const auto previous = serving_core->previous_run();
                    if (!previous.has_value()) {
                        return std::nullopt;
                    }
                    return core::JournalShipper::PreviousRun{
                        .epoch = previous->epoch, .last = previous->last, .hash = previous->hash};
                }});
        shipper->start();
        log_->event("replicas_listening", {{"port", static_cast<std::int64_t>(shipper->port())}});
        const std::lock_guard lock{impl_->mutex};
        impl_->shipper = shipper.get();
    }
    if (hooks_.serving) {
        hooks_.serving(*core, epoch);
    }
    ready_.store(true);
    impl_->taking.store(true);
    impl_->tick();
    log_->event("serving", {{"epoch", static_cast<std::int64_t>(epoch)}});
    notify_systemd("READY=1\nSTATUS=serving, epoch " + std::to_string(epoch));
    const int code = serving.run(signals, [this, gate, &clock, &admin, &desk, &prober] {
        impl_->taking.store(false);
        impl_->stopping.store(true);
        impl_->tick_ns.store(0);
        notify_systemd("STOPPING=1\nSTATUS=stopping");
        // The gateway stops taking commands first; what it took is answered as the core drains.
        if (gate != nullptr) {
            gate->stop_taking();
        }
        if (admin != nullptr) {
            admin->stop();
        }
        if (clock != nullptr) {
            clock->stop();
        }
        if (desk != nullptr) {
            desk->stop();
            const std::lock_guard lock{impl_->mutex};
            impl_->desk = nullptr;
        }
        if (prober != nullptr) {
            prober->stop();
            const std::lock_guard lock{impl_->mutex};
            impl_->prober = nullptr;
        }
        if (hooks_.stopping) {
            hooks_.stopping();
        }
    });
    ready_.store(false);
    impl_->taking.store(false);
    impl_->tick_ns.store(0);
    stalled({});
    if (shipper != nullptr) {
        // After the core's stop: the replicas had everything it answered.
        {
            const std::lock_guard lock{impl_->mutex};
            impl_->shipper = nullptr;
        }
        shipper->stop();
    }
    if (lease != nullptr) {
        lease->stop();
    }
    impl_->say({});
    {
        const std::lock_guard lock{impl_->mutex};
        impl_->balance.clear();
    }
    if (code == kTurnStandby
        && !write_node_state(std::filesystem::path{config_.journal_dir} / "node.state",
                             NodeState{.role = "STANDBY", .epoch = epoch})) {
        log_->event("cannot_start", {{"why", "node.state could not be written"}});
        return kExitCannotStart;
    }
    return code;
}

int Node::run_standby(NodeSignals& signals) {
    for (;;) {
        const int code = follow(signals);
        if (code != kFollowAgain) {
            return code;
        }
    }
}

bool Node::seed(const std::vector<std::pair<std::string, std::uint16_t>>& addresses,
                std::uint64_t fingerprint,
                const std::atomic<bool>& stop) {
    notify_systemd("STATUS=seeding from " + config_.standby_of);
    const auto began = Clock::now();
    std::unique_ptr<core::ReplicationLink> link;
    for (const auto& [host, port] : addresses) {
        if ((link = core::tcp_connect(host, port, 200ms)) != nullptr) {
            break;
        }
    }
    if (link == nullptr) {
        return false;
    }
    core::MessageAssembler incoming;
    core::PeerSession session;
    const core::Greeted greeted =
        core::greet_primary(*link, impl_->key, static_cast<std::uint64_t>(config_.epoch),
                            core::kSeedRequest, fingerprint, 2s, incoming, session, &stop);
    if (greeted != core::Greeted::OK) {
        if (greeted == core::Greeted::REFUSED) {
            log_->event("primary_refused", {{"auth_failures", 1}});
        }
        log_->event("seed_refused", {{"why", "the greeting did not hold"}});
        return false;
    }
    // Staged in a folder of its own, made the run's only once whole.
    const std::filesystem::path staging = std::filesystem::path{config_.journal_dir} / "seeding";
    std::error_code error;
    std::filesystem::remove_all(staging, error);
    std::filesystem::create_directories(staging);
    core::SeedTaken taken;
    {
        core::FileSnapshotStorage into{staging, config_.name};
        taken = core::take_seed(
            *link, incoming, session.in, into,
            std::chrono::milliseconds{std::max<std::int64_t>(config_.standby_silence_ms, 10'000)},
            &stop);
    }
    link->close();
    if (!taken.ok) {
        log_->event("seed_failed", {{"why", taken.why}});
        return false;
    }
    const std::filesystem::path run = run_folder(config_, taken.epoch);
    const auto holds_files = [](const std::filesystem::path& folder) {
        // `increment(ec)`: a range-for throws on a listing error; a partial listing is set aside.
        std::error_code listing;
        std::filesystem::recursive_directory_iterator at{folder, listing};
        const std::filesystem::recursive_directory_iterator done;
        for (; !listing && at != done; at.increment(listing)) {
            std::error_code kind;
            if (at->is_regular_file(kind)) {
                return true;
            }
        }
        return static_cast<bool>(listing);
    };
    if (std::filesystem::exists(run) && !holds_files(run)) {
        std::filesystem::remove_all(run, error); // made empty by the store opened on it
    }
    if (std::filesystem::exists(run)) {
        const std::filesystem::path aside =
            run.string() + ".set-aside-" + std::to_string(wall_ms());
        std::filesystem::rename(run, aside);
        log_->event("run_set_aside", {{"folder", aside.string()}});
    }
    if (!core::failpoint::pass("snapshot.install")) {
        log_->event("seed_failed", {{"why", "the seed could not be made the run"}});
        return false;
    }
    std::filesystem::rename(staging, run);
    if (!write_node_state(std::filesystem::path{config_.journal_dir} / "node.state",
                          NodeState{.role = config_.role, .epoch = taken.epoch})) {
        log_->event("seed_failed", {{"why", "node.state could not be written"}});
        return false;
    }
    config_.epoch = static_cast<std::int64_t>(taken.epoch);
    epoch_.store(taken.epoch);
    log_->event("seeded", {{"epoch", static_cast<std::int64_t>(taken.epoch)},
                           {"snapshot", taken.snapshot.id},
                           {"held", taken.snapshot.sequence},
                           {"bodies", static_cast<std::int64_t>(taken.bodies)},
                           {"bytes", static_cast<std::int64_t>(taken.bytes)},
                           {"ms", ms_since(began)}});
    return true;
}

int Node::follow(NodeSignals& signals) {
    const std::vector<std::pair<std::string, std::uint16_t>> addresses =
        addresses_of(config_.standby_of);
    if (addresses.empty()) {
        log_->event("cannot_start", {{"why", "standby.of names no host:port"}});
        return kExitCannotStart;
    }
    notify_systemd("STATUS=restoring");
    const auto epoch = static_cast<std::uint64_t>(config_.epoch);
    auto core = make_core(config_, epoch + 1);
    auto store = make_store(config_, epoch, impl_->archive());
    const auto began = Clock::now();
    if (store->snapshot_ids(core::SnapshotModule::DESCRIPTOR, 0).empty()) {
        store.reset();
        log_->event("seeding", {{"of", config_.standby_of}});
        // A seed of a large state, or a primary not up yet, may outlast TimeoutStartSec.
        const StartExtension extension{impl_->systemd};
        std::chrono::milliseconds wait = 20ms;
        while (!signals.stop.load()) {
            if (seed(addresses, core->fingerprint(), signals.stop)) {
                return kFollowAgain;
            }
            for (auto until = Clock::now() + wait; Clock::now() < until && !signals.stop.load();) {
                std::this_thread::sleep_for(10ms);
            }
            wait = std::min<std::chrono::milliseconds>(wait * 2, 1s);
        }
        log_->event("stopped", {{"held", -1}});
        return kExitStopped;
    }
    follow_replay(*core, impl_->dispatch, impl_->trades);
    const std::optional<std::int64_t> held = core::StandbyReplica::restore(*core, *store, 0);
    if (!held.has_value() || !store->start_journal(0)) {
        log_->event("cannot_start",
                    {{"why", "the standby's folder holds nothing it can start from"}});
        return kExitCannotStart;
    }
    log_->event("restored", {{"held", *held}, {"ms", ms_since(began)}});
    core::StandbyReplica::Config standby_config{
        .ack = ack_named(config_.standby_ack),
        .epoch = epoch,
        .queue_bytes = static_cast<std::size_t>(config_.standby_queue_mb) << 20,
        .snapshot_every = std::chrono::seconds{config_.snapshot_interval_s},
        .keep_snapshots = static_cast<std::size_t>(config_.snapshot_keep),
        .silence = std::chrono::milliseconds{config_.standby_silence_ms},
        .key = impl_->key};
    core::StandbyReplica standby{*core, store.get(), standby_config, *held};
    impl_->say([&standby] { return core::standby_metrics(standby); });
    // Every return below, the halts' included, leaves no render that reads `standby`.
    const Impl::Unsay unsay{impl_.get()};
    // Skew is measured only from the primary's stream, not from what the folder held.
    impl_->clock_skew_known.store(false);
    std::int64_t last_stamp = core->applied_time();
    std::optional<WitnessClient> witness;
    if (!config_.witness_address.empty()) {
        witness.emplace(config_.witness_address, impl_->key);
    }
    std::uint64_t next_epoch = epoch + 1;
    std::size_t next_address = 0;
    bool following = false;
    bool granted = false;
    // The primary handed the role over (a switchover): it knows, and is not told.
    bool handed = false;
    // Never followed a primary: it cannot claim the role, only be promoted by its operator.
    bool followed = false;
    auto lost_at = Clock::now();
    // Claimed after `standby.silence_ms`, link or no link: a stalled or stopped primary's port
    // still takes connections.
    const std::chrono::milliseconds silence{config_.standby_silence_ms};
    std::uint64_t heard_seen = standby.heard();
    auto heard_at = Clock::now();
    auto silent_asked_at = Clock::now() - 1s;
    auto connected_at = Clock::now();
    std::int64_t held_at_connect = -1;
    std::chrono::milliseconds wait{0};
    std::uint64_t auth_failures = 0;
    std::uint64_t mismatched = 0;
    auto counted_at = Clock::now();
    ready_.store(true);
    log_->event("following",
                {{"of", config_.standby_of}, {"epoch", static_cast<std::int64_t>(epoch)}});
    notify_systemd("READY=1\nSTATUS=following " + config_.standby_of);
    core::StallWatch watch;
    while (!signals.promote.load() && !signals.stop.load() && !granted && !handed) {
        impl_->tick();
        if (const std::int64_t stamp = core->applied_time(); stamp != last_stamp) {
            last_stamp = stamp;
            impl_->clock_skew_ns.store(core::wall_clock_reading_ns() - stamp);
            impl_->clock_skew_known.store(true);
        }
        {
            const std::int64_t received = standby.received();
            const std::array<core::StageMark, 2> stages{
                core::StageMark{
                    .name = "standby journal", .position = standby.written(), .target = received},
                core::StageMark{
                    .name = "standby replay", .position = standby.applied(), .target = received}};
            stalled(watch.observe(stages, Clock::now(),
                                  std::chrono::nanoseconds{impl_->stall_ns.load()}));
        }
        if (const std::uint64_t heard = standby.heard(); heard != heard_seen) {
            heard_seen = heard;
            heard_at = Clock::now();
        }
        // Only a standby that heard this primary knows it holds what was answered; asking costs a
        // question, never a role: the witness grants nothing while the primary renews.
        if (witness.has_value() && heard_seen > 0 && silence > 0ms
            && Clock::now() - heard_at >= silence && Clock::now() - silent_asked_at >= 50ms) {
            silent_asked_at = Clock::now();
            const std::optional<WitnessMessage> say =
                witness->ask(Ask::CLAIM, static_cast<std::uint32_t>(config_.node_id), epoch,
                             standby.applied(), 200ms);
            if (say.has_value() && say->kind == 1) {
                next_epoch = say->epoch;
                granted = true;
                log_->event("granted", {{"epoch", static_cast<std::int64_t>(next_epoch)},
                                        {"silent_ms", ms_since(heard_at)},
                                        {"connected", std::int64_t{following ? 1 : 0}}});
                break;
            }
        }
        if (!following) {
            if (wait > 0ms) {
                std::this_thread::sleep_for(wait);
            }
            std::unique_ptr<core::ReplicationLink> link;
            for (std::size_t tries = 0; tries < addresses.size() && link == nullptr; ++tries) {
                const auto& [host, port] = addresses[next_address];
                next_address = (next_address + 1) % addresses.size();
                link = core::tcp_connect(host, port, 200ms);
            }
            if (link != nullptr) {
                standby.start(std::move(link));
                following = true;
                followed = true;
                connected_at = Clock::now();
                held_at_connect = standby.applied();
                log_->event("primary_connected", {{"held", standby.applied()}});
            } else if (witness.has_value() && followed) {
                const std::optional<WitnessMessage> say =
                    witness->ask(Ask::CLAIM, static_cast<std::uint32_t>(config_.node_id), epoch,
                                 standby.applied(), 200ms);
                if (say.has_value() && say->kind == 1) {
                    next_epoch = say->epoch;
                    granted = true;
                    log_->event("granted", {{"epoch", static_cast<std::int64_t>(next_epoch)},
                                            {"after_ms", ms_since(lost_at)}});
                    break;
                }
                std::this_thread::sleep_for(20ms);
            } else {
                std::this_thread::sleep_for(20ms);
            }
            continue;
        }
        if (standby.failed()) {
            log_->event("halted", {{"why", standby.failure()}});
            standby.stop();
            return kExitHalted;
        }
        // A tenth of a second apart: the counters take the standby's queue lock.
        if (Clock::now() - counted_at >= 100ms) {
            counted_at = Clock::now();
            if (const std::uint64_t differ = standby.counters().probes_mismatched;
                differ > mismatched) {
                log_->event("state_differs", {{"probes", static_cast<std::int64_t>(differ)}});
                mismatched = differ;
            }
        }
        if (standby.disconnected()) {
            standby.stop();
            following = false;
            lost_at = Clock::now();
            if (standby.failed()) {
                log_->event("halted", {{"why", standby.failure()}});
                return kExitHalted;
            }
            const core::StandbyReplica::Turn turn = standby.turn();
            if (turn == core::StandbyReplica::Turn::NEXT_RUN) {
                // The primary's run began from exactly this state: begin it here too, settling the
                // last group while the gateway's histories still follow.
                core->settle_replay();
                stop_following_replay(*core, impl_->dispatch);
                impl_->say({});
                ready_.store(false);
                const std::uint64_t next = standby.next_epoch();
                auto next_store = make_store(config_, next, impl_->archive());
                if (!core->begin_run(*next_store, wall_ns()) || !next_store->start_journal(0)) {
                    log_->event("cannot_start", {{"why", "the next run could not begin"}});
                    return kExitCannotStart;
                }
                if (!write_node_state(std::filesystem::path{config_.journal_dir} / "node.state",
                                      NodeState{.role = config_.role, .epoch = next})) {
                    log_->event("cannot_start", {{"why", "node.state could not be written"}});
                    return kExitCannotStart;
                }
                config_.epoch = static_cast<std::int64_t>(next);
                epoch_.store(next);
                log_->event("next_run", {{"epoch", static_cast<std::int64_t>(next)},
                                         {"from", static_cast<std::int64_t>(epoch)},
                                         {"held", standby.applied()}});
                return kFollowAgain;
            }
            if (turn == core::StandbyReplica::Turn::SEED) {
                stop_following_replay(*core, impl_->dispatch);
                impl_->say({});
                ready_.store(false);
                log_->event("seeding",
                            {{"of", config_.standby_of}, {"why", standby.turn_reason()}});
                const std::uint64_t fingerprint = core->fingerprint();
                store.reset(); // stopped, the standby writes nothing more to it
                while (!signals.stop.load()) {
                    if (seed(addresses, fingerprint, signals.stop)) {
                        return kFollowAgain;
                    }
                    std::this_thread::sleep_for(1s);
                }
                log_->event("stopped", {{"held", -1}});
                return kExitStopped;
            }
            if (turn == core::StandbyReplica::Turn::PROMOTE) {
                handed = true;
                log_->event("handed_over", {{"held", standby.applied()}});
                break;
            }
            const bool turned_away =
                standby.applied() == held_at_connect && lost_at - connected_at < 1s;
            wait = turned_away ? std::min<std::chrono::milliseconds>(std::max(wait * 2, 20ms), 1s)
                               : 0ms;
            log_->event("primary_lost", {{"held", standby.applied()}});
            if (const std::uint64_t failures = standby.counters().auth_failures;
                failures > auth_failures) {
                log_->event("primary_refused",
                            {{"auth_failures", static_cast<std::int64_t>(failures)}});
                auth_failures = failures;
            }
        }
        std::this_thread::sleep_for(1ms);
    }
    impl_->tick_ns.store(0);
    stalled({});
    if (signals.stop.load() && !signals.promote.load() && !granted && !handed) {
        impl_->stopping.store(true);
        notify_systemd("STOPPING=1\nSTATUS=stopping");
        standby.stop();
        log_->event("stopped", {{"held", standby.applied()}});
        return kExitStopped;
    }
    if (handed && witness.has_value()) {
        const auto until = Clock::now() + 5s;
        while (!granted && Clock::now() < until && !signals.stop.load()) {
            const std::optional<WitnessMessage> say =
                witness->ask(Ask::CLAIM, static_cast<std::uint32_t>(config_.node_id), epoch,
                             standby.applied(), 200ms);
            if (say.has_value() && say->kind == 1) {
                next_epoch = say->epoch;
                granted = true;
                log_->event("granted", {{"epoch", static_cast<std::int64_t>(next_epoch)},
                                        {"after_ms", ms_since(lost_at)}});
            } else {
                std::this_thread::sleep_for(20ms);
            }
        }
        if (!granted) {
            log_->event("halted", {{"why", "handed the role, and the witness did not grant it"}});
            standby.stop();
            return kExitHalted;
        }
    }

    ready_.store(false);
    notify_systemd("STATUS=promoting");
    const auto promoting = Clock::now();
    standby.stop();
    // The last group is settled while the gateway's histories still follow the replay: the old
    // primary answered it, and a client back from the failover asks this node for it.
    core->settle_replay();
    stop_following_replay(*core, impl_->dispatch);
    impl_->say({});
    const std::int64_t applied = standby.applied();
    if (standby.failed()) {
        log_->event("halted", {{"why", standby.failure()}});
        return kExitHalted;
    }
    if (!handed && config_.role != "REPLICA") {
        // A replica's primaries are behind ports that fence nobody: its operator promotes it.
        const bool told = tell_old_primary(addresses, next_epoch, core->fingerprint(), impl_->key);
        log_->event("old_primary_told",
                    {{"epoch", static_cast<std::int64_t>(next_epoch)}, {"reached", told ? 1 : 0}});
    }
    config_.epoch = static_cast<std::int64_t>(next_epoch);
    epoch_.store(next_epoch);
    // The run it ended at, for the old primary should it come back holding exactly that.
    core->settle_replay();
    core->set_previous_run(epoch, core->replayed());
    // No earlier than the old primary's last stamp from here on, the new run's snapshot 0 first.
    impl_->clock_skew_known.store(false);
    hold_time_from_replay(*core, *log_);
    auto next = make_store(config_, next_epoch, impl_->archive());
    if (!core->begin_run(*next, wall_ns()) || !next->start_journal(0)) {
        log_->event("cannot_start", {{"why", "the new run could not begin"}});
        return kExitCannotStart;
    }
    if (!write_node_state(std::filesystem::path{config_.journal_dir} / "node.state",
                          NodeState{.role = "PRIMARY", .epoch = next_epoch})) {
        log_->event("cannot_start", {{"why", "node.state could not be written"}});
        return kExitCannotStart;
    }
    core->set_storage(*next);
    promoted_.store(true);
    config_.role = "PRIMARY";
    log_->set_role("PRIMARY");
    impl_->set_role("PRIMARY");
    log_->event("promoted", {{"epoch", static_cast<std::int64_t>(next_epoch)},
                             {"applied", applied},
                             {"ms", ms_since(promoting)}});
    if (impl_->dispatch != nullptr) {
        static_cast<void>(reload_sessions());
    }
    return serve(signals, std::move(core), std::move(next), 1, false);
}

} // namespace oeme::app
