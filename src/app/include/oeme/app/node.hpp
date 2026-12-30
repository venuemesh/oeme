// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/app/lifecycle_log.hpp"

#include "oeme/config/node_config.hpp"
#include "oeme/config/reference.hpp"

#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::core {
class FileSnapshotStorage;
} // namespace oeme::core

namespace oeme::app {

struct NodeSignals {
    std::atomic<bool> stop{false};
    std::atomic<bool> promote{false};
};

struct NodeHooks {
    /// On the results stage's thread, after the reference data.
    std::function<void(const core::OrderCommand&, const core::EventPoolView&)> results;
    std::function<void(core::PipelinedExchangeCore&, std::uint64_t epoch)> serving;
    std::function<void()> stopping;
};

inline constexpr int kExitStopped = 0;
inline constexpr int kExitCannotStart = 1;
/// Fenced, or a standby that cannot go on: a supervisor must leave it down.
inline constexpr int kExitHalted = 2;
inline constexpr int kExitFailed = 3;
/// Never an exit code: the primary goes on as a standby.
inline constexpr int kTurnStandby = -1;

[[nodiscard]] int exit_code_for(const core::StageFailure& failure);

/// A promotion's role and epoch, which win over the configuration's at the next start.
struct NodeState {
    std::string role;
    std::uint64_t epoch = 0;
};
/// Unreadable refuses the start: taken for absent, an older configured epoch would win.
struct NodeStateFile {
    std::optional<NodeState> state;
    std::string error;
};
[[nodiscard]] NodeStateFile read_node_state_file(const std::filesystem::path& file);
[[nodiscard]] std::optional<NodeState> read_node_state(const std::filesystem::path& file);
[[nodiscard]] bool write_node_state(const std::filesystem::path& file, const NodeState& state);

struct FirstStart {
    bool first = false;
    std::string error;
};
[[nodiscard]] FirstStart first_start(config::NodeConfig config);

/// Synced before a first start's snapshot 0, removed once the reference is answered: a recovery
/// that finds it refuses, since the run may hold part of the reference.
inline constexpr std::string_view kReferencePending = "reference.pending";

/// Ticks while the snapshot's files grow, so only a stuck write fails `/livez` after `stall_s`.
class WriteProgress {
public:
    WriteProgress(std::filesystem::path folder, std::int64_t snapshot, std::function<void()> tick);
    WriteProgress(const WriteProgress&) = delete;
    WriteProgress& operator=(const WriteProgress&) = delete;
    ~WriteProgress();

    static constexpr std::chrono::milliseconds kLook{500};

private:
    void loop();
    [[nodiscard]] std::uint64_t bytes() const;

    std::filesystem::path folder_;
    std::string snapshot_; // its number, as its files name it
    std::function<void()> tick_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool done_ = false; ///< under mutex_
    std::thread thread_;
};

[[nodiscard]] std::vector<core::OrderCommand> reference_commands(const config::ReferenceData& data,
                                                                 std::int64_t timestamp);

[[nodiscard]] std::vector<std::string> reference_errors(const config::NodeConfig& config,
                                                        const config::ReferenceData& data);

struct KnownSymbol {
    core::CoreSymbolSpecification spec;
    bool delisted = false;
    std::int64_t halt_bps = 0;
    std::int64_t halt_auction_s = 0;
    std::int64_t halt_reference_s = 0;
};

struct ReferenceChange {
    config::ReferenceData added;
    std::vector<std::string> refused;
    std::vector<std::int32_t> delisted;
    std::vector<std::int32_t> halts;
    std::vector<std::int32_t> missing;
    std::vector<core::OrderCommand> commands;
};

[[nodiscard]] std::vector<std::string> spec_differences(const core::CoreSymbolSpecification& was,
                                                        const core::CoreSymbolSpecification& to);

/// Only symbols are compared; statuses (but DELISTED) and shards belong to admin actions.
[[nodiscard]] ReferenceChange reference_change(const std::map<std::int32_t, KnownSymbol>& known,
                                               const config::ReferenceData& file,
                                               std::int64_t timestamp);

struct JournalDamageFound {
    /// Nothing damaged: every partition reads to its end or to a torn tail.
    bool none = true;
    /// No base outside the chain can follow it, so the cut takes only what follows the damage.
    bool at_tail = false;
    std::int64_t base = 0;
    std::int32_t partition = 0;
    std::size_t offset = 0;
    std::size_t size = 0;
    std::int64_t last_kept = -1;
    std::string error;
};
[[nodiscard]] JournalDamageFound find_journal_damage(core::PipelinedExchangeCore& core,
                                                     core::SnapshotStorage& store,
                                                     std::int64_t snapshot);

/// journal.dir/run-<epoch>.
[[nodiscard]] std::filesystem::path run_folder(const config::NodeConfig& config,
                                               std::uint64_t epoch);

struct FolderState {
    std::string role;
    std::uint64_t epoch = 0;
    std::int64_t sequence = -1;
    core::StateHash hash = 0;
    std::string error;
};
[[nodiscard]] FolderState folder_state(config::NodeConfig config);

class Node {
public:
    Node(config::NodeConfig config,
         config::ReferenceData reference,
         LifecycleLog& log,
         NodeHooks hooks = {});
    ~Node();
    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;

    int run(NodeSignals& signals);

    /// This start only; damage anywhere but the newest base's last partition still refuses.
    void truncate_damaged_tail() noexcept { truncate_tail_ = true; }

    [[nodiscard]] bool ready() const noexcept { return ready_.load(); }
    [[nodiscard]] std::uint64_t epoch() const noexcept { return epoch_.load(); }
    [[nodiscard]] std::string role() const;
    [[nodiscard]] std::string liveness() const;
    [[nodiscard]] bool taking() const noexcept;
    [[nodiscard]] std::uint16_t gateway_port() const noexcept { return gateway_port_.load(); }
    [[nodiscard]] std::uint16_t feed_port() const noexcept { return feed_port_.load(); }
    std::pair<std::int32_t, std::string> reload_sessions(
        std::chrono::milliseconds gateway_wait = std::chrono::seconds{5});

private:
    struct Impl;
    int run_primary(NodeSignals& signals);
    int run_standby(NodeSignals& signals);
    int follow(NodeSignals& signals);
    bool seed(const std::vector<std::pair<std::string, std::uint16_t>>& addresses,
              std::uint64_t fingerprint,
              const std::atomic<bool>& stop);
    std::optional<int> restart_run(NodeSignals& signals,
                                   core::PipelinedExchangeCore& core,
                                   std::unique_ptr<core::FileSnapshotStorage>& store);
    int rejoin(std::string_view why);
    int run_witness(NodeSignals& signals);
    int serve(NodeSignals& signals,
              std::unique_ptr<core::PipelinedExchangeCore> core,
              std::unique_ptr<core::FileSnapshotStorage> store,
              std::int64_t next_snapshot,
              bool apply_reference);
    void stalled(const std::string& stage);
    void notify_systemd(std::string_view state);

    config::NodeConfig config_;
    config::ReferenceData reference_;
    LifecycleLog* log_;
    NodeHooks hooks_;
    std::atomic<bool> ready_{false};
    std::atomic<std::uint64_t> epoch_{0};
    std::atomic<bool> promoted_{false};
    std::atomic<std::uint16_t> gateway_port_{0};
    std::atomic<std::uint16_t> feed_port_{0};
    bool truncate_tail_ = false;
    std::unique_ptr<Impl> impl_;
};

} // namespace oeme::app
