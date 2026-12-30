// SPDX-License-Identifier: Apache-2.0
#pragma once

/// A new epoch is granted only after the lease ran out on the witness's clock; the holder counts
/// only `kLeaseShare` of it, so it stops answering first.

#include "oeme/app/lifecycle_log.hpp"

#include "oeme/core/node/stall_watch.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::app {

inline constexpr std::uint32_t kWitnessAsk = 0x31415457; // "WTA1"
inline constexpr std::uint32_t kWitnessSay = 0x31535457; // "WTS1"
inline constexpr std::uint32_t kWitnessChallenge = 0x31435457; // "WTC1"
inline constexpr std::size_t kWitnessBytes = 32;
inline constexpr double kLeaseShare = 0.75;

/// Keyed: challenge = magic, 4 zero bytes, nonce; question + count u64, nonce, tag; answer + tag.
inline constexpr std::size_t kWitnessChallengeBytes = 8 + core::kPeerNonceBytes;
inline constexpr std::size_t kWitnessProvedAskBytes =
    kWitnessBytes + 8 + core::kPeerNonceBytes + core::kPeerTagBytes;
inline constexpr std::size_t kWitnessProvedSayBytes = kWitnessBytes + core::kPeerTagBytes;

/// CLAIM is heard only at the witness's epoch; a holder's CLAIM at its own epoch gets nothing.
enum class Ask : std::uint32_t { RENEW = 1, CLAIM = 2, QUERY = 3, RELEASE = 4, ADVANCE = 5 };

/// 32 bytes, native order: magic, kind, node, lease_ms (u32 each), epoch (u64), applied (i64).
struct WitnessMessage {
    std::uint32_t magic = 0;
    std::uint32_t kind = 0; ///< an `Ask`; in an answer, 1 granted, 0 not
    std::uint32_t node = 0; ///< who asks; in an answer, who holds the role
    std::uint32_t lease_ms = 0;
    std::uint64_t epoch = 0; ///< the epoch asked for; in an answer, the witness's
    /// Claim: what it holds. Renew: 1 if alone or the standby lags. Release: 1 if it is not whole.
    std::int64_t applied = 0;
};

void encode_witness(const WitnessMessage& m, std::byte* out) noexcept;
[[nodiscard]] WitnessMessage decode_witness(const std::byte* in) noexcept;

[[nodiscard]] core::Sha256::Digest witness_tag(const core::PeerKey& key,
                                               bool answer,
                                               const core::PeerNonce& challenge,
                                               std::uint64_t count,
                                               const core::PeerNonce& nonce,
                                               std::span<const std::byte> message) noexcept;

/// Synced before any answer that changes it: a restarted witness never grants an epoch twice.
struct WitnessState {
    std::uint64_t epoch = 1;
    std::uint32_t holder = 1;
    /// 0 while the holder answers alone: nobody else is granted the role.
    std::uint32_t standby_whole = 1;
};

/// The state file: magic, version, epoch, holder, standby_whole, CRC-32 of what comes before.
inline constexpr std::uint32_t kWitnessFileMagic = 0x46535457; // "WTSF"
inline constexpr std::uint32_t kWitnessFileVersion = 1;
inline constexpr std::size_t kWitnessFileBytes = 28;
struct WitnessFile {
    bool found = false;
    std::optional<WitnessState> state;
    std::uint32_t version = 0;
};
[[nodiscard]] WitnessFile read_witness(const std::string& path);
/// Writes beside `path` and renames over it, syncing the file and the folder.
[[nodiscard]] bool save_witness(const std::string& path, const WitnessState& state);
[[nodiscard]] std::optional<WitnessState> load_witness(const std::string& path);

[[nodiscard]] std::optional<std::pair<std::string, std::uint16_t>> host_port(
    const std::string& text);

struct WitnessLimits {
    std::chrono::milliseconds idle_timeout{60'000};
    std::size_t per_address = 16;
};

class WitnessServer {
public:
    WitnessServer(std::string state_file,
                  const std::string& address,
                  std::uint16_t port,
                  std::chrono::milliseconds lease,
                  std::uint64_t epoch,
                  std::uint32_t holder,
                  LifecycleLog& log,
                  core::PeerKey key = {},
                  WitnessLimits limits = {});

    void run(const std::atomic<bool>& stop);

    [[nodiscard]] WitnessState state() const;
    [[nodiscard]] std::uint16_t port() const noexcept { return endpoint_->port(); }
    [[nodiscard]] std::uint64_t refused() const noexcept { return refused_.load(); }
    [[nodiscard]] std::uint64_t connections_refused() const noexcept {
        return connections_refused_.load();
    }
    [[nodiscard]] std::uint64_t idle_closed() const noexcept { return idle_closed_.load(); }

private:
    /// `run`'s own, under the lock: the only writer, so its own reads take none.
    void set_state(const WitnessState& next);

    std::string path_;
    std::chrono::milliseconds lease_;
    LifecycleLog* log_;
    mutable std::mutex state_mutex_;
    WitnessState state_;
    core::PeerKey key_;
    WitnessLimits limits_;
    std::unique_ptr<core::TcpEndpoint> endpoint_;
    std::atomic<std::uint64_t> refused_{0};
    std::atomic<std::uint64_t> connections_refused_{0};
    std::atomic<std::uint64_t> idle_closed_{0};
};

/// Kept open between questions; send and receive are split so several witnesses are asked at once.
class WitnessLink {
public:
    WitnessLink(std::pair<std::string, std::uint16_t> where,
                core::PeerKey key,
                std::chrono::milliseconds reconnect_after);

    [[nodiscard]] bool send(const WitnessMessage& question,
                            std::chrono::steady_clock::time_point deadline);
    /// A timeout or bad tag drops the link, so a late answer is never misread.
    [[nodiscard]] std::optional<WitnessMessage> receive(
        std::chrono::steady_clock::time_point deadline);

private:
    bool receive_all(std::span<std::byte> into, std::chrono::steady_clock::time_point deadline);
    void drop() noexcept;

    std::pair<std::string, std::uint16_t> where_;
    core::PeerKey key_;
    std::chrono::milliseconds reconnect_after_;
    std::chrono::steady_clock::time_point retry_at_{};
    std::unique_ptr<core::ReplicationLink> link_;
    core::PeerNonce challenge_{};
    std::uint64_t count_ = 0;
    core::PeerNonce nonce_{};
    bool asked_ = false;
};

/// A grant, or a newer epoch, counts only when a majority agree.
class WitnessClient {
public:
    explicit WitnessClient(const std::string& where, core::PeerKey key = {});

    [[nodiscard]] std::optional<WitnessMessage> ask(Ask kind,
                                                    std::uint32_t node,
                                                    std::uint64_t epoch,
                                                    std::int64_t applied,
                                                    std::chrono::milliseconds wait);
    [[nodiscard]] std::size_t witnesses() const noexcept { return links_.size(); }

private:
    std::vector<WitnessLink> links_;
};

[[nodiscard]] std::optional<WitnessMessage> combine_witnesses(
    Ask kind,
    std::uint32_t node,
    std::span<const WitnessMessage> answers,
    std::size_t count);

/// Idle is progress: stages idle or waiting on the standby are not held against the primary.
class ProgressWatch {
public:
    using Clock = std::chrono::steady_clock;

    explicit ProgressWatch(std::chrono::nanoseconds bound) : bound_{bound} {}

    [[nodiscard]] std::string observe(std::span<const core::StageMark> stages,
                                      std::optional<std::uint64_t> rounds,
                                      Clock::time_point at);

private:
    std::chrono::nanoseconds bound_;
    core::StallWatch stages_;
    std::optional<std::uint64_t> rounds_seen_;
    Clock::time_point rounds_since_{};
};

/// A primary not progressing renews nothing and withdraws `progress_until` at once, so the standby
/// claims; it still queries the witness, so a newer epoch fences it.
class LeaseKeeper {
public:
    LeaseKeeper(core::PipelinedExchangeCore& core,
                const std::string& witness,
                std::uint32_t node,
                std::uint64_t epoch,
                LifecycleLog& log,
                core::PeerKey key = {},
                std::chrono::milliseconds progress = {});
    ~LeaseKeeper();
    LeaseKeeper(const LeaseKeeper&) = delete;
    LeaseKeeper& operator=(const LeaseKeeper&) = delete;

    [[nodiscard]] std::atomic<std::int64_t>& until() noexcept { return until_; }
    /// Steady ns; a stalled keeper lets it lapse one bound after its last round; 0 once withdrawn.
    [[nodiscard]] std::atomic<std::int64_t>& progress_until() noexcept { return progress_until_; }
    [[nodiscard]] bool progressing() const noexcept { return progressing_.load(); }
    [[nodiscard]] std::uint64_t progress_lost() const noexcept { return progress_lost_.load(); }
    [[nodiscard]] std::string metrics_text() const;

    [[nodiscard]] bool start(std::chrono::milliseconds wait);
    void stop();
    /// Releases even when the standby is not whole, but then no claim is granted and it is false.
    [[nodiscard]] bool release(std::chrono::milliseconds wait);
    [[nodiscard]] bool fenced() const noexcept { return fenced_.load(); }

private:
    [[nodiscard]] bool standby_whole() const noexcept;
    bool renew();
    void hear_epoch();
    bool progressed(std::chrono::steady_clock::time_point now);
    void run();

    core::PipelinedExchangeCore* core_;
    WitnessClient client_;
    std::uint32_t node_;
    std::uint64_t epoch_;
    LifecycleLog* log_;
    std::chrono::milliseconds progress_;
    ProgressWatch watch_; ///< the keeper thread's own
    std::uint32_t lease_ms_ = 100;
    std::atomic<std::int64_t> until_{0};
    std::atomic<std::int64_t> progress_until_{std::numeric_limits<std::int64_t>::max()};
    std::atomic<bool> progressing_{true};
    std::atomic<std::uint64_t> progress_lost_{0};
    std::atomic<bool> stop_{false};
    std::atomic<bool> fenced_{false};
    std::thread thread_;
};

} // namespace oeme::app
