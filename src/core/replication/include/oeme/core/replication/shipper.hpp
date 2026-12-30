// SPDX-License-Identifier: Apache-2.0

#pragma once

// A replica gets only answered frames, so it never holds a command the standby may lack.

#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/seed.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

namespace oeme::core {

class SnapshotStorage;

class JournalShipper {
public:
    struct PreviousRun {
        std::uint64_t epoch = 0;
        std::int64_t last = -1;
        std::vector<std::byte> hash;
    };
    struct Config {
        PeerKey key{};
        std::uint64_t epoch = 1;
        std::uint64_t fingerprint = 0;
        std::chrono::milliseconds heartbeat_every{100};
        std::size_t max_replicas = 4;
    };
    struct Sources {
        std::function<std::int64_t()> answered{};
        std::function<std::optional<SeedSnapshot>()> seed{};
        std::function<std::optional<PreviousRun>()> previous{};
    };
    struct Counters {
        std::uint64_t connections = 0;
        std::uint64_t connected = 0;
        std::uint64_t frames = 0;
        std::uint64_t bytes = 0;
        std::uint64_t seeds = 0;
        std::uint64_t next_runs = 0;
        std::uint64_t seeds_needed = 0;
        std::uint64_t refused = 0;
        std::int64_t behind = -1;
    };

    JournalShipper(Config config,
                   std::unique_ptr<TcpEndpoint> endpoint,
                   SnapshotStorage& journal,
                   Sources sources);
    ~JournalShipper();
    JournalShipper(const JournalShipper&) = delete;
    JournalShipper& operator=(const JournalShipper&) = delete;

    void start();
    void stop();
    [[nodiscard]] Counters counters() const;
    [[nodiscard]] std::uint16_t port() const noexcept;

private:
    struct Replica {
        std::unique_ptr<ReplicationLink> link;
        std::thread thread;
        std::atomic<bool> done{false};
        std::atomic<std::int64_t> sent{-1};
        std::atomic<bool> following{false};
    };
    void accept_run();
    void serve(Replica& replica);
    void follow(Replica& replica, MessageSeal& seal, std::int64_t held);
    bool send(ReplicationLink& link,
              MessageSeal& seal,
              ReplicationMessage type,
              std::int64_t sequence,
              std::span<const std::byte> payload,
              std::vector<std::byte>& scratch);
    void reap(bool all);

    Config config_;
    std::unique_ptr<TcpEndpoint> endpoint_;
    SnapshotStorage* journal_;
    Sources sources_;
    std::atomic<bool> stop_{false};
    std::thread acceptor_;
    mutable std::mutex mutex_;
    std::vector<std::unique_ptr<Replica>> replicas_;
    std::atomic<std::uint64_t> connections_{0};
    std::atomic<std::uint64_t> frames_{0};
    std::atomic<std::uint64_t> bytes_{0};
    std::atomic<std::uint64_t> seeds_{0};
    std::atomic<std::uint64_t> next_runs_{0};
    std::atomic<std::uint64_t> seeds_needed_{0};
    std::atomic<std::uint64_t> refused_{0};
};

} // namespace oeme::core
