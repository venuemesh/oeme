// SPDX-License-Identifier: Apache-2.0

#pragma once

// Seeding sends snapshot bodies, not files: a file's name carries the node's exchange name.

#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

namespace oeme::core {

class SnapshotStorage;

struct SeedSnapshot {
    std::int64_t id = 0;
    std::int64_t sequence = -1;
    std::int64_t timestamp = 0;
};

struct SeedSent {
    bool ok = false;
    std::size_t bodies = 0;
    std::uint64_t bytes = 0;
};

[[nodiscard]] SeedSent send_seed(ReplicationLink& link,
                                 MessageSeal& seal,
                                 SnapshotStorage& store,
                                 const SeedSnapshot& snapshot,
                                 std::uint64_t epoch,
                                 const std::atomic<bool>* stop = nullptr);

struct SeedTaken {
    bool ok = false;
    std::uint64_t epoch = 0;
    SeedSnapshot snapshot;
    std::size_t bodies = 0;
    std::uint64_t bytes = 0;
    std::string why;
};

/// The descriptor is stored last, so a broken seed never looks whole.
[[nodiscard]] SeedTaken take_seed(ReplicationLink& link,
                                  MessageAssembler& incoming,
                                  MessageSeal& in,
                                  SnapshotStorage& into,
                                  std::chrono::milliseconds silence,
                                  const std::atomic<bool>* stop = nullptr);

} // namespace oeme::core
