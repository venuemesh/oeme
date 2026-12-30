// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace oeme::core {

struct SnapshotPart {
    std::int64_t snapshot_id = 0;
    std::int64_t sequence = 0;
    std::int64_t timestamp = 0;
    SnapshotModule module = SnapshotModule::RISK_ENGINE;
    std::int32_t instance = 0;
    std::vector<std::byte> body;
    std::uint64_t capture_nanos = 0;
};

/// Stages serialise into memory; the requesting thread stores the parts later, descriptor last,
/// so the pipeline never waits for the disk. Thread-safe, one snapshot at a time.
class SnapshotWriter {
public:
    /// Call before the persist pair is published.
    void begin(std::int64_t snapshot_id);

    template <typename Serialise>
    [[nodiscard]] bool capture(std::int64_t snapshot_id,
                               std::int64_t sequence,
                               std::int64_t timestamp,
                               SnapshotModule module,
                               std::int32_t instance,
                               Serialise&& serialise) {
        const auto began = std::chrono::steady_clock::now();
        BytesWriter body{buffer(module, instance)};
        serialise(body);
        const auto took = std::chrono::steady_clock::now() - began;
        return submit(
            SnapshotPart{.snapshot_id = snapshot_id,
                         .sequence = sequence,
                         .timestamp = timestamp,
                         .module = module,
                         .instance = instance,
                         .body = body.take(),
                         .capture_nanos = static_cast<std::uint64_t>(
                             std::chrono::duration_cast<std::chrono::nanoseconds>(took).count())});
    }

    [[nodiscard]] bool submit(SnapshotPart part);

    [[nodiscard]] bool seal(std::int64_t snapshot_id,
                            std::int64_t sequence,
                            std::int64_t timestamp,
                            std::vector<std::byte> descriptor);

    struct Outcome {
        bool whole = false;
        std::optional<SnapshotModule> refused;
        std::size_t parts = 0;
        std::uint64_t capture_nanos = 0;
        std::uint64_t write_nanos = 0;
    };

    /// Call after the pipeline passed the persist pair. The descriptor is stored only if sealed
    /// and all `expected` parts were stored; orphan parts are never loaded and age out.
    [[nodiscard]] Outcome write(SnapshotStorage& to, std::size_t expected);

    void abandon();

private:
    [[nodiscard]] std::vector<std::byte> buffer(SnapshotModule module, std::int32_t instance);

    struct Spare {
        SnapshotModule module = SnapshotModule::RISK_ENGINE;
        std::int32_t instance = 0;
        std::vector<std::byte> bytes;
    };

    std::mutex mutex_;
    std::int64_t snapshot_id_ = -1;
    std::vector<SnapshotPart> parts_;
    std::optional<SnapshotPart> descriptor_;
    /// Kept between snapshots so a capture neither allocates nor faults pages on a stage's thread.
    std::vector<Spare> spares_;
};

} // namespace oeme::core
