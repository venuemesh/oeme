// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/snapshot_writer.hpp"

#include <algorithm>

namespace oeme::core {

void SnapshotWriter::begin(std::int64_t snapshot_id) {
    const std::lock_guard lock{mutex_};
    snapshot_id_ = snapshot_id;
    parts_.clear();
    descriptor_.reset();
}

std::vector<std::byte> SnapshotWriter::buffer(SnapshotModule module, std::int32_t instance) {
    const std::lock_guard lock{mutex_};
    const auto spare = std::ranges::find_if(spares_, [&](const Spare& one) {
        return one.module == module && one.instance == instance;
    });
    if (spare == spares_.end()) {
        return {};
    }
    std::vector<std::byte> bytes = std::move(spare->bytes);
    spares_.erase(spare);
    bytes.clear();
    return bytes;
}

bool SnapshotWriter::submit(SnapshotPart part) {
    const std::lock_guard lock{mutex_};
    if (snapshot_id_ < 0 || part.snapshot_id != snapshot_id_) {
        return false;
    }
    parts_.push_back(std::move(part));
    return true;
}

bool SnapshotWriter::seal(std::int64_t snapshot_id,
                          std::int64_t sequence,
                          std::int64_t timestamp,
                          std::vector<std::byte> descriptor) {
    const std::lock_guard lock{mutex_};
    if (snapshot_id_ < 0 || snapshot_id != snapshot_id_ || descriptor_.has_value()) {
        return false;
    }
    descriptor_ = SnapshotPart{.snapshot_id = snapshot_id,
                               .sequence = sequence,
                               .timestamp = timestamp,
                               .module = SnapshotModule::DESCRIPTOR,
                               .instance = 0,
                               .body = std::move(descriptor),
                               .capture_nanos = 0};
    return true;
}

SnapshotWriter::Outcome SnapshotWriter::write(SnapshotStorage& to, std::size_t expected) {
    std::vector<SnapshotPart> parts;
    std::optional<SnapshotPart> descriptor;
    {
        // The pipeline passed the pair: any part arriving now is a stray, so close the snapshot.
        const std::lock_guard lock{mutex_};
        parts = std::move(parts_);
        parts_.clear();
        descriptor = std::move(descriptor_);
        descriptor_.reset();
        snapshot_id_ = -1;
    }

    Outcome outcome;
    outcome.parts = parts.size();
    for (const SnapshotPart& part : parts) {
        outcome.capture_nanos = std::max(outcome.capture_nanos, part.capture_nanos);
    }

    const auto began = std::chrono::steady_clock::now();
    bool stored_all = true;
    for (const SnapshotPart& part : parts) {
        if (!to.store(part.snapshot_id, part.sequence, part.timestamp, part.module, part.instance,
                      part.body)) {
            outcome.refused = part.module;
            stored_all = false;
            break;
        }
    }
    // Last: the descriptor is what makes the parts a snapshot.
    if (stored_all && descriptor.has_value() && parts.size() == expected) {
        if (to.store(descriptor->snapshot_id, descriptor->sequence, descriptor->timestamp,
                     SnapshotModule::DESCRIPTOR, 0, descriptor->body)) {
            outcome.whole = true;
        } else {
            outcome.refused = SnapshotModule::DESCRIPTOR;
        }
    }
    outcome.write_nanos =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                       std::chrono::steady_clock::now() - began)
                                       .count());

    const std::lock_guard lock{mutex_};
    for (SnapshotPart& part : parts) {
        part.body.clear();
        spares_.push_back(
            Spare{.module = part.module, .instance = part.instance, .bytes = std::move(part.body)});
    }
    return outcome;
}

void SnapshotWriter::abandon() {
    const std::lock_guard lock{mutex_};
    snapshot_id_ = -1;
    parts_.clear();
    descriptor_.reset();
}

} // namespace oeme::core
