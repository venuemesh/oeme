// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/client_sessions.hpp"

#include "oeme/core/persistence/snapshot.hpp"

#include <algorithm>
#include <vector>

namespace oeme::core {

namespace {

constexpr std::int32_t kSequencesInstance = 0;
constexpr std::int32_t kOutcomesInstance = 1;

bool read_header(BytesReader& in, std::int32_t instance) {
    SnapshotHeader header;
    if (!oeme::core::read_snapshot(in, header)) {
        return false;
    }
    return header.module == SnapshotModule::SESSIONS && header.shard_id == instance
           && header.shard_mask == 0;
}

} // namespace

void SessionSequences::write_snapshot(BytesWriter& out) const {
    oeme::core::write_snapshot(out, SnapshotHeader{.module = SnapshotModule::SESSIONS,
                                                   .shard_id = kSequencesInstance,
                                                   .shard_mask = 0});
    std::vector<std::pair<std::int32_t, std::int64_t>> entries;
    entries.reserve(highest_.size());
    highest_.for_each([&entries](std::int64_t session, std::int64_t highest) {
        entries.emplace_back(static_cast<std::int32_t>(session), highest);
    });
    std::sort(entries.begin(), entries.end());
    out.write_i32(static_cast<std::int32_t>(entries.size()));
    for (const auto& [session, highest] : entries) {
        out.write_i32(session);
        out.write_i64(highest);
    }
}

bool SessionSequences::read_snapshot(BytesReader& in) {
    if (!read_header(in, kSequencesInstance)) {
        return false;
    }
    const std::optional<std::int32_t> count = in.read_i32();
    // Twelve bytes an entry: a count the rest of the file cannot hold is damage.
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 12U > in.remaining()) {
        return false;
    }
    highest_.clear();
    for (std::int32_t i = 0; i < *count; ++i) {
        const std::optional<std::int32_t> session = in.read_i32();
        const std::optional<std::int64_t> highest = in.read_i64();
        if (!session.has_value() || !highest.has_value() || *highest < 1) {
            return false;
        }
        highest_.insert_or_assign(std::int64_t{*session}, *highest);
    }
    return true;
}

StateHash SessionSequences::state_hash() const noexcept {
    UnorderedHash all;
    highest_.for_each([&all](std::int64_t session, std::int64_t highest) {
        all.entry(session, hash_word(highest));
    });
    return all.finish();
}

void SessionOutcomes::write_snapshot(BytesWriter& out) const {
    oeme::core::write_snapshot(out, SnapshotHeader{.module = SnapshotModule::SESSIONS,
                                                   .shard_id = kOutcomesInstance,
                                                   .shard_mask = 0});
    std::vector<std::pair<std::int32_t, const Window*>> sessions;
    sessions.reserve(windows_.size());
    windows_.for_each([&sessions](std::int64_t session, const Window& window) {
        sessions.emplace_back(static_cast<std::int32_t>(session), &window);
    });
    std::sort(sessions.begin(), sessions.end());
    out.write_i32(static_cast<std::int32_t>(sessions.size()));
    for (const auto& [session, window] : sessions) {
        out.write_i32(session);
        // Oldest first, so that reading them back in order rebuilds the same ring.
        const std::uint64_t first = window->next > kWindow ? window->next - kWindow : 0;
        out.write_i32(static_cast<std::int32_t>(window->next - first));
        for (std::uint64_t at = first; at < window->next; ++at) {
            const Entry& entry = window->entries[at % kWindow];
            out.write_i64(entry.seq);
            out.write_i32(to_code(entry.code));
        }
    }
}

bool SessionOutcomes::read_snapshot(BytesReader& in) {
    if (!read_header(in, kOutcomesInstance)) {
        return false;
    }
    const std::optional<std::int32_t> count = in.read_i32();
    if (!count.has_value() || *count < 0
        || static_cast<std::size_t>(*count) * 8U > in.remaining()) {
        return false;
    }
    windows_.clear();
    for (std::int32_t i = 0; i < *count; ++i) {
        const std::optional<std::int32_t> session = in.read_i32();
        const std::optional<std::int32_t> entries = in.read_i32();
        if (!session.has_value() || !entries.has_value() || *entries < 0
            || static_cast<std::size_t>(*entries) > kWindow
            || static_cast<std::size_t>(*entries) * 12U > in.remaining()) {
            return false;
        }
        for (std::int32_t e = 0; e < *entries; ++e) {
            const std::optional<std::int64_t> seq = in.read_i64();
            const std::optional<std::int32_t> code = in.read_i32();
            if (!seq.has_value() || !code.has_value() || *seq < 1) {
                return false;
            }
            const std::optional<CommandResultCode> known = from_code<CommandResultCode>(*code);
            if (!known.has_value()) {
                return false;
            }
            record(*session, *seq, *known);
        }
    }
    return true;
}

StateHash SessionOutcomes::state_hash() const noexcept {
    UnorderedHash all;
    windows_.for_each([&all](std::int64_t session, const Window& window) {
        // Only what a lookup can find: two windows that answer alike are the same state.
        OrderedHash recent;
        const std::uint64_t first = window.next > kWindow ? window.next - kWindow : 0;
        for (std::uint64_t at = first; at < window.next; ++at) {
            const Entry& entry = window.entries[at % kWindow];
            recent.field(entry.seq).field(entry.code);
        }
        all.entry(session, recent.finish());
    });
    return all.finish();
}

} // namespace oeme::core
