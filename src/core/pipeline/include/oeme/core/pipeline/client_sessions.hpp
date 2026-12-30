// SPDX-License-Identifier: Apache-2.0

#pragma once

// Each table is owned by one stage, so neither needs a lock.

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/enums.hpp"
#include "oeme/core/common/flat_map.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace oeme::core {

class SessionSequences {
public:
    [[nodiscard]] bool admit(std::int32_t session, std::int64_t seq) {
        if (seq < 1) {
            return true;
        }
        std::int64_t* highest = highest_.find(session);
        if (highest == nullptr) {
            highest_.insert_or_assign(std::int64_t{session}, seq);
            return true;
        }
        if (seq <= *highest) {
            return false;
        }
        *highest = seq;
        return true;
    }

    [[nodiscard]] std::int64_t highest(std::int32_t session) const noexcept {
        const std::int64_t* found = highest_.find(session);
        return found != nullptr ? *found : 0;
    }

    [[nodiscard]] std::size_t size() const noexcept { return highest_.size(); }
    void clear() noexcept { highest_.clear(); }

    /// Sorted by session, so that equal tables are equal bytes.
    void write_snapshot(BytesWriter& out) const;
    [[nodiscard]] bool read_snapshot(BytesReader& in);

    [[nodiscard]] StateHash state_hash() const noexcept;

private:
    // Widened: the map's empty key is its type's lowest value, a valid 32-bit session.
    FlatMap<std::int64_t, std::int64_t> highest_;
};

class SessionOutcomes {
public:
    static constexpr std::size_t kWindow = 64;

    void record(std::int32_t session, std::int64_t seq, CommandResultCode code) {
        if (seq < 1) {
            return;
        }
        Window* window = windows_.find(session);
        if (window == nullptr) {
            window = windows_.insert_or_assign(std::int64_t{session}, Window{});
        }
        window->entries[window->next % kWindow] = Entry{.seq = seq, .code = code};
        ++window->next;
    }

    [[nodiscard]] std::optional<CommandResultCode> find(std::int32_t session,
                                                        std::int64_t seq) const noexcept {
        const Window* window = windows_.find(session);
        if (window == nullptr || seq < 1) {
            return std::nullopt;
        }
        for (const Entry& entry : window->entries) {
            if (entry.seq == seq) {
                return entry.code;
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] std::size_t size() const noexcept { return windows_.size(); }
    void clear() noexcept { windows_.clear(); }

    void write_snapshot(BytesWriter& out) const;
    [[nodiscard]] bool read_snapshot(BytesReader& in);

    [[nodiscard]] StateHash state_hash() const noexcept;

private:
    struct Entry {
        std::int64_t seq = 0;
        CommandResultCode code = CommandResultCode::NEW;
    };
    struct Window {
        std::array<Entry, kWindow> entries{};
        std::uint64_t next = 0;
    };
    FlatMap<std::int64_t, Window> windows_;
};

} // namespace oeme::core
