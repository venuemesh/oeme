// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/platform.hpp"
#include "oeme/core/model/user_profile.hpp"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

namespace oeme::core {

/// Profiles never move: settlement holds one while creating another.
/// Creation-order iteration keeps cores that saw the same commands identical.
class UserProfileStore {
public:
    UserProfileStore() = default;

    UserProfileStore(const UserProfileStore&) = delete;
    UserProfileStore& operator=(const UserProfileStore&) = delete;
    UserProfileStore(UserProfileStore&&) noexcept = default;
    UserProfileStore& operator=(UserProfileStore&&) noexcept = default;
    ~UserProfileStore() = default;

    [[nodiscard]] UserProfile* find(std::int64_t uid) noexcept {
        if (UserProfile* first = in_first_slot(uid)) {
            return first;
        }
        return const_cast<UserProfile*>(locate(uid));
    }
    [[nodiscard]] const UserProfile* find(std::int64_t uid) const noexcept {
        if (const UserProfile* first = in_first_slot(uid)) {
            return first;
        }
        return locate(uid);
    }

    std::pair<UserProfile*, bool> try_emplace(std::int64_t uid) {
        if (UserProfile* first = in_first_slot(uid)) {
            return {first, false};
        }
        return try_emplace_past_first(uid);
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }

    void clear() noexcept;

    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (std::size_t i = 0; i < size_; ++i) {
            const UserProfile& profile = at(i);
            fn(profile.uid(), profile);
        }
    }

    const void* prefetch_slot(std::int64_t uid) const noexcept {
        if (uid == kEmpty || slots_.empty()) {
            return nullptr;
        }
        const Slot* slot = &slots_[start(uid)];
        platform::prefetch_read(slot);
        return slot;
    }
    const UserProfile* prefetch_profile(std::int64_t uid) const noexcept {
        if (uid == kEmpty || slots_.empty()) {
            return nullptr;
        }
        const Slot& slot = slots_[start(uid)];
        if (slot.uid != uid) {
            return nullptr;
        }
        // For writing: a passing risk check moves a hold into the accounts.
        platform::prefetch_write(slot.profile);
        return slot.profile;
    }

    [[nodiscard]] std::size_t index_capacity() const noexcept { return slots_.size(); }

    static constexpr std::size_t kBlockSize = 1024;

private:
    /// Marks an empty slot; a profile with this uid lives beside the table.
    static constexpr std::int64_t kEmpty = std::numeric_limits<std::int64_t>::min();

    struct Slot {
        std::int64_t uid = kEmpty;
        UserProfile* profile = nullptr;
    };
    static_assert(sizeof(Slot) == 16);

    [[nodiscard]] std::size_t start(std::int64_t uid) const noexcept {
        // Fibonacci hashing spreads sequential uids.
        constexpr std::uint64_t kGolden = 0x9E37'79B9'7F4A'7C15ULL;
        return (static_cast<std::uint64_t>(uid) * kGolden) >> shift_;
    }
    [[nodiscard]] UserProfile* in_first_slot(std::int64_t uid) const noexcept {
        if (slots_.empty()) {
            return nullptr;
        }
        const Slot& slot = slots_[start(uid)];
        return slot.uid == uid ? slot.profile : nullptr;
    }
    [[nodiscard]] const UserProfile* locate(std::int64_t uid) const noexcept;
    std::pair<UserProfile*, bool> try_emplace_past_first(std::int64_t uid);
    [[nodiscard]] UserProfile& at(std::size_t i) const noexcept {
        return blocks_[i / kBlockSize][i % kBlockSize];
    }
    UserProfile* create(std::int64_t uid);
    void place(Slot slot) noexcept;
    void grow_index();

    std::vector<Slot> slots_;
    int shift_ = 64;
    std::vector<std::unique_ptr<UserProfile[]>> blocks_;
    std::size_t size_ = 0;
    UserProfile* empty_uid_profile_ = nullptr;
};

} // namespace oeme::core
