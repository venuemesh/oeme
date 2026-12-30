// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/user_profile_store.hpp"

#include <bit>

namespace oeme::core {

const UserProfile* UserProfileStore::locate(std::int64_t uid) const noexcept {
    if (uid == kEmpty) {
        return empty_uid_profile_;
    }
    if (slots_.empty()) {
        return nullptr;
    }
    const std::size_t mask = slots_.size() - 1;
    for (std::size_t at = start(uid);; at = (at + 1) & mask) {
        const Slot& slot = slots_[at];
        if (slot.uid == uid) {
            return slot.profile;
        }
        if (slot.uid == kEmpty) {
            return nullptr;
        }
    }
}

std::pair<UserProfile*, bool> UserProfileStore::try_emplace_past_first(std::int64_t uid) {
    if (UserProfile* found = find(uid)) {
        return {found, false};
    }
    if (uid == kEmpty) {
        empty_uid_profile_ = create(uid);
        return {empty_uid_profile_, true};
    }

    // Load factor 0.7, counting only what the table holds.
    const std::size_t indexed = size_ - (empty_uid_profile_ != nullptr ? 1U : 0U);
    if ((indexed + 1) * 10 > slots_.size() * 7) {
        grow_index();
    }
    UserProfile* profile = create(uid);
    place(Slot{.uid = uid, .profile = profile});
    return {profile, true};
}

UserProfile* UserProfileStore::create(std::int64_t uid) {
    if (size_ == blocks_.size() * kBlockSize) {
        blocks_.push_back(std::make_unique<UserProfile[]>(kBlockSize));
    }
    UserProfile& profile = at(size_);
    profile = UserProfile{uid};
    ++size_;
    return &profile;
}

void UserProfileStore::place(Slot slot) noexcept {
    const std::size_t mask = slots_.size() - 1;
    std::size_t at = start(slot.uid);
    while (slots_[at].uid != kEmpty) {
        at = (at + 1) & mask;
    }
    slots_[at] = slot;
}

void UserProfileStore::grow_index() {
    std::vector<Slot> old = std::move(slots_);
    slots_.assign(old.empty() ? 16 : old.size() * 2, Slot{});
    shift_ = 64 - std::countr_zero(slots_.size());
    for (const Slot& slot : old) {
        if (slot.uid != kEmpty) {
            place(slot);
        }
    }
}

void UserProfileStore::clear() noexcept {
    slots_.clear();
    slots_.shrink_to_fit();
    shift_ = 64;
    blocks_.clear();
    blocks_.shrink_to_fit();
    size_ = 0;
    empty_uid_profile_ = nullptr;
}

} // namespace oeme::core
