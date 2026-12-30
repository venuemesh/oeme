// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/matcher_event.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"

#include <cstddef>
#include <span>

namespace oeme::core {

class EventPoolView {
public:
    EventPoolView(const MatcherEventPool& only) noexcept // NOLINT(google-explicit-constructor)
        : one_{&only} {}

    /// `pools` is indexed by matching shard id and must outlive the view.
    explicit EventPoolView(std::span<MatcherEventPool* const> pools) noexcept : many_{pools} {}

    [[nodiscard]] [[gnu::always_inline]] const MatcherTradeEvent& operator[](
        EventRef ref) const noexcept {
        if (one_ != nullptr) {
            return (*one_)[ref];
        }
        const auto owner = static_cast<std::size_t>(MatcherEventPool::pool_of(ref));
        return (*many_[owner])[ref];
    }

private:
    const MatcherEventPool* one_ = nullptr;
    std::span<MatcherEventPool* const> many_;
};

} // namespace oeme::core
