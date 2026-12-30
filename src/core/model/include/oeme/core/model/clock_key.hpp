// SPDX-License-Identifier: Apache-2.0

#pragma once

namespace oeme::core {

template <class Core>
class CoreClock;

/// Passkey: only the clock module may send `TIME_TICK`.
class ClockKey {
    template <class Core>
    friend class CoreClock;

    // User-declared, so `ClockKey{}` is not aggregate init outside the clock.
    constexpr ClockKey() noexcept = default;
};

} // namespace oeme::core
