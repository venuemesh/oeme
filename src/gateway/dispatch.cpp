// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/dispatch.hpp"

#include <cstddef>
#include <cstring>
#include <filesystem>
#include <fstream>

namespace oeme::gateway {

namespace {

std::int64_t account_at(const Answer& answer, std::size_t offset) noexcept {
    std::int64_t account = 0;
    std::memcpy(&account, answer.frame.data() + sizeof(wire::Header) + offset, sizeof(account));
    return account;
}

std::vector<std::uint32_t> ids_where(const std::vector<SessionConfig>& sessions, bool drop_copy) {
    std::vector<std::uint32_t> ids;
    for (const SessionConfig& session : sessions) {
        if (!drop_copy || session.drop_copy()) {
            ids.push_back(session.id);
        }
    }
    return ids;
}

} // namespace

std::int64_t account_of(const Answer& answer) noexcept {
    switch (static_cast<wire::Type>(wire::header_of(answer.frame.data()).type)) {
    case wire::Type::ACK:
        return account_at(answer, offsetof(wire::Ack, account));
    case wire::Type::FILL:
        return account_at(answer, offsetof(wire::Fill, account));
    case wire::Type::ORDER_DONE:
        return account_at(answer, offsetof(wire::OrderDone, account));
    case wire::Type::TRIGGERED:
        return account_at(answer, offsetof(wire::Triggered, account));
    case wire::Type::FUNDS_MOVEMENT:
        return account_at(answer, offsetof(wire::FundsMovement, account));
    default:
        return 0;
    }
}

void FeeTable::set(const core::CoreSymbolSpecification& spec) {
    fees_[spec.symbol_id] = SymbolFees{.currency = spec.quote_currency,
                                       .taker = spec.taker_fee,
                                       .maker = spec.maker_fee,
                                       .spot = spec.is_spot(),
                                       .bps = spec.fees_in_bps(),
                                       .quote_scale_k = spec.quote_scale_k};
}

History::History(std::size_t per_session, std::size_t per_drop_copy)
    : per_session_{per_session}, per_drop_copy_{per_drop_copy} {}

void History::record(const Answer& answer, std::int64_t time, bool drop_copy) {
    const std::size_t size = drop_copy ? per_drop_copy_ : per_session_;
    if (size == 0) {
        return;
    }
    Ring& ring = rings_[answer.session];
    if (ring.answers.empty()) {
        ring.answers.resize(size);
        ring.times.resize(size);
        ring.drop_copy = drop_copy;
    }
    const std::size_t at = ring.next % ring.answers.size();
    ring.answers[at] = answer;
    ring.times[at] = time;
    if (ring.next < ring.answers.size()) {
        ++held_;
    }
    ++ring.next;
}

namespace {

constexpr std::array<char, 8> kHistoryMagic{'E', 'X', 'H', 'I', 'S', 'T', '0', '1'};

template <class T>
void put(std::ofstream& out, const T& value) {
    out.write(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <class T>
bool get(std::ifstream& in, T& value) {
    return static_cast<bool>(in.read(reinterpret_cast<char*>(&value), sizeof(value)));
}

} // namespace

bool History::save(const std::string& path, std::uint64_t epoch, std::int64_t snapshot) const {
    const std::string partial = path + ".partial";
    {
        std::ofstream out{partial, std::ios::binary | std::ios::trunc};
        out.write(kHistoryMagic.data(), kHistoryMagic.size());
        put(out, epoch);
        put(out, snapshot);
        put(out, static_cast<std::uint32_t>(rings_.size()));
        for (const auto& [session, ring] : rings_) {
            const std::size_t size = ring.answers.size();
            const std::uint64_t first = ring.next > size ? ring.next - size : 0;
            put(out, session);
            put(out, static_cast<std::uint8_t>(ring.drop_copy ? 1 : 0));
            put(out, ring.next - first);
            for (std::uint64_t i = first; i < ring.next; ++i) {
                const std::size_t at = i % size;
                const Answer& answer = ring.answers[at];
                put(out, ring.times[at]);
                put(out, answer.length);
                out.write(reinterpret_cast<const char*>(answer.frame.data()), answer.length);
            }
        }
        out.flush();
        if (!out) {
            return false;
        }
    }
    std::error_code error;
    std::filesystem::rename(partial, path, error);
    return !error;
}

bool History::load(const std::string& path, std::uint64_t epoch, std::int64_t snapshot) {
    std::ifstream in{path, std::ios::binary};
    if (!in) {
        return false;
    }
    std::array<char, 8> magic{};
    std::uint64_t file_epoch = 0;
    std::int64_t file_snapshot = 0;
    std::uint32_t rings = 0;
    if (!in.read(magic.data(), magic.size()) || magic != kHistoryMagic || !get(in, file_epoch)
        || !get(in, file_snapshot) || !get(in, rings) || file_epoch != epoch
        || file_snapshot != snapshot) {
        return false;
    }
    const auto fail = [this] {
        rings_.clear();
        held_ = 0;
        return false;
    };
    for (std::uint32_t r = 0; r < rings; ++r) {
        std::uint32_t session = 0;
        std::uint8_t drop_copy = 0;
        std::uint64_t count = 0;
        if (!get(in, session) || !get(in, drop_copy) || !get(in, count)) {
            return fail();
        }
        for (std::uint64_t i = 0; i < count; ++i) {
            std::int64_t time = 0;
            Answer answer;
            answer.session = session;
            if (!get(in, time) || !get(in, answer.length) || answer.length < sizeof(wire::Header)
                || answer.length > answer.frame.size()
                || !in.read(reinterpret_cast<char*>(answer.frame.data()), answer.length)) {
                return fail();
            }
            record(answer, time, drop_copy != 0);
        }
    }
    return true;
}

std::size_t History::held(std::uint32_t session) const noexcept {
    const auto found = rings_.find(session);
    if (found == rings_.end()) {
        return 0;
    }
    return static_cast<std::size_t>(
        std::min<std::uint64_t>(found->second.next, found->second.answers.size()));
}

Dispatch::Dispatch(const std::vector<SessionConfig>& sessions,
                   std::size_t history_messages,
                   std::size_t drop_copy_history)
    : sessions_{ids_where(sessions, false)},
      drop_copy_set_{ids_where(sessions, true)},
      history_{history_messages, drop_copy_history} {
    for (const SessionConfig& session : sessions) {
        owners_[session.id] =
            Owner{.account = session.account, .every = session.drop_copy() && session.account == 0};
        if (session.drop_copy()) {
            drop_copies_.push_back(DropCopy{.session = session.id, .account = session.account});
        } else {
            account_sessions_[session.account].push_back(session.id);
        }
    }
}

bool Dispatch::owns(std::uint32_t session, const Answer& answer) {
    if (adding_now_.load(std::memory_order_acquire)) [[unlikely]] {
        take_added();
    }
    const auto found = owners_.find(session);
    if (found == owners_.end()) {
        return false;
    }
    if (found->second.every) {
        return true;
    }
    const std::int64_t account = account_of(answer);
    return account == 0 || account == found->second.account;
}

void Dispatch::add_sessions(const std::vector<SessionConfig>& sessions) {
    const std::lock_guard lock{adding_mutex_};
    adding_.insert(adding_.end(), sessions.begin(), sessions.end());
    adding_now_.store(true, std::memory_order_release);
}

void Dispatch::take_added() {
    std::vector<SessionConfig> added;
    {
        const std::lock_guard lock{adding_mutex_};
        added.swap(adding_);
        adding_now_.store(false, std::memory_order_relaxed);
    }
    for (const SessionConfig& session : added) {
        // Accounts are fixed while the node runs: only new sessions are learnt.
        owners_.try_emplace(session.id,
                            Owner{.account = session.account,
                                  .every = session.drop_copy() && session.account == 0});
        if (session.drop_copy()) {
            if (!drop_copy_set_.contains(session.id)) {
                drop_copy_set_.add(session.id);
                drop_copies_.push_back(DropCopy{.session = session.id, .account = session.account});
            }
        } else if (!sessions_.contains(session.id)) {
            sessions_.add(session.id);
            account_sessions_[session.account].push_back(session.id);
        }
    }
}

void Dispatch::learn_fees(std::int32_t symbol) {
    if (const core::CoreSymbolSpecification* spec = spec_source_(symbol); spec != nullptr) {
        fees_.set(*spec);
    }
}

} // namespace oeme::gateway
