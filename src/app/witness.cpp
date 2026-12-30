// SPDX-License-Identifier: Apache-2.0
#include "oeme/app/witness.hpp"

#include "oeme/core/common/crc32.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <functional>
#include <fstream>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

namespace oeme::app {

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

template <typename T>
void put(std::byte* at, T value) noexcept {
    std::memcpy(at, &value, sizeof(T));
}
template <typename T>
T get(const std::byte* at) noexcept {
    T value;
    std::memcpy(&value, at, sizeof(T));
    return value;
}

constexpr std::string_view kAskLabel = "oeme witness v1 question";
constexpr std::string_view kSayLabel = "oeme witness v1 answer";

std::span<const std::byte> bytes_of(std::string_view text) noexcept {
    return std::as_bytes(std::span{text.data(), text.size()});
}

std::string dotted(std::uint32_t address) {
    return std::to_string(address >> 24) + "." + std::to_string((address >> 16) & 0xFFU) + "."
           + std::to_string((address >> 8) & 0xFFU) + "." + std::to_string(address & 0xFFU);
}

void sync_path(const std::string& path) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd >= 0) {
        static_cast<void>(::fsync(fd));
        ::close(fd);
    }
}

} // namespace

void encode_witness(const WitnessMessage& m, std::byte* out) noexcept {
    put(out, m.magic);
    put(out + 4, m.kind);
    put(out + 8, m.node);
    put(out + 12, m.lease_ms);
    put(out + 16, m.epoch);
    put(out + 24, m.applied);
}

WitnessMessage decode_witness(const std::byte* in) noexcept {
    return WitnessMessage{.magic = get<std::uint32_t>(in),
                          .kind = get<std::uint32_t>(in + 4),
                          .node = get<std::uint32_t>(in + 8),
                          .lease_ms = get<std::uint32_t>(in + 12),
                          .epoch = get<std::uint64_t>(in + 16),
                          .applied = get<std::int64_t>(in + 24)};
}

core::Sha256::Digest witness_tag(const core::PeerKey& key,
                                 bool answer,
                                 const core::PeerNonce& challenge,
                                 std::uint64_t count,
                                 const core::PeerNonce& nonce,
                                 std::span<const std::byte> message) noexcept {
    std::array<std::byte, 16> numbers{};
    put(numbers.data(), std::uint64_t{key.cluster.size()});
    put(numbers.data() + 8, count);
    return core::hmac_sha256(key.secret, {bytes_of(answer ? kSayLabel : kAskLabel), numbers,
                                          bytes_of(key.cluster), challenge, nonce, message});
}

bool save_witness(const std::string& path, const WitnessState& state) {
    const std::string temp = path + ".new";
    {
        std::ofstream file{temp, std::ios::binary | std::ios::trunc};
        std::array<std::byte, kWitnessFileBytes> bytes{};
        put(bytes.data(), kWitnessFileMagic);
        put(bytes.data() + 4, kWitnessFileVersion);
        put(bytes.data() + 8, state.epoch);
        put(bytes.data() + 16, state.holder);
        put(bytes.data() + 20, state.standby_whole);
        put(bytes.data() + 24, core::crc32(std::span{bytes}.first(24)));
        file.write(reinterpret_cast<const char*>(bytes.data()),
                   static_cast<std::streamsize>(bytes.size()));
        file.flush();
        if (!file) {
            return false;
        }
    }
    sync_path(temp);
    std::error_code ec;
    std::filesystem::rename(temp, path, ec);
    if (ec) {
        return false;
    }
    // The rename's folder synced too: a power cut keeps the epoch.
    const std::string dir = std::filesystem::path{path}.parent_path().string();
    sync_path(dir.empty() ? "." : dir);
    return true;
}

WitnessFile read_witness(const std::string& path) {
    std::error_code error;
    if (!std::filesystem::exists(path, error)) {
        return {};
    }
    std::ifstream file{path, std::ios::binary};
    std::vector<char> raw{std::istreambuf_iterator<char>{file}, std::istreambuf_iterator<char>{}};
    std::vector<std::byte> bytes(raw.size());
    std::memcpy(bytes.data(), raw.data(), raw.size());
    WitnessFile out;
    out.found = true;
    if (bytes.size() != kWitnessFileBytes || get<std::uint32_t>(bytes.data()) != kWitnessFileMagic
        || get<std::uint32_t>(bytes.data() + 24) != core::crc32(std::span{bytes}.first(24))) {
        return out;
    }
    out.version = get<std::uint32_t>(bytes.data() + 4);
    if (out.version != kWitnessFileVersion) {
        return out;
    }
    out.state = WitnessState{.epoch = get<std::uint64_t>(bytes.data() + 8),
                             .holder = get<std::uint32_t>(bytes.data() + 16),
                             .standby_whole = get<std::uint32_t>(bytes.data() + 20)};
    return out;
}

std::optional<WitnessState> load_witness(const std::string& path) {
    return read_witness(path).state;
}

std::optional<std::pair<std::string, std::uint16_t>> host_port(const std::string& text) {
    const std::size_t colon = text.rfind(':');
    if (colon == std::string::npos || colon == 0) {
        return std::nullopt;
    }
    const std::string_view digits = std::string_view{text}.substr(colon + 1);
    unsigned port = 0;
    const auto [end, error] = std::from_chars(digits.data(), digits.data() + digits.size(), port);
    if (error != std::errc{} || end != digits.data() + digits.size() || port == 0
        || port > 65'535) {
        return std::nullopt;
    }
    return std::pair{text.substr(0, colon), static_cast<std::uint16_t>(port)};
}

WitnessServer::WitnessServer(std::string state_file,
                             const std::string& address,
                             std::uint16_t port,
                             std::chrono::milliseconds lease,
                             std::uint64_t epoch,
                             std::uint32_t holder,
                             LifecycleLog& log,
                             core::PeerKey key,
                             WitnessLimits limits)
    : path_{std::move(state_file)},
      lease_{lease},
      log_{&log},
      state_{.epoch = epoch, .holder = holder},
      key_{std::move(key)},
      limits_{limits} {
    const WitnessFile file = read_witness(path_);
    if (file.found && !file.state.has_value()) {
        // A witness that forgot the epoch could grant it twice: it does not start.
        throw std::runtime_error{"witness: " + path_ + " is damaged; rebuild it from the line"};
    }
    if (file.state.has_value()) {
        state_ = *file.state;
    }
    if (!file.found && !save_witness(path_, state_)) {
        throw std::runtime_error{"witness: could not write " + path_};
    }
    endpoint_ = std::make_unique<core::TcpEndpoint>(port, address);
}

WitnessState WitnessServer::state() const {
    const std::lock_guard lock{state_mutex_};
    return state_;
}

void WitnessServer::set_state(const WitnessState& next) {
    const std::lock_guard lock{state_mutex_};
    state_ = next;
}

void WitnessServer::run(const std::atomic<bool>& stop) {
    // The lease runs from the start: a restarted witness grants nothing a lease it gave may hold.
    Clock::time_point lease_until = Clock::now() + lease_;
    bool released = false;
    log_->event("witness_ready", {{"epoch", static_cast<std::int64_t>(state_.epoch)},
                                  {"holder", static_cast<std::int64_t>(state_.holder)},
                                  {"lease_ms", lease_.count()},
                                  {"port", static_cast<std::int64_t>(port())}});
    struct Link {
        std::unique_ptr<core::ReplicationLink> link;
        std::vector<std::byte> pending;
        core::PeerNonce challenge{};
        std::uint64_t count = 0;
        std::uint32_t peer = 0;
        Clock::time_point heard{};
    };
    const bool proved = key_.authenticates();
    const std::size_t ask_bytes = proved ? kWitnessProvedAskBytes : kWitnessBytes;
    auto refused_logged = Clock::now() - 1s;
    const auto refuse = [&](Link& link) {
        refused_.fetch_add(1);
        link.link.reset();
        // Once a second at most, with the count: a stranger knocking must not fill the log.
        if (Clock::now() - refused_logged >= 1s) {
            refused_logged = Clock::now();
            log_->event("witness_refused",
                        {{"refused", static_cast<std::int64_t>(refused_.load())}});
        }
    };
    // Unlimited silent connections could use up descriptors and block renewals and claims.
    auto turned_away_logged = Clock::now() - 1s;
    const auto turn_away = [&](Link& link) {
        connections_refused_.fetch_add(1);
        link.link->close();
        link.link.reset();
        if (Clock::now() - turned_away_logged >= 1s) {
            turned_away_logged = Clock::now();
            log_->event("witness_connection_refused",
                        {{"address", dotted(link.peer)},
                         {"refused", static_cast<std::int64_t>(connections_refused_.load())}});
        }
    };
    std::vector<Link> links;
    std::array<std::byte, 4096> buffer{};
    while (!stop.load()) {
        std::uint32_t peer = 0;
        if (std::unique_ptr<core::ReplicationLink> link = endpoint_->accept_from(1ms, peer)) {
            Link fresh{.link = std::move(link),
                       .pending = {},
                       .challenge = {},
                       .count = 0,
                       .peer = peer,
                       .heard = Clock::now()};
            const auto held =
                static_cast<std::size_t>(std::ranges::count_if(links, [peer](const Link& one) {
                    return one.link != nullptr && one.peer == peer;
                }));
            if (held >= limits_.per_address) {
                turn_away(fresh);
            }
            if (fresh.link != nullptr && proved) {
                fresh.challenge = core::fresh_nonce();
                std::array<std::byte, kWitnessChallengeBytes> hello{};
                put(hello.data(), kWitnessChallenge);
                std::ranges::copy(fresh.challenge, hello.begin() + 8);
                if (!fresh.link->send(hello)) {
                    fresh.link.reset();
                }
            }
            if (fresh.link != nullptr) {
                links.push_back(std::move(fresh));
            }
        }
        const auto turn_at = Clock::now();
        for (Link& link : links) {
            if (link.link == nullptr) {
                continue;
            }
            const std::ptrdiff_t got = link.link->receive(buffer);
            if (got < 0) {
                link.link.reset();
                continue;
            }
            if (got > 0) {
                link.heard = turn_at;
            } else if (limits_.idle_timeout.count() > 0
                       && turn_at - link.heard >= limits_.idle_timeout) {
                idle_closed_.fetch_add(1);
                link.link->close();
                link.link.reset();
                continue;
            }
            link.pending.insert(link.pending.end(), buffer.begin(), buffer.begin() + got);
            std::size_t at = 0;
            while (link.pending.size() - at >= ask_bytes) {
                const std::byte* frame = link.pending.data() + at;
                const WitnessMessage ask = decode_witness(frame);
                at += ask_bytes;
                if (ask.magic != kWitnessAsk) {
                    link.link.reset();
                    break;
                }
                std::uint64_t count = 0;
                core::PeerNonce nonce{};
                if (proved) {
                    count = get<std::uint64_t>(frame + kWitnessBytes);
                    std::memcpy(nonce.data(), frame + kWitnessBytes + 8, nonce.size());
                    const core::Sha256::Digest tag = witness_tag(key_, false, link.challenge, count,
                                                                 nonce, {frame, kWitnessBytes});
                    // A count that does not grow is a question heard before.
                    if (count <= link.count
                        || !core::same_digest(tag,
                                              {frame + kWitnessBytes + 8 + core::kPeerNonceBytes,
                                               core::kPeerTagBytes})) {
                        refuse(link);
                        break;
                    }
                    link.count = count;
                }
                const auto now = Clock::now();
                bool granted = false;
                const auto kind = static_cast<Ask>(ask.kind);
                std::int64_t whole_now = 0;
                if (kind == Ask::QUERY) {
                    granted = true;
                    whole_now = state_.standby_whole;
                } else if ((kind == Ask::ADVANCE || kind == Ask::CLAIM) && !released
                           && ask.node == state_.holder && ask.epoch + 1 == state_.epoch) {
                    // Granted again: another witness may have missed the first one.
                    granted = true;
                    lease_until = now + lease_;
                } else if (kind == Ask::ADVANCE) {
                    // Also after a release no claim took up: the holder takes the role back.
                    if (ask.node == state_.holder && ask.epoch == state_.epoch) {
                        const WitnessState next{.epoch = state_.epoch + 1,
                                                .holder = state_.holder,
                                                .standby_whole = state_.standby_whole};
                        if (save_witness(path_, next)) {
                            set_state(next);
                            granted = true;
                            released = false;
                            lease_until = now + lease_;
                            log_->event("advanced",
                                        {{"epoch", static_cast<std::int64_t>(state_.epoch)},
                                         {"holder", static_cast<std::int64_t>(state_.holder)}});
                        }
                    }
                } else if (kind == Ask::RELEASE) {
                    if (ask.node == state_.holder && ask.epoch == state_.epoch) {
                        // The lease ends either way, but a standby not whole is granted no claim.
                        WitnessState next = state_;
                        next.standby_whole = ask.applied == 1 ? 0U : 1U;
                        if (next.standby_whole == state_.standby_whole
                            || save_witness(path_, next)) {
                            set_state(next);
                            released = true;
                            lease_until = now;
                            granted = true;
                            log_->event("released",
                                        {{"epoch", static_cast<std::int64_t>(state_.epoch)},
                                         {"holder", static_cast<std::int64_t>(state_.holder)},
                                         {"standby_whole",
                                          static_cast<std::int64_t>(state_.standby_whole)}});
                        }
                    }
                } else if (kind != Ask::RENEW && kind != Ask::CLAIM) {
                } else if (released && ask.node == state_.holder && ask.epoch == state_.epoch) {
                    // Given up: a renewal now would take back what a claim may already have.
                } else if (kind == Ask::RENEW && ask.node == state_.holder
                           && ask.epoch == state_.epoch) {
                    // The holder's claim is no renewal: it would renew a lease nobody asked for.
                    const std::uint32_t whole = ask.applied == 1 ? 0U : 1U;
                    WitnessState next = state_;
                    next.standby_whole = whole;
                    if (whole == state_.standby_whole || save_witness(path_, next)) {
                        if (whole != state_.standby_whole) {
                            log_->event(whole == 1 ? "holder_whole_again" : "holder_alone",
                                        {{"holder", static_cast<std::int64_t>(state_.holder)}});
                        }
                        set_state(next);
                        granted = true;
                        lease_until = now + lease_;
                    }
                } else if (kind == Ask::CLAIM && ask.node != state_.holder
                           && ask.epoch == state_.epoch && now >= lease_until
                           && state_.standby_whole == 1) {
                    const WitnessState next{
                        .epoch = state_.epoch + 1, .holder = ask.node, .standby_whole = 1};
                    if (save_witness(path_, next)) {
                        set_state(next);
                        granted = true;
                        released = false;
                        lease_until = now + lease_;
                        log_->event("granted",
                                    {{"epoch", static_cast<std::int64_t>(state_.epoch)},
                                     {"holder", static_cast<std::int64_t>(state_.holder)},
                                     {"applied", ask.applied}});
                    }
                }
                std::array<std::byte, kWitnessProvedSayBytes> say{};
                encode_witness(
                    WitnessMessage{.magic = kWitnessSay,
                                   .kind = granted ? 1U : 0U,
                                   .node = state_.holder,
                                   .lease_ms = static_cast<std::uint32_t>(lease_.count()),
                                   .epoch = state_.epoch,
                                   .applied = whole_now},
                    say.data());
                if (proved) {
                    const core::Sha256::Digest tag =
                        witness_tag(key_, true, link.challenge, count, nonce,
                                    std::span{say}.first(kWitnessBytes));
                    std::ranges::copy(tag, say.begin() + kWitnessBytes);
                }
                if (!link.link->send(
                        std::span{say}.first(proved ? kWitnessProvedSayBytes : kWitnessBytes))) {
                    link.link.reset();
                    break;
                }
            }
            if (link.link != nullptr) {
                link.pending.erase(link.pending.begin(),
                                   link.pending.begin() + static_cast<std::ptrdiff_t>(at));
            }
        }
        std::erase_if(links, [](const Link& link) { return link.link == nullptr; });
    }
}

WitnessLink::WitnessLink(std::pair<std::string, std::uint16_t> where,
                         core::PeerKey key,
                         std::chrono::milliseconds reconnect_after)
    : where_{std::move(where)}, key_{std::move(key)}, reconnect_after_{reconnect_after} {}

void WitnessLink::drop() noexcept {
    if (link_ != nullptr) {
        link_->close();
        link_.reset();
    }
    asked_ = false;
}

bool WitnessLink::receive_all(std::span<std::byte> into, Clock::time_point deadline) {
    std::size_t have = 0;
    while (have < into.size()) {
        const std::ptrdiff_t got = link_->receive(into.subspan(have));
        if (got < 0 || (got == 0 && Clock::now() >= deadline)) {
            drop();
            return false;
        }
        if (got == 0) {
            std::this_thread::sleep_for(100us);
        }
        have += static_cast<std::size_t>(got);
    }
    return true;
}

bool WitnessLink::send(const WitnessMessage& question, Clock::time_point deadline) {
    const bool proved = key_.authenticates();
    asked_ = false;
    if (link_ != nullptr) {
        // A link closed meanwhile or holding stray bytes is given up before the question.
        std::array<std::byte, 1> stray{};
        if (link_->receive(stray) != 0) {
            drop();
        }
    }
    if (link_ == nullptr) {
        if (Clock::now() < retry_at_) {
            return false;
        }
        link_ = core::tcp_connect(where_.first, where_.second, 100ms);
        if (link_ == nullptr) {
            retry_at_ = Clock::now() + reconnect_after_;
            return false;
        }
        if (proved) {
            std::array<std::byte, kWitnessChallengeBytes> hello{};
            if (!receive_all(hello, deadline)) {
                return false;
            }
            if (get<std::uint32_t>(hello.data()) != kWitnessChallenge) {
                drop();
                return false;
            }
            std::ranges::copy(std::span{hello}.subspan(8), challenge_.begin());
            count_ = 0;
        }
    }
    std::array<std::byte, kWitnessProvedAskBytes> bytes{};
    WitnessMessage ask = question;
    ask.magic = kWitnessAsk;
    ask.lease_ms = 0;
    encode_witness(ask, bytes.data());
    // A nonce of its own in every question: an answer recorded once is not taken again.
    if (proved) {
        ++count_;
        nonce_ = core::fresh_nonce();
        put(bytes.data() + kWitnessBytes, count_);
        std::ranges::copy(nonce_, bytes.begin() + kWitnessBytes + 8);
        const core::Sha256::Digest tag = witness_tag(key_, false, challenge_, count_, nonce_,
                                                     std::span{bytes}.first(kWitnessBytes));
        std::ranges::copy(tag, bytes.begin() + kWitnessBytes + 8 + core::kPeerNonceBytes);
    }
    if (!link_->send(std::span{bytes}.first(proved ? kWitnessProvedAskBytes : kWitnessBytes))) {
        drop();
        return false;
    }
    asked_ = true;
    return true;
}

std::optional<WitnessMessage> WitnessLink::receive(Clock::time_point deadline) {
    if (!asked_ || link_ == nullptr) {
        return std::nullopt;
    }
    asked_ = false;
    const bool proved = key_.authenticates();
    std::array<std::byte, kWitnessProvedSayBytes> answer{};
    if (!receive_all(std::span{answer}.first(proved ? kWitnessProvedSayBytes : kWitnessBytes),
                     deadline)) {
        return std::nullopt;
    }
    const WitnessMessage say = decode_witness(answer.data());
    if (say.magic != kWitnessSay) {
        drop();
        return std::nullopt;
    }
    if (proved
        && !core::same_digest(witness_tag(key_, true, challenge_, count_, nonce_,
                                          std::span{answer}.first(kWitnessBytes)),
                              std::span{answer}.subspan(kWitnessBytes))) {
        drop();
        return std::nullopt;
    }
    return say;
}

WitnessClient::WitnessClient(const std::string& where, core::PeerKey key) {
    std::vector<std::pair<std::string, std::uint16_t>> places;
    std::size_t at = 0;
    while (at <= where.size()) {
        const std::size_t comma = std::min(where.find(',', at), where.size());
        std::string one = where.substr(at, comma - at);
        std::erase_if(one, [](char c) { return c == ' ' || c == '\t'; });
        places.push_back(host_port(one).value_or(std::pair<std::string, std::uint16_t>{"", 0}));
        at = comma + 1;
    }
    // With several witnesses, one away is retried only each second: the others can make a majority.
    const std::chrono::milliseconds reconnect_after = places.size() > 1 ? 1000ms : 0ms;
    for (auto& place : places) {
        links_.emplace_back(std::move(place), key, reconnect_after);
    }
}

std::optional<WitnessMessage> WitnessClient::ask(Ask kind,
                                                 std::uint32_t node,
                                                 std::uint64_t epoch,
                                                 std::int64_t applied,
                                                 std::chrono::milliseconds wait) {
    const auto deadline = Clock::now() + wait;
    const WitnessMessage question{.magic = kWitnessAsk,
                                  .kind = static_cast<std::uint32_t>(kind),
                                  .node = node,
                                  .lease_ms = 0,
                                  .epoch = epoch,
                                  .applied = applied};
    for (WitnessLink& link : links_) {
        static_cast<void>(link.send(question, deadline));
    }
    std::vector<WitnessMessage> answers;
    answers.reserve(links_.size());
    for (WitnessLink& link : links_) {
        if (std::optional<WitnessMessage> say = link.receive(deadline)) {
            answers.push_back(*say);
        }
    }
    return combine_witnesses(kind, node, answers, links_.size());
}

std::optional<WitnessMessage> combine_witnesses(Ask kind,
                                                std::uint32_t node,
                                                std::span<const WitnessMessage> answers,
                                                std::size_t count) {
    const std::size_t majority = count / 2 + 1;
    if (answers.size() < majority) {
        return std::nullopt;
    }
    // The newest epoch a majority hold at least: the `majority`-th newest answered.
    std::vector<std::uint64_t> epochs;
    epochs.reserve(answers.size());
    for (const WitnessMessage& say : answers) {
        epochs.push_back(say.epoch);
    }
    std::ranges::sort(epochs, std::greater<>{});
    const std::uint64_t held = epochs[majority - 1];
    if (kind != Ask::QUERY) {
        for (const WitnessMessage& say : answers) {
            if (say.kind != 1) {
                continue;
            }
            const auto same = std::ranges::count_if(answers, [&say](const WitnessMessage& other) {
                return other.kind == 1 && other.epoch == say.epoch;
            });
            if (static_cast<std::size_t>(same) >= majority) {
                std::uint32_t lease_ms = say.lease_ms;
                for (const WitnessMessage& other : answers) {
                    if (other.kind == 1 && other.epoch == say.epoch) {
                        lease_ms = std::min(lease_ms, other.lease_ms);
                    }
                }
                return WitnessMessage{.magic = kWitnessSay,
                                      .kind = 1,
                                      .node = say.node,
                                      .lease_ms = lease_ms,
                                      .epoch = say.epoch,
                                      .applied = 0};
            }
        }
    }
    std::uint32_t holder = node;
    std::size_t named = 0;
    std::int64_t whole = 1;
    std::uint32_t lease_ms = 0;
    for (const WitnessMessage& say : answers) {
        if (say.epoch != held) {
            continue;
        }
        const auto same = static_cast<std::size_t>(
            std::ranges::count_if(answers, [&say, held](const WitnessMessage& other) {
                return other.epoch == held && other.node == say.node;
            }));
        if (same > named || (same == named && say.node == node)) {
            holder = say.node;
            named = same;
        }
        lease_ms = std::max(lease_ms, say.lease_ms);
    }
    for (const WitnessMessage& say : answers) {
        if (say.epoch == held && say.node == holder && say.applied == 0) {
            whole = 0; // any of them heard the holder answer alone
        }
    }
    return WitnessMessage{.magic = kWitnessSay,
                          .kind = kind == Ask::QUERY ? 1U : 0U,
                          .node = holder,
                          .lease_ms = lease_ms,
                          .epoch = held,
                          .applied = kind == Ask::QUERY ? whole : 0};
}

std::string ProgressWatch::observe(std::span<const core::StageMark> stages,
                                   std::optional<std::uint64_t> rounds,
                                   Clock::time_point at) {
    std::string stalled = stages_.observe(stages, at, bound_);
    if (!rounds.has_value() || rounds != rounds_seen_) {
        // Moved, or no loop to judge: a loop that starts later is given the whole bound.
        rounds_seen_ = rounds;
        rounds_since_ = at;
    } else if (stalled.empty() && at - rounds_since_ >= bound_) {
        stalled = "replication";
    }
    return stalled;
}

LeaseKeeper::LeaseKeeper(core::PipelinedExchangeCore& core,
                         const std::string& witness,
                         std::uint32_t node,
                         std::uint64_t epoch,
                         LifecycleLog& log,
                         core::PeerKey key,
                         std::chrono::milliseconds progress)
    : core_{&core},
      client_{witness, std::move(key)},
      node_{node},
      epoch_{epoch},
      log_{&log},
      progress_{progress},
      watch_{progress} {}

LeaseKeeper::~LeaseKeeper() {
    stop();
}

bool LeaseKeeper::start(std::chrono::milliseconds wait) {
    const auto deadline = Clock::now() + wait;
    while (Clock::now() < deadline && !fenced_.load()) {
        if (renew()) {
            thread_ = std::thread{[this] { run(); }};
            return true;
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}

void LeaseKeeper::stop() {
    stop_.store(true);
    if (thread_.joinable()) {
        thread_.join();
    }
    // Nothing judged from here: a handover or a stop's last frames must still reach the standby.
    progress_until_.store(std::numeric_limits<std::int64_t>::max(), std::memory_order_release);
}

bool LeaseKeeper::release(std::chrono::milliseconds wait) {
    stop();
    until_.store(0, std::memory_order_release);
    // Judged after the renewals stop, right before the witness is told: a standby lost or behind
    // since the drain is not whole, and the switchover fails though the lease still ends.
    const bool whole = standby_whole();
    const auto deadline = Clock::now() + wait;
    while (Clock::now() < deadline) {
        const std::optional<WitnessMessage> say =
            client_.ask(Ask::RELEASE, node_, epoch_, whole ? 0 : 1, 200ms);
        if (say.has_value()) {
            if (say->kind == 1) {
                log_->event("lease_released", {{"epoch", static_cast<std::int64_t>(epoch_)},
                                               {"standby_whole", std::int64_t{whole ? 1 : 0}}});
            }
            return say->kind == 1 && whole;
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}

bool LeaseKeeper::standby_whole() const noexcept {
    const core::Replicator* replicator = core_->replicator();
    return replicator == nullptr || replicator->standby_whole();
}

bool LeaseKeeper::renew() {
    const auto asked = Clock::now();
    // Alone also while the standby holds less than was answered, so its claim is not granted.
    const bool alone = !standby_whole();
    if (!alone) {
        // Before the question, not on its answer: the witness may apply a "whole" renewal whose
        // answer is lost, and an older lease to answer alone must not outlive it.
        until_.store(0, std::memory_order_release);
    }
    const std::optional<WitnessMessage> say =
        client_.ask(Ask::RENEW, node_, epoch_, alone ? 1 : 0, 100ms);
    if (!say.has_value()) {
        return false;
    }
    if (say->kind == 0) {
        if (say->epoch > epoch_) {
            log_->event("fenced", {{"by", "witness"},
                                   {"witness_epoch", static_cast<std::int64_t>(say->epoch)}});
            core_->fence("replication: the witness gave the role to a newer epoch; fenced");
            fenced_.store(true);
            stop_.store(true);
        }
        return false;
    }
    lease_ms_ = say->lease_ms;
    // Only a renewal that said "alone" grants a lease to answer alone.
    const auto held = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::milliseconds{say->lease_ms} * kLeaseShare);
    until_.store(alone ? (asked + held).time_since_epoch().count() : 0, std::memory_order_release);
    return true;
}

void LeaseKeeper::hear_epoch() {
    const std::optional<WitnessMessage> say = client_.ask(Ask::QUERY, node_, epoch_, 0, 100ms);
    if (say.has_value() && say->epoch > epoch_) {
        log_->event("fenced",
                    {{"by", "witness"}, {"witness_epoch", static_cast<std::int64_t>(say->epoch)}});
        core_->fence("replication: the witness gave the role to a newer epoch; fenced");
        fenced_.store(true);
        stop_.store(true);
    }
}

bool LeaseKeeper::progressed(Clock::time_point now) {
    if (progress_.count() <= 0) {
        return true;
    }
    const core::Replicator* replicator = core_->replicator();
    std::optional<std::uint64_t> rounds;
    if (replicator != nullptr && replicator->looping()) {
        rounds = replicator->rounds();
    }
    const std::string stalled =
        watch_.observe(core::primary_stages(core_->stage_positions()), rounds, now);
    if (stalled.empty()) {
        progress_until_.store((now + progress_).time_since_epoch().count(),
                              std::memory_order_release);
        if (!progressing_.exchange(true)) {
            log_->event("progress_back", {{"epoch", static_cast<std::int64_t>(epoch_)}});
        }
        return true;
    }
    // Withdrawn at once, not left to lapse, so the standby's claim waits only for the lease.
    progress_until_.store(0, std::memory_order_release);
    if (progressing_.exchange(false)) {
        progress_lost_.fetch_add(1);
        log_->event("progress_lost", {{"stage", stalled},
                                      {"ms", progress_.count()},
                                      {"epoch", static_cast<std::int64_t>(epoch_)}});
    }
    return false;
}

std::string LeaseKeeper::metrics_text() const {
    return "# TYPE oeme_primary_progressing gauge\noeme_primary_progressing "
           + std::to_string(progressing() ? 1 : 0)
           + "\n# TYPE oeme_primary_progress_lost_total counter"
             "\noeme_primary_progress_lost_total "
           + std::to_string(progress_lost()) + "\n";
}

void LeaseKeeper::run() {
    const auto alone = [this] { return !standby_whole(); };
    while (!stop_.load()) {
        const bool was_alone = alone();
        // No progress, no renewal: the lease runs out as a dead primary's would. The core
        // is not fenced here: should it move again before a claim is granted, it goes on serving.
        if (progressed(Clock::now())) {
            static_cast<void>(renew());
        } else {
            // It still queries: a newer epoch fences it even if it never progresses again.
            hear_epoch();
        }
        const auto next =
            Clock::now() + std::chrono::milliseconds{std::max<std::uint32_t>(lease_ms_ / 5, 5)};
        while (!stop_.load() && Clock::now() < next && alone() == was_alone) {
            std::this_thread::sleep_for(1ms);
        }
    }
}

} // namespace oeme::app
