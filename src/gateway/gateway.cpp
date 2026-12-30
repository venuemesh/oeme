// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/gateway.hpp"

#include "oeme/gateway/gateway_harness.hpp"
#include "oeme/gateway/out_buffer.hpp"
#include "oeme/gateway/proxy_header.hpp"

#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/common/wall_clock.hpp"
#include "oeme/core/model/enums.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/random.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <deque>
#include <future>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace oeme::gateway {

class CorePort {
public:
    CorePort() = default;
    virtual ~CorePort() = default;
    CorePort(const CorePort&) = delete;
    CorePort& operator=(const CorePort&) = delete;

    virtual std::int64_t submit(std::span<const core::OrderCommand> run, bool client) = 0;
    [[nodiscard]] virtual std::int64_t in_flight() const = 0;
    [[nodiscard]] virtual std::int64_t slots() const = 0;
};

namespace {

class RingPort final : public CorePort {
public:
    explicit RingPort(core::PipelinedExchangeCore& core)
        : core_{&core},
          slots_{static_cast<std::int64_t>(core.pipeline_config().ring_buffer_size)} {}

    std::int64_t submit(std::span<const core::OrderCommand> run, bool client) override {
        return client ? core_->submit_client(run) : core_->submit_service(run);
    }
    [[nodiscard]] std::int64_t in_flight() const override {
        return core_->claimed() - core_->answered();
    }
    [[nodiscard]] std::int64_t slots() const override { return slots_; }

private:
    core::PipelinedExchangeCore* core_;
    std::int64_t slots_;
};

} // namespace

class LoopNet {
public:
    LoopNet() = default;
    virtual ~LoopNet() = default;
    LoopNet(const LoopNet&) = delete;
    LoopNet& operator=(const LoopNet&) = delete;

    virtual std::size_t write(int fd, std::span<const std::byte> bytes) = 0;
    virtual void closed(int fd) = 0;
};

namespace {

using core::OrderCommand;
using core::OrderCommandType;
using wire::GatewayResult;

std::int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

std::int64_t wall_ns() {
    return core::wall_clock_ns(); // shifted by a test's clock jump in a build with failpoints
}

constexpr std::int64_t kMs = 1'000'000;
constexpr std::int64_t kCloseWaitNs = 1'000 * kMs;
constexpr std::int64_t kTimerNs = 50 * kMs;
constexpr std::size_t kTakeAtOnce = 4'096;
/// out_seq is the first word of a numbered message's body.
constexpr std::size_t kOutSeqAt = sizeof(wire::Header);
constexpr std::size_t kFlagsAt = 6;
constexpr std::size_t kInputBytes = 4'096;
constexpr std::size_t kMostClientFrame =
    std::max({wire::kFrameLength<wire::Login>, wire::kFrameLength<wire::NewOrder>,
              wire::kFrameLength<wire::Cancel>, wire::kFrameLength<wire::Move>,
              wire::kFrameLength<wire::Reduce>, wire::kFrameLength<wire::Replace>,
              wire::kFrameLength<wire::Increase>, wire::kFrameLength<wire::CancelAll>,
              wire::kFrameLength<wire::Resend>, wire::kFrameLength<wire::Logout>,
              wire::kFrameLength<wire::Heartbeat>, wire::kFrameLength<wire::StateRequest>,
              wire::kFrameLength<wire::HistoryRequest>});
static_assert(kMostClientFrame <= kInputBytes);
constexpr std::size_t kMostWaiting = 1'024;
constexpr std::size_t kLeastCommandFrame = wire::kFrameLength<wire::CancelAll>;
static_assert(kLeastCommandFrame <= wire::kFrameLength<wire::Cancel>
              && kLeastCommandFrame <= wire::kFrameLength<wire::Move>
              && kLeastCommandFrame <= wire::kFrameLength<wire::NewOrder>);
/// Two reads of the shortest commands and the disconnect cancel: a round never fills a queue.
constexpr std::size_t kLeastSessionQueue = 2 * (kInputBytes / kLeastCommandFrame + 1) + 1;

/// Never fills, given the read bound; if it did, it grows rather than lose a command.
struct Waiting {
    std::vector<core::OrderCommand> slots;
    std::size_t head = 0;
    std::size_t size = 0;

    [[nodiscard]] bool empty() const noexcept { return size == 0; }
    [[nodiscard]] const core::OrderCommand& front() const { return slots[head]; }
    void pop() {
        head = (head + 1) % slots.size();
        --size;
    }
    void push(const core::OrderCommand& cmd, std::size_t capacity) {
        if (slots.empty()) {
            slots.resize(std::max<std::size_t>(capacity, 1));
        }
        if (size == slots.size()) {
            std::vector<core::OrderCommand> wider(slots.size() * 2);
            for (std::size_t i = 0; i < size; ++i) {
                wider[i] = slots[(head + i) % slots.size()];
            }
            slots.swap(wider);
            head = 0;
        }
        slots[(head + size) % slots.size()] = cmd;
        ++size;
    }
};
/// Tells a HISTORY_REQUEST, sent as an unjournaled NOP, from a client's duplicate.
constexpr std::int32_t kHistoryCookie = 0x4849'5354;
/// Every request answer carries the request number right after out_seq.
constexpr std::size_t kRequestAt = sizeof(wire::Header) + offsetof(wire::RequestDone, request);
static_assert(offsetof(wire::OrderStatus, request) == offsetof(wire::RequestDone, request));
static_assert(offsetof(wire::Balance, request) == offsetof(wire::RequestDone, request));
static_assert(offsetof(wire::Position, request) == offsetof(wire::RequestDone, request));
static_assert(offsetof(wire::Withdrawal, request) == offsetof(wire::RequestDone, request));

[[nodiscard]] bool answers_request(wire::Type type) {
    return type == wire::Type::ORDER_STATUS || type == wire::Type::BALANCE
           || type == wire::Type::POSITION || type == wire::Type::WITHDRAWAL
           || type == wire::Type::REQUEST_DONE;
}

struct OpenRequest {
    bool open = false;
    std::uint32_t id = 0;
    std::uint8_t kind = 0;
    std::int32_t symbol = wire::kEverySymbol;
    std::uint32_t count = 0;
};

/// Wall-clock ms << 20, so each start numbers above every earlier one and a returning client
/// learns its numbers are gone; needs < 2^20 messages per ms and a clock that never goes back.
std::uint64_t first_out_seq() {
    const std::int64_t ms = core::wall_clock_ns() / 1'000'000;
    return (static_cast<std::uint64_t>(std::max<std::int64_t>(ms, 0)) << 20U) + 1;
}

/// The rest are counted and logged once, so a flood of bad logins cannot tie up the thread.
constexpr std::uint64_t kRefusalsTold = 64;
constexpr std::int64_t kSecondNs = 1'000 * kMs;

constexpr bool permitted(SessionRole role, bool cancel) {
    switch (role) {
    case SessionRole::TRADE:
        return true;
    case SessionRole::CANCEL_ONLY:
        return cancel;
    case SessionRole::READ_ONLY:
    case SessionRole::DROP_COPY:
        return false;
    }
    return false;
}

std::size_t reason_of(GatewayResult why) {
    const auto place = static_cast<std::size_t>(-7'000 - static_cast<std::int32_t>(why));
    return place < kReasons ? place : 0;
}

void bump(std::atomic<std::uint64_t>& counter, std::uint64_t by) {
    counter.fetch_add(by, std::memory_order_relaxed);
}

template <class M>
Answer frame_of(const M& message) {
    Answer answer;
    answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), message));
    return answer;
}

} // namespace

struct Gateway::Loop {
    struct Bucket {
        double tokens = 0;
        std::int64_t refilled_ns = 0; ///< 0: never taken from, so full
    };

    struct Account {
        Bucket orders;
        Bucket cancels;
    };

    struct Session {
        SessionConfig config;
        OpenRequest request;
        int fd = -1;
        std::uint64_t next_out_seq = 1;
        std::uint64_t first_held = 1;
        std::vector<Answer> held;
        /// Separate buckets so orders never starve cancels.
        Bucket orders;
        Bucket cancels;
        Account* account = nullptr; ///< `accounts` keeps its elements in place
        bool logged_in_since_start = false;
        bool disabled = false;
        Waiting queue;
        bool listed = false;
        bool withheld = false;
    };

    struct Connection {
        int fd = -1;
        std::vector<std::byte> in;
        std::size_t in_used = 0;
        OutBuffer out;
        PeerKey peer{};
        std::int64_t accepted_ns = 0;
        bool waiting = true;
        bool silent = true;
        std::uint64_t serial = 0;
        bool counted_by_peer = false;
        bool awaiting_proxy = false;
        wire::Challenge challenge{};
        std::uint32_t session = 0;
        std::uint64_t last_client_seq = 0;
        std::int64_t heard_ns = 0;
        std::int64_t sent_ns = 0;
        std::int64_t close_by_ns = 0;
        bool closing = false;
        std::string_view closing_why;
        bool shut = false;
        bool logged_out = false;
        bool writing = false;
        bool dirty = false;
        bool dead = false;
        bool paused = false;
        std::uint16_t version = 0;
        std::uint16_t capabilities = 0;
        /// New messages queue behind a replay, so each number reaches the client once, in order.
        bool replaying = false;
        std::uint64_t replay_next = 0;
        std::uint64_t replay_end = 0;
    };

    struct Counters {
        std::atomic<std::uint64_t> connections{0};
        std::atomic<std::uint64_t> sessions_logged_in{0};
        std::atomic<std::uint64_t> accepted{0};
        std::atomic<std::uint64_t> logins{0};
        std::atomic<std::uint64_t> logins_refused{0};
        std::atomic<std::uint64_t> commands{0};
        std::atomic<std::uint64_t> refused{0};
        std::array<std::atomic<std::uint64_t>, kReasons> logins_refused_by{};
        std::array<std::atomic<std::uint64_t>, kReasons> refused_by{};
        std::atomic<std::uint64_t> throttled{0};
        std::atomic<std::uint64_t> state_requests{0};
        std::atomic<std::uint64_t> history_requests{0};
        std::atomic<std::uint64_t> messages{0};
        std::atomic<std::uint64_t> resent{0};
        std::atomic<std::uint64_t> resend_requests{0};
        std::atomic<std::uint64_t> disconnects{0};
        std::atomic<std::uint64_t> dropped_slow{0};
        std::atomic<std::uint64_t> turned_away{0};
        std::atomic<std::uint64_t> proxy_refused{0};
        std::atomic<std::uint64_t> evicted{0};
        std::atomic<std::uint64_t> silent_closed{0};
        std::atomic<std::uint64_t> cancels_on_disconnect{0};
        std::atomic<std::uint64_t> cancels_absent{0};
        std::atomic<std::uint64_t> cancels_unsent{0};
        std::atomic<std::uint64_t> kicked{0};
        std::atomic<std::uint64_t> send_buffer_bytes{0};
        std::atomic<std::uint64_t> commands_waiting{0};
        std::atomic<std::uint64_t> reads_held{0};
        std::atomic<std::uint64_t> answers_behind{0};
        std::atomic<std::uint64_t> withheld{0};
    };

    Loop(Gateway& owner, CorePort& the_core, std::uint64_t the_epoch, LoopNet* the_net)
        : gateway{&owner},
          core{&the_core},
          net{the_net},
          epoch{the_epoch},
          first_out{first_out_seq()},
          queue_size{std::max(owner.config_.session_queue, kLeastSessionQueue)},
          turn_size{std::max<std::size_t>(owner.config_.turn, 1)} {
        for (const SessionConfig& config : owner.config_.sessions) {
            add_session(config);
        }
        if (owner.config_.absent_cancel_ms > 0) {
            absent_due = now_ns() + owner.config_.absent_cancel_ms * kMs;
        }
        set_busy_slots();
    }

    void add_session(const SessionConfig& config) {
        Session session;
        session.config = config;
        session.next_out_seq = first_out;
        session.first_held = first_out;
        session.account = &accounts[config.account];
        sessions.emplace(config.id, std::move(session));
        // A session is in the turns at most once, so they never reallocate.
        turns.reserve(sessions.size());
        served.reserve(sessions.size());
    }

    void set_busy_slots() {
        const std::int64_t percent = gateway->busy_percent_.load(std::memory_order_relaxed);
        const std::int64_t ring = core->slots();
        busy_slots = percent > 0 ? std::max<std::int64_t>(ring * percent / 100, 1) : 0;
    }

    [[nodiscard]] bool overloaded() const {
        return busy_slots > 0 && core->in_flight() >= busy_slots;
    }

    void auth(std::string_view what,
              const Connection& c,
              std::uint32_t session,
              std::int64_t account,
              std::string_view reason,
              std::int64_t key = 0) const {
        if (!gateway->config_.on_auth) {
            return;
        }
        const std::string address = peer_text(c.peer);
        gateway->config_.on_auth(AuthEvent{.what = what,
                                           .session = session,
                                           .account = account,
                                           .address = address,
                                           .reason = reason,
                                           .key = key,
                                           .suppressed = 0});
    }

    void auth_refused(const Connection& c,
                      std::uint32_t session,
                      std::int64_t account,
                      std::string_view reason) {
        if (now - refusals_since >= kSecondNs) {
            tell_refusals_unlogged();
            refusals_since = now;
            refusals_told = 0;
        }
        if (refusals_told >= kRefusalsTold) {
            ++refusals_unlogged;
            return;
        }
        ++refusals_told;
        auth("session_login_refused", c, session, account, reason);
    }

    void tell_refusals_unlogged() {
        if (refusals_unlogged == 0) {
            return;
        }
        if (gateway->config_.on_auth) {
            gateway->config_.on_auth(
                AuthEvent{.what = "session_login_refusals_unlogged",
                          .session = 0,
                          .account = 0,
                          .address = {},
                          .reason = {},
                          .key = 0,
                          .suppressed = static_cast<std::int64_t>(refusals_unlogged)});
        }
        refusals_unlogged = 0;
    }

    ~Loop() {
        for (auto& [fd, connection] : connections) {
            close_fd(fd);
        }
        if (listen_fd >= 0) {
            ::close(listen_fd);
        }
        if (epoll_fd >= 0) {
            ::close(epoll_fd);
        }
    }

    Loop(const Loop&) = delete;
    Loop& operator=(const Loop&) = delete;

    bool listen(std::string& error) {
        epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
        if (epoll_fd < 0) {
            error = std::string{"epoll: "} + std::strerror(errno);
            return false;
        }
        listen_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (listen_fd < 0) {
            error = std::string{"socket: "} + std::strerror(errno);
            return false;
        }
        const int one = 1;
        ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(gateway->config_.port);
        if (::inet_pton(AF_INET, gateway->config_.address.c_str(), &address.sin_addr) != 1) {
            error = "gateway.address: not an IPv4 address: " + gateway->config_.address;
            return false;
        }
        if (::bind(listen_fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0
            || ::listen(listen_fd, 128) != 0) {
            error = "gateway: cannot listen on " + gateway->config_.address + ":"
                    + std::to_string(gateway->config_.port) + ": " + std::strerror(errno);
            return false;
        }
        socklen_t length = sizeof(address);
        ::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&address), &length);
        gateway->port_.store(ntohs(address.sin_port));
        watch(listen_fd, EPOLLIN);
        if (gateway->answers_.wake_fd() >= 0) {
            watch(gateway->answers_.wake_fd(), EPOLLIN);
        }
        return true;
    }

    void watch(int fd, std::uint32_t events) const {
        epoll_event event{};
        event.events = events;
        event.data.fd = fd;
        ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event);
    }

    void rewatch(int fd, std::uint32_t events) const {
        epoll_event event{};
        event.events = events;
        event.data.fd = fd;
        ::epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &event);
    }

    [[nodiscard]] static std::uint32_t interest(const Connection& c) {
        return (c.paused ? 0U : static_cast<std::uint32_t>(EPOLLIN))
               | (c.writing ? static_cast<std::uint32_t>(EPOLLOUT) : 0U);
    }

    void close_fd(int fd) const {
        if (net != nullptr) {
            net->closed(fd);
            return;
        }
        ::close(fd);
    }

    void run() {
        if (gateway->config_.cpu >= 0) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(static_cast<unsigned>(gateway->config_.cpu), &set);
            ::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set);
        }
        std::array<epoll_event, 64> events{};
        std::vector<Answer> taken;
        taken.reserve(kTakeAtOnce);
        std::int64_t next_timers = now_ns() + kTimerNs;
        bool listening = true;
        while (true) {
            const bool running = gateway->running_.load();
            if (!running) {
                if (listening) {
                    ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, listen_fd, nullptr);
                    ::close(listen_fd);
                    listen_fd = -1;
                    listening = false;
                }
                if ((gateway->answers_.empty() && nothing_to_send() && queued == 0)
                    || now_ns() >= gateway->linger_until_.load()) {
                    break;
                }
            }
            int timeout = 0;
            // Commands waiting for ring room are retried at once rather than after a sleep.
            if (!gateway->config_.spin && pending.empty() && queued == 0 && running) {
                timeout = gateway->answers_.sleep() ? static_cast<int>(kTimerNs / kMs) : 0;
            }
            const int n =
                ::epoll_wait(epoll_fd, events.data(), static_cast<int>(events.size()), timeout);
            if (timeout != 0) {
                gateway->answers_.awake();
            }
            now = now_ns();
            for (int i = 0; i < n; ++i) {
                const int fd = events[static_cast<std::size_t>(i)].data.fd;
                const std::uint32_t what = events[static_cast<std::size_t>(i)].events;
                if (fd == listen_fd) {
                    accept_all();
                } else if (fd == gateway->answers_.wake_fd()) {
                    gateway->answers_.drain_wake();
                } else if (const auto found = connections.find(fd); found != connections.end()) {
                    Connection& connection = *found->second;
                    if (connection.dead) {
                        continue;
                    }
                    if (connection.paused) {
                        // Not read while paused, but a hang-up still ends it.
                        if ((what & (EPOLLHUP | EPOLLERR)) != 0) {
                            end(connection, "closed_by_client");
                        }
                    } else if ((what & (EPOLLIN | EPOLLHUP | EPOLLERR)) != 0) {
                        read_from(connection);
                    }
                    if ((what & EPOLLOUT) != 0 && !connection.dead) {
                        connection.dirty = true;
                        dirty.push_back(fd);
                    }
                }
            }
            after_reads(taken);
            if (now >= next_timers) {
                timers();
                next_timers = now + kTimerNs;
            }
            bury();
        }
        for (auto& [fd, connection] : connections) {
            connection->dead = true;
            graves.push_back(fd);
        }
        bury();
    }

    void after_reads(std::vector<Answer>& taken) {
        submit_pending();
        if (queued == 0 && !gateway->taking_.load(std::memory_order_relaxed)) [[unlikely]] {
            // This thread submits nothing more from here, so stop_taking may return and the
            // node's drain covers everything the gateway gave the core.
            gateway->quiet_.store(true, std::memory_order_release);
        }
        weigh_answers_aside();
        taken.clear();
        gateway->answers_.take(taken, kTakeAtOnce);
        for (Answer& answer : taken) {
            deliver(answer.session, answer);
        }
        flush_dirty();
    }

    /// Past the limit orders and requests are refused until half is left; nothing spilled is lost.
    void weigh_answers_aside() {
        const std::size_t aside = gateway->answers_.aside();
        const std::size_t limit = std::max<std::size_t>(gateway->config_.answer_spill_limit, 1);
        if (!answers_behind) {
            if (aside >= limit) [[unlikely]] {
                answers_behind = true;
                bump(counters.answers_behind, 1);
            }
        } else if (aside <= limit / 2) {
            answers_behind = false;
        }
    }

    [[nodiscard]] bool nothing_to_send() const {
        return std::ranges::all_of(connections, [](const auto& entry) {
            const Connection& c = *entry.second;
            return c.dead || (c.out.empty() && (!c.replaying || c.closing));
        });
    }

    void accept_all() {
        while (true) {
            sockaddr_in from{};
            socklen_t size = sizeof(from);
            const int fd = ::accept4(listen_fd, reinterpret_cast<sockaddr*>(&from), &size,
                                     SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
                    // Out of descriptors: pause the listener, else it wakes the loop every time.
                    ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, listen_fd, nullptr);
                    accept_paused = true;
                }
                return;
            }
            admit(fd, ipv4_peer(from.sin_addr.s_addr));
        }
    }

    void admit(int fd, PeerKey peer) {
        // Behind a terminator, count the client once its PROXY header names it.
        const bool proxied = gateway->config_.proxy_protocol;
        if ((!proxied && waiting_from(peer) >= gateway->config_.waiting_per_address)
            || (waiting >= kMostWaiting && !evict_silent())) {
            close_fd(fd);
            bump(counters.turned_away, 1);
            return;
        }
        if (net == nullptr) {
            const int one = 1;
            ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        }
        auto connection = std::make_unique<Connection>();
        connection->fd = fd;
        connection->in.resize(kInputBytes);
        connection->peer = peer;
        connection->accepted_ns = now;
        connection->heard_ns = now;
        connection->sent_ns = now;
        connection->awaiting_proxy = proxied;
        connection->serial = ++admitted;
        silent_order.emplace_back(fd, connection->serial);
        ++waiting;
        Connection& c = *connections.emplace(fd, std::move(connection)).first->second;
        watch(fd, EPOLLIN);
        bump(counters.accepted, 1);
        counters.connections.store(connections.size(), std::memory_order_relaxed);
        if (!proxied) {
            let_in(c);
        }
    }

    /// The serial guards against a reused fd.
    [[nodiscard]] bool still_silent(const std::pair<int, std::uint64_t>& entry) const {
        const auto found = connections.find(entry.first);
        if (found == connections.end()) {
            return false;
        }
        const Connection& c = *found->second;
        return c.serial == entry.second && !c.dead && c.waiting && c.silent;
    }

    /// So idle connections cannot hold every waiting slot while clients that speak are turned away.
    bool evict_silent() {
        while (!silent_order.empty()) {
            const std::pair<int, std::uint64_t> entry = silent_order.front();
            silent_order.pop_front();
            if (still_silent(entry)) {
                Connection& c = *connections.at(entry.first);
                bump(counters.evicted, 1);
                end(c, "evicted");
                return true;
            }
        }
        return false;
    }

    /// A lookup, so a turned-away peer leaves no entry.
    [[nodiscard]] std::size_t waiting_from(const PeerKey& peer) const {
        const auto found = waiting_by_peer.find(peer);
        return found != waiting_by_peer.end() ? found->second : 0;
    }

    void let_in(Connection& c) {
        ++waiting_by_peer[c.peer];
        c.counted_by_peer = true;
        std::size_t filled = 0;
        while (filled < c.challenge.nonce.size()) {
            const ssize_t got = ::getrandom(c.challenge.nonce.data() + filled,
                                            c.challenge.nonce.size() - filled, 0);
            if (got < 0 && errno != EINTR) {
                end(c, "no_random");
                return;
            }
            filled += got > 0 ? static_cast<std::size_t>(got) : 0;
        }
        send(c, frame_of(c.challenge));
    }

    bool take_proxy_header(Connection& c) {
        const ProxyHeader header = read_proxy_header({c.in.data(), c.in_used});
        if (header.kind == ProxyHeader::Kind::MORE && header.length <= c.in.size()) {
            return false;
        }
        if (header.kind != ProxyHeader::Kind::CLIENT && header.kind != ProxyHeader::Kind::LOCAL) {
            bump(counters.proxy_refused, 1);
            end(c, "proxy_refused");
            return false;
        }
        if (header.kind == ProxyHeader::Kind::CLIENT) {
            c.peer = header.peer;
        }
        c.awaiting_proxy = false;
        std::memmove(c.in.data(), c.in.data() + header.length, c.in_used - header.length);
        c.in_used -= header.length;
        if (waiting_from(c.peer) >= gateway->config_.waiting_per_address) {
            bump(counters.turned_away, 1);
            end(c, "turned_away");
            return false;
        }
        let_in(c);
        return !c.dead;
    }

    void stop_waiting(Connection& c) {
        if (!c.waiting) {
            return;
        }
        c.waiting = false;
        --waiting;
        if (!c.counted_by_peer) {
            return;
        }
        c.counted_by_peer = false;
        if (const auto found = waiting_by_peer.find(c.peer); found != waiting_by_peer.end()) {
            if (--found->second == 0) {
                waiting_by_peer.erase(found);
            }
        }
    }

    void read_from(Connection& c) {
        const ssize_t got = ::recv(c.fd, c.in.data() + c.in_used, c.in.size() - c.in_used, 0);
        if (got == 0 || (got < 0 && errno != EAGAIN && errno != EINTR)) {
            end(c, got == 0 ? "closed_by_client" : "read_error");
            return;
        }
        if (got < 0) {
            return;
        }
        take_bytes(c, static_cast<std::size_t>(got));
    }

    void take_bytes(Connection& c, std::size_t got) {
        c.heard_ns = now;
        c.silent = false;
        if (c.closing) {
            c.in_used = 0;
            return;
        }
        c.in_used += got;
        if (c.awaiting_proxy && !take_proxy_header(c)) {
            return;
        }
        take_frames(c);
    }

    /// Pauses on a full session queue, so the client waits rather than having commands refused.
    void take_frames(Connection& c) {
        std::size_t at = 0;
        while (!c.closing && !c.dead) {
            const std::span<const std::byte> rest{c.in.data() + at, c.in_used - at};
            const wire::Next next = wire::next_frame(rest);
            if (next.kind == wire::Next::Kind::MALFORMED || next.length > kMostClientFrame) {
                malformed(c); // nothing a client sends is that long
                break;
            }
            if (next.kind == wire::Next::Kind::MORE) {
                break;
            }
            if (queued > 0 && c.session != 0 && full(sessions.at(c.session))) [[unlikely]] {
                hold_back(c);
                break;
            }
            handle(c, rest.first(next.length));
            at += next.length;
        }
        if (at > 0 && !c.dead) {
            std::memmove(c.in.data(), c.in.data() + at, c.in_used - at);
            c.in_used -= at;
        }
    }

    /// One slot stays free for the disconnect cancel.
    [[nodiscard]] bool full(const Session& s) const { return s.queue.size + 1 >= queue_size; }

    void hold_back(Connection& c) {
        c.paused = true;
        held_back.push_back(c.fd);
        bump(counters.reads_held, 1);
        rewatch(c.fd, interest(c));
    }

    void resume_held() {
        if (held_back.empty()) {
            return;
        }
        resuming.swap(held_back);
        const bool taking = gateway->taking_.load(std::memory_order_relaxed);
        for (const int fd : resuming) {
            const auto found = connections.find(fd);
            if (found == connections.end() || found->second->dead || !found->second->paused) {
                continue;
            }
            Connection& c = *found->second;
            if (taking && c.session != 0 && sessions.at(c.session).queue.size > queue_size / 2) {
                held_back.push_back(fd);
                continue;
            }
            c.paused = false;
            c.heard_ns = now; // its silence while held was the gateway's
            rewatch(fd, interest(c));
            take_frames(c);
        }
        resuming.clear();
    }

    [[nodiscard]] bool holds_none_alive() const {
        return std::ranges::none_of(held_back, [this](int fd) {
            const auto found = connections.find(fd);
            return found != connections.end() && !found->second->dead && found->second->paused;
        });
    }

    void handle(Connection& c, std::span<const std::byte> frame) {
        const auto type = static_cast<wire::Type>(wire::header_of(frame.data()).type);
        switch (type) {
        case wire::Type::LOGIN:
            if (const auto login = wire::as<wire::Login>(frame); login && c.session == 0) {
                on_login(c, *login);
            } else {
                malformed(c);
            }
            return;
        case wire::Type::HEARTBEAT:
            if (!wire::as<wire::Heartbeat>(frame)) {
                malformed(c);
            }
            return;
        default:
            break;
        }
        if (c.session == 0) {
            // Anything else needs a session. Its number is not read: it may not be one.
            if (is_known(type)) {
                send(c, frame_of(wire::Ack{
                            .result = static_cast<std::int32_t>(GatewayResult::NOT_LOGGED_IN),
                            .time = wall_ns()}));
                count_refusal(GatewayResult::NOT_LOGGED_IN);
                auth_refused(c, 0, 0, "not_logged_in");
                close_after_sending(c, "not_logged_in");
            } else {
                malformed(c);
            }
            return;
        }
        Session& s = sessions.at(c.session);
        switch (type) {
        case wire::Type::LOGOUT:
            if (!wire::as<wire::Logout>(frame)) {
                malformed(c);
                return;
            }
            // A replay in progress stops at the last message actually sent.
            send(c, frame_of(wire::LoggedOut{.out_seq = last_sent(c, s)}));
            c.logged_out = true;
            auth("session_logout", c, s.config.id, s.config.account, {});
            close_after_sending(c, "logout");
            return;
        case wire::Type::RESEND:
            if (const auto resend = wire::as<wire::Resend>(frame)) {
                bump(counters.resend_requests, 1);
                replay(c, s, std::max(resend->from, s.first_held));
            } else {
                malformed(c);
            }
            return;
        case wire::Type::NEW_ORDER:
            take<wire::NewOrder>(c, s, frame);
            return;
        case wire::Type::CANCEL:
            take<wire::Cancel>(c, s, frame);
            return;
        case wire::Type::MOVE:
            take<wire::Move>(c, s, frame);
            return;
        case wire::Type::REDUCE:
            take<wire::Reduce>(c, s, frame);
            return;
        case wire::Type::REPLACE:
            take<wire::Replace>(c, s, frame);
            return;
        case wire::Type::INCREASE:
            take<wire::Increase>(c, s, frame);
            return;
        case wire::Type::CANCEL_ALL:
            take<wire::CancelAll>(c, s, frame);
            return;
        case wire::Type::STATE_REQUEST:
            request<wire::StateRequest>(c, s, frame);
            return;
        case wire::Type::HISTORY_REQUEST:
            request<wire::HistoryRequest>(c, s, frame);
            return;
        default:
            malformed(c);
            return;
        }
    }

    [[nodiscard]] static bool is_known(wire::Type type) {
        switch (type) {
        case wire::Type::LOGOUT:
        case wire::Type::RESEND:
        case wire::Type::NEW_ORDER:
        case wire::Type::CANCEL:
        case wire::Type::MOVE:
        case wire::Type::REDUCE:
        case wire::Type::REPLACE:
        case wire::Type::INCREASE:
        case wire::Type::CANCEL_ALL:
        case wire::Type::STATE_REQUEST:
        case wire::Type::HISTORY_REQUEST:
            return true;
        default:
            return false;
        }
    }

    void count_refusal(GatewayResult why) {
        bump(counters.refused, 1);
        bump(counters.refused_by[reason_of(why)], 1);
    }

    void malformed(Connection& c) {
        send(c, frame_of(wire::Ack{.result = static_cast<std::int32_t>(GatewayResult::MALFORMED),
                                   .time = wall_ns()}));
        count_refusal(GatewayResult::MALFORMED);
        if (c.session == 0 && c.waiting) {
            auth_refused(c, 0, 0, "malformed");
        }
        close_after_sending(c, "malformed");
    }

    void on_login(Connection& c, const wire::Login& login) {
        const auto refuse = [&](GatewayResult why, std::string_view reason, std::int64_t account) {
            send(c, frame_of(wire::LoginRejected{.result = static_cast<std::int32_t>(why),
                                                 .newest = wire::kVersion,
                                                 .oldest = wire::kOldestVersion}));
            bump(counters.logins_refused, 1);
            bump(counters.logins_refused_by[reason_of(why)], 1);
            // The log tells an unknown session from a wrong key; the client is told neither.
            auth_refused(c, login.session, account, reason);
            close_after_sending(c, reason);
        };
        if (login.version < wire::kOldestVersion || login.version > wire::kVersion) {
            refuse(GatewayResult::VERSION, "version", 0);
            return;
        }
        // Both keys are checked even for an unknown session, so timing reveals nothing.
        const auto found = sessions.find(login.session);
        const bool known = found != sessions.end();
        wire::Key first{};
        wire::Key second{};
        bool has_second = false;
        if (known) {
            first = found->second.config.key;
            if (found->second.config.second_key.has_value()) {
                second = *found->second.config.second_key;
                has_second = true;
            }
        }
        const bool by_first =
            wire::login_proven(first, c.challenge, login.session, login.last_seen, login.proof);
        const bool by_second =
            wire::login_proven(second, c.challenge, login.session, login.last_seen, login.proof)
            && has_second;
        if (!known) {
            refuse(GatewayResult::LOGIN_REFUSED, "unknown_session", 0);
            return;
        }
        Session& s = found->second;
        if (s.disabled) {
            refuse(GatewayResult::LOGIN_REFUSED, "disabled", s.config.account);
            return;
        }
        if (!by_first && !by_second) {
            refuse(GatewayResult::LOGIN_REFUSED, "wrong_key", s.config.account);
            return;
        }
        if (s.fd >= 0) {
            refuse(GatewayResult::SESSION_BUSY, "session_busy", s.config.account);
            return;
        }
        c.session = login.session;
        c.last_client_seq = 0;
        c.version = login.version;
        c.capabilities = static_cast<std::uint16_t>(login.capabilities & wire::kKnownCapabilities);
        stop_waiting(c);
        s.fd = c.fd;
        s.logged_in_since_start = true;
        bump(counters.logins, 1);
        counters.sessions_logged_in.fetch_add(1, std::memory_order_relaxed);
        auth("session_login", c, s.config.id, s.config.account, {}, by_first ? 1 : 2);
        // A `last_seen` beyond this start's or from an earlier start: what came between is gone.
        std::uint32_t flags = std::uint32_t{c.capabilities} << wire::kCapabilitiesShift;
        std::uint64_t from = login.last_seen == 0 ? first_out : login.last_seen + 1;
        if (login.last_seen >= s.next_out_seq || from < s.first_held) {
            flags |= wire::kLoginGap;
            from = s.first_held;
        }
        send(c, frame_of(wire::LoginAccepted{.epoch = epoch,
                                             .session = login.session,
                                             .flags = flags,
                                             .next_out_seq = s.next_out_seq,
                                             .replay_from = from}));
        replay(c, s, from);
    }

    /// Paced by the send buffer, so a window larger than the buffer does not drop the client.
    void replay(Connection& c, Session& s, std::uint64_t from) {
        if (c.dead || c.closing) {
            return;
        }
        if (c.replaying) {
            c.replay_next = std::min(c.replay_next, from);
        } else if (from < s.next_out_seq) {
            c.replaying = true;
            c.replay_next = from;
        } else {
            return;
        }
        c.replay_end = s.next_out_seq;
        replay_more(c);
        mark_dirty(c);
    }

    /// A client so slow that its next message is no longer held is dropped.
    void replay_more(Connection& c) {
        if (!c.replaying || c.dead || c.closing) {
            return;
        }
        const Session& s = sessions.at(c.session);
        if (c.replay_next < s.first_held) {
            bump(counters.dropped_slow, 1);
            end(c, "slow_client");
            return;
        }
        const std::size_t limit = gateway->config_.send_buffer_kb * 1024;
        while (c.replay_next < s.next_out_seq) {
            Answer copy = s.held[c.replay_next % s.held.size()];
            if (!c.out.empty() && c.out.unsent_bytes() + copy.length > limit) {
                return;
            }
            if (c.replay_next < c.replay_end) {
                std::uint16_t flags = 0;
                std::memcpy(&flags, copy.frame.data() + kFlagsAt, sizeof(flags));
                flags |= wire::kSentAgain;
                std::memcpy(copy.frame.data() + kFlagsAt, &flags, sizeof(flags));
                bump(counters.resent, 1);
            }
            c.out.append(copy.frame.data(), copy.length);
            ++c.replay_next;
        }
        c.replaying = false;
    }

    [[nodiscard]] static std::uint64_t last_sent(const Connection& c, const Session& s) {
        return c.replaying ? c.replay_next - 1 : s.next_out_seq - 1;
    }

    void mark_dirty(Connection& c) {
        if (!c.dead && !c.dirty) {
            c.dirty = true;
            dirty.push_back(c.fd);
        }
    }

    template <class M>
    void take(Connection& c, Session& s, std::span<const std::byte> frame) {
        const std::optional<M> message = wire::as<M>(frame);
        if (!message) {
            malformed(c);
            return;
        }
        const std::uint64_t client_seq = message->client_seq;
        std::int64_t order_id = 0;
        if constexpr (std::is_same_v<M, wire::NewOrder>) {
            if (message->cl_ord_id >= 1 && message->cl_ord_id <= wire::kMaxClientOrderId) {
                order_id = wire::order_id_of(s.config.id, message->cl_ord_id);
            }
        } else if constexpr (!std::is_same_v<M, wire::CancelAll>) {
            order_id = message->order_id;
        }
        if (client_seq <= c.last_client_seq
            || client_seq > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
            refuse(s, client_seq, order_id, GatewayResult::SEQUENCE);
            return;
        }
        c.last_client_seq = client_seq;
        constexpr bool kCancel = std::is_same_v<M, wire::Cancel>
                                 || std::is_same_v<M, wire::CancelAll>
                                 || std::is_same_v<M, wire::Reduce>;
        if (!permitted(s.config.role, kCancel)) {
            refuse(s, client_seq, order_id, GatewayResult::NOT_PERMITTED);
            return;
        }
        if (!gateway->taking_.load(std::memory_order_relaxed)) {
            refuse(s, client_seq, order_id, GatewayResult::NOT_SERVING);
            return;
        }
        if constexpr (!kCancel) {
            // Refused at once rather than queued; cancels still go, as they shed load.
            if (overloaded() || answers_behind) {
                refuse(s, client_seq, order_id, GatewayResult::OVERLOADED);
                return;
            }
        }
        if (!take_token(s, kCancel)) {
            bump(counters.throttled, 1);
            deliver(s.config.id, frame_of(wire::Ack{
                                     .client_seq = client_seq,
                                     .order_id = order_id,
                                     .result = static_cast<std::int32_t>(GatewayResult::THROTTLED),
                                     .time = wall_ns(),
                                     .account = s.config.account}));
            return;
        }
        if constexpr (std::is_same_v<M, wire::NewOrder>) {
            if (message->expire_time != 0 && !gateway->config_.expiry) {
                refuse(s, client_seq, order_id, GatewayResult::FIELD);
                return;
            }
        }
        OrderCommand cmd{};
        cmd.uid = s.config.account;
        cmd.timestamp = wall_ns();
        cmd.session_id = static_cast<std::int32_t>(s.config.id);
        cmd.client_seq = static_cast<std::int64_t>(client_seq);
        cmd.order_id = order_id;
        if (!fill(cmd, *message)) {
            refuse(s, client_seq, order_id, GatewayResult::FIELD);
            return;
        }
        enqueue(s, cmd);
    }

    /// Sent through the core, so it is answered in order with the session's commands.
    template <class M>
    void request(Connection& c, Session& s, std::span<const std::byte> frame) {
        const std::optional<M> message = wire::as<M>(frame);
        if (!message) {
            malformed(c);
            return;
        }
        constexpr bool kState = std::is_same_v<M, wire::StateRequest>;
        constexpr std::uint8_t kKind = kState ? wire::kStateAnswer : wire::kHistoryAnswer;
        const auto refuse_request = [&](GatewayResult why) {
            // A throttled request is counted as a throttled command is: not among the refusals.
            if (why != GatewayResult::THROTTLED) {
                count_refusal(why);
            }
            deliver(s.config.id,
                    frame_of(wire::RequestDone{.request = message->request,
                                               .result = static_cast<std::int32_t>(why),
                                               .kind = kKind,
                                               .time = wall_ns()}),
                    true);
        };
        // A drop-copy session follows accounts; it has no account of its own to show.
        if (kState && s.config.drop_copy()) {
            refuse_request(GatewayResult::NOT_PERMITTED);
            return;
        }
        if (s.request.open) {
            refuse_request(GatewayResult::BUSY);
            return;
        }
        if (!gateway->taking_.load(std::memory_order_relaxed)) {
            refuse_request(GatewayResult::NOT_SERVING);
            return;
        }
        if (answers_behind) {
            // A request has many answers: add none while far behind.
            refuse_request(GatewayResult::OVERLOADED);
            return;
        }
        if (!take_token(s, false)) {
            bump(counters.throttled, 1);
            refuse_request(GatewayResult::THROTTLED);
            return;
        }
        OrderCommand cmd{};
        cmd.session_id = static_cast<std::int32_t>(s.config.id);
        cmd.timestamp = wall_ns();
        if constexpr (kState) {
            // One frame: engines hold no state across frames. Negative cookies aren't the core's.
            const std::vector<core::BinaryFrame> frames =
                core::split_into_frames(core::pack_payload(core::serialize(core::ReportQuery{
                    .type = core::ReportType::SINGLE_USER_REPORT, .uid = s.config.account})));
            if (frames.size() != 1) {
                refuse_request(GatewayResult::FIELD);
                return;
            }
            cmd.command = OrderCommandType::BINARY_DATA_QUERY;
            next_cookie = next_cookie % 0x3FFF'FFFF + 1;
            cmd.user_cookie = -next_cookie;
            cmd.symbol = -1; // the transfer's last frame
            cmd.order_id = frames[0].words[0];
            cmd.price = frames[0].words[1];
            cmd.reserve_bid_price = frames[0].words[2];
            cmd.size = frames[0].words[3];
            cmd.uid = frames[0].words[4];
            bump(counters.state_requests, 1);
        } else {
            cmd.command = OrderCommandType::NOP;
            cmd.user_cookie = kHistoryCookie;
            cmd.price = message->since;
            bump(counters.history_requests, 1);
        }
        s.request = OpenRequest{.open = true,
                                .id = message->request,
                                .kind = kKind,
                                .symbol = wire::kEverySymbol,
                                .count = 0};
        if constexpr (kState) {
            s.request.symbol = message->symbol;
        }
        enqueue(s, cmd);
    }

    [[nodiscard]] static bool side_of(std::uint8_t code, core::OrderAction& side) {
        if (code > 1) {
            return false;
        }
        side = code == wire::kBid ? core::OrderAction::BID : core::OrderAction::ASK;
        return true;
    }

    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::NewOrder& m) {
        cmd.command = OrderCommandType::PLACE_ORDER;
        const auto type = core::from_code<core::OrderType>(static_cast<std::int8_t>(m.type));
        const auto stp =
            core::from_code<core::SelfTradePrevention>(static_cast<std::int8_t>(m.stp));
        // Bit 0 post-only, bits 1-4 core::order_flags; the core judges whether they fit the order.
        if (cmd.order_id == 0 || !type || !stp || m.post_only > wire::kNewOrderInstructionsMax
            || !side_of(m.side, cmd.action)) {
            return false;
        }
        cmd.symbol = m.symbol;
        cmd.order_type = *type;
        cmd.stp = *stp;
        cmd.post_only = (m.post_only & 1U) != 0;
        cmd.order_flags = static_cast<std::uint8_t>(m.post_only >> 1U);
        cmd.price = m.price;
        cmd.size = m.size;
        cmd.reserve_bid_price = m.reserve_price != 0 ? m.reserve_price : m.price;
        cmd.display_size = m.display_size;
        cmd.stop_price = m.stop_price;
        cmd.expire_time = m.expire_time;
        return true;
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::Cancel& m) {
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.symbol = m.symbol;
        return true;
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::Move& m) {
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.symbol = m.symbol;
        cmd.price = m.price;
        return true;
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::Reduce& m) {
        cmd.command = OrderCommandType::REDUCE_ORDER;
        cmd.symbol = m.symbol;
        cmd.size = m.size;
        return true;
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::Replace& m) {
        cmd.command = OrderCommandType::REPLACE_ORDER;
        cmd.symbol = m.symbol;
        cmd.price = m.price;
        cmd.size = m.size_change;
        cmd.reserve_bid_price = m.reserve_price;
        return side_of(m.side, cmd.action);
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::Increase& m) {
        cmd.command = OrderCommandType::INCREASE_ORDER;
        cmd.symbol = m.symbol;
        cmd.size = m.size;
        cmd.reserve_bid_price = m.reserve_price;
        return side_of(m.side, cmd.action);
    }
    [[nodiscard]] static bool fill(OrderCommand& cmd, const wire::CancelAll& m) {
        if (m.symbol == wire::kEverySymbol) {
            cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
        } else {
            cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
            cmd.symbol = m.symbol;
        }
        return true;
    }

    void refuse(Session& s, std::uint64_t client_seq, std::int64_t order_id, GatewayResult why) {
        count_refusal(why);
        deliver(s.config.id, frame_of(wire::Ack{.client_seq = client_seq,
                                                .order_id = order_id,
                                                .result = static_cast<std::int32_t>(why),
                                                .time = wall_ns(),
                                                .account = s.config.account}));
    }

    void not_taken(const OrderCommand& cmd) {
        if (gateway_own(cmd)) {
            // The next run's `absent_cancel_ms` covers the session.
            bump(counters.cancels_unsent, 1);
            return;
        }
        if (cmd.session_id < 0) {
            return;
        }
        const auto found = sessions.find(static_cast<std::uint32_t>(cmd.session_id));
        if (found == sessions.end()) {
            return;
        }
        Session& s = found->second;
        if (core::client_may_send(cmd.command)) {
            refuse(s, static_cast<std::uint64_t>(cmd.client_seq), cmd.order_id,
                   GatewayResult::NOT_SERVING);
            return;
        }
        count_refusal(GatewayResult::NOT_SERVING);
        deliver(s.config.id,
                frame_of(wire::RequestDone{
                    .request = s.request.id,
                    .result = static_cast<std::int32_t>(GatewayResult::NOT_SERVING),
                    .kind = s.request.kind,
                    .time = wall_ns()}),
                true);
        s.request.open = false;
    }

    [[nodiscard]] bool take_from(Bucket& bucket, std::int64_t rate, std::int64_t burst) const {
        if (rate <= 0) {
            return true;
        }
        const double most = static_cast<double>(burst > 0 ? burst : rate);
        if (bucket.refilled_ns == 0) {
            bucket.tokens = most;
            bucket.refilled_ns = now;
        }
        const double earned =
            static_cast<double>(now - bucket.refilled_ns) * 1e-9 * static_cast<double>(rate);
        bucket.tokens = std::min(most, bucket.tokens + earned);
        bucket.refilled_ns = now;
        if (bucket.tokens < 1.0) {
            return false;
        }
        bucket.tokens -= 1.0;
        return true;
    }

    /// The session's token is refunded if the account's bucket has none.
    [[nodiscard]] bool take_token(Session& s, bool cancel) const {
        const GatewayConfig& g = gateway->config_;
        Bucket& own = cancel ? s.cancels : s.orders;
        if (!take_from(own, s.config.rate, s.config.burst)) {
            return false;
        }
        if (s.account == nullptr) {
            return true;
        }
        const bool taken =
            cancel ? take_from(s.account->cancels, g.account_cancel_rate, g.account_cancel_burst)
                   : take_from(s.account->orders, g.account_order_rate, g.account_order_burst);
        if (!taken && s.config.rate > 0) {
            own.tokens += 1.0;
        }
        return taken;
    }

    /// Behind the session's queue when it has one, so nothing overtakes what the session sent.
    void enqueue(Session& s, const OrderCommand& cmd) {
        if (queued == 0) [[likely]] {
            pending.push_back(cmd);
            pending_of.push_back(&s);
            return;
        }
        wait_in_queue(s, cmd);
    }

    void wait_in_queue(Session& s, const OrderCommand& cmd) {
        s.queue.push(cmd, queue_size);
        ++queued;
        if (!s.listed) {
            s.listed = true;
            turns.push_back(&s);
        }
    }

    /// The room is recomputed (two loads) only when short: once in many thousands at venue rates.
    [[nodiscard]] bool room_for(std::size_t n) {
        const auto want = static_cast<std::int64_t>(n);
        if (room < want) {
            room = core->slots() - core->in_flight();
        }
        if (room < want) {
            return false;
        }
        room -= want;
        return true;
    }

    /// On a full ring sessions take turns: the thread never blocks, no session crowds out the rest.
    void submit_pending() {
        if (queued == 0) [[likely]] {
            // No live connection is held: one is held only while its queue is above half, every
            // drain resumes the held, and cut() runs only once the session's connection ended.
            assert(holds_none_alive());
            if (pending.empty()) {
                return;
            }
            if (room_for(pending.size())) [[likely]] {
                submit_runs();
                return;
            }
            for (std::size_t i = 0; i < pending.size(); ++i) {
                wait_in_queue(*pending_of[i], pending[i]);
            }
            pending.clear();
            pending_of.clear();
        }
        serve_queues();
    }

    void serve_queues() {
        if (queued == 0) {
            resume_held();
            return;
        }
        if (!gateway->taking_.load(std::memory_order_relaxed)) {
            refuse_queued();
            if (queued == 0) {
                return;
            }
            // Only the gateway's own cancels are left: they still go until the stop gives up.
            if (gateway->sealed_.load(std::memory_order_relaxed)) [[unlikely]] {
                drop_own_queued();
                return;
            }
        }
        if (room < static_cast<std::int64_t>(queued)) {
            room = core->slots() - core->in_flight();
        }
        if (room <= 0) {
            return;
        }
        std::size_t left = std::min(queued, static_cast<std::size_t>(room));
        room -= static_cast<std::int64_t>(left);
        if (left == queued) {
            for (Session* s : turns) {
                take_queued(*s, s->queue.size);
                s->listed = false;
            }
            turns.clear();
            left = 0;
        }
        while (left > 0 && !turns.empty()) {
            served.clear();
            std::size_t i = 0;
            for (; i < turns.size() && left > 0; ++i) {
                Session& s = *turns[i];
                const std::size_t n = std::min({turn_size, s.queue.size, left});
                take_queued(s, n);
                left -= n;
                if (s.queue.empty()) {
                    s.listed = false;
                } else {
                    served.push_back(&s);
                }
            }
            // Sessions not reached go first next time, then those served.
            turns.erase(turns.begin(), turns.begin() + static_cast<std::ptrdiff_t>(i));
            turns.insert(turns.end(), served.begin(), served.end());
        }
        submit_runs();
        resume_held();
    }

    void take_queued(Session& s, std::size_t n) {
        for (std::size_t k = 0; k < n; ++k) {
            pending.push_back(s.queue.front());
            pending_of.push_back(&s);
            s.queue.pop();
        }
        queued -= n;
    }

    void refuse_queued() {
        // Pop before answering: an answer may end its connection, which can cut this same queue.
        for (std::size_t t = 0; t < turns.size(); ++t) {
            Session& s = *turns[t];
            for (std::size_t n = s.queue.size; n > 0 && !s.queue.empty(); --n) {
                const OrderCommand cmd = s.queue.front();
                s.queue.pop();
                if (gateway_own(cmd)) {
                    s.queue.push(cmd, queue_size);
                    continue;
                }
                --queued;
                refuse_unsent(s, cmd, GatewayResult::NOT_SERVING);
            }
        }
        std::size_t kept = 0;
        for (Session* s : turns) {
            if (s->queue.empty()) {
                s->listed = false;
            } else {
                turns[kept++] = s;
            }
        }
        turns.resize(kept);
        resume_held();
    }

    /// Queued own cancels are dropped; the next run's `absent_cancel_ms` covers those sessions.
    void drop_own_queued() {
        for (Session* s : turns) {
            while (!s->queue.empty()) {
                s->queue.pop();
                bump(counters.cancels_unsent, 1);
            }
            s->listed = false;
        }
        turns.clear();
        queued = 0;
        resume_held();
    }

    /// Cancels on disconnect or for absent sessions carry session 0.
    [[nodiscard]] static bool gateway_own(const OrderCommand& cmd) { return cmd.session_id == 0; }

    /// An own cancel reaches here only via cut(), which queues a replacement.
    void refuse_unsent(Session& s, const OrderCommand& cmd, GatewayResult why) {
        if (cmd.client_seq > 0) {
            refuse(s, static_cast<std::uint64_t>(cmd.client_seq), cmd.order_id, why);
            return;
        }
        if (cmd.session_id == static_cast<std::int32_t>(s.config.id)) {
            count_refusal(why);
            deliver(s.config.id,
                    frame_of(wire::RequestDone{.request = s.request.id,
                                               .result = static_cast<std::int32_t>(why),
                                               .kind = s.request.kind,
                                               .time = wall_ns()}),
                    true);
            s.request.open = false;
        }
    }

    /// Unsent commands are refused, so the account's cancel is not followed by its own orders.
    void cut(Session& s) {
        std::size_t kept = 0;
        for (std::size_t i = 0; i < pending.size(); ++i) {
            if (pending_of[i] == &s) {
                refuse_unsent(s, pending[i], GatewayResult::DISCONNECTED);
                continue;
            }
            pending[kept] = pending[i];
            pending_of[kept] = pending_of[i];
            ++kept;
        }
        pending.resize(kept);
        pending_of.resize(kept);
        while (!s.queue.empty()) {
            refuse_unsent(s, s.queue.front(), GatewayResult::DISCONNECTED);
            s.queue.pop();
            --queued;
        }
    }

    void submit_runs() {
        std::size_t at = 0;
        while (at < pending.size()) {
            // Client and service runs alternate in order, so a request follows what came before.
            const bool client = core::client_may_send(pending[at].command);
            std::size_t n = 1;
            while (n < gateway->config_.batch && at + n < pending.size()
                   && core::client_may_send(pending[at + n].command) == client) {
                ++n;
            }
            const std::span<const OrderCommand> run{pending.data() + at, n};
            if (core->submit(run, client) < 0) [[unlikely]] {
                // Answering may end a connection, which adds to `pending`: take them out first.
                const std::vector<OrderCommand> rest(
                    pending.begin() + static_cast<std::ptrdiff_t>(at), pending.end());
                pending.clear();
                pending_of.clear();
                for (const OrderCommand& cmd : rest) {
                    not_taken(cmd);
                }
                return;
            }
            if (client) {
                bump(counters.commands, n);
            }
            at += n;
        }
        pending.clear();
        pending_of.clear();
    }

    void deliver(std::uint32_t session_id, Answer answer, bool own = false) {
        const auto found = sessions.find(session_id);
        if (found == sessions.end()) {
            return;
        }
        Session& s = found->second;
        if (!belongs(s, answer)) [[unlikely]] {
            withhold(s, answer);
            return;
        }
        if (const auto type = static_cast<wire::Type>(wire::header_of(answer.frame.data()).type);
            !own && answers_request(type)) {
            if (type == wire::Type::ORDER_STATUS && s.request.symbol != wire::kEverySymbol
                && wire::body_of<wire::OrderStatus>(answer.frame.data()).symbol
                       != s.request.symbol) {
                return;
            }
            std::memcpy(answer.frame.data() + kRequestAt, &s.request.id, sizeof(s.request.id));
            if (type != wire::Type::REQUEST_DONE) {
                ++s.request.count;
            } else {
                if (s.request.kind == wire::kStateAnswer) {
                    std::memcpy(answer.frame.data() + sizeof(wire::Header)
                                    + offsetof(wire::RequestDone, count),
                                &s.request.count, sizeof(s.request.count));
                }
                s.request.open = false;
            }
        }
        const std::uint64_t out_seq = s.next_out_seq++;
        std::memcpy(answer.frame.data() + kOutSeqAt, &out_seq, sizeof(out_seq));
        if (s.held.empty()) {
            s.held.resize(std::max<std::size_t>(gateway->config_.resend_messages, 1));
        }
        s.held[out_seq % s.held.size()] = answer;
        if (out_seq - s.first_held >= s.held.size()) {
            s.first_held = out_seq - s.held.size() + 1;
        }
        bump(counters.messages, 1);
        if (s.fd >= 0) {
            if (const auto c = connections.find(s.fd); c != connections.end() && !c->second->dead) {
                if (c->second->replaying) {
                    mark_dirty(*c->second);
                } else {
                    send(*c->second, answer);
                }
            }
        }
    }

    /// A session id reassigned across a restart still names the old account's resting orders.
    [[nodiscard]] static bool belongs(const Session& s, const Answer& answer) {
        if (s.config.drop_copy() && s.config.account == 0) {
            return true;
        }
        const std::int64_t account = account_of(answer);
        return account == 0 || account == s.config.account;
    }

    void withhold(Session& s, const Answer& answer) {
        bump(counters.withheld, 1);
        if (s.withheld) {
            return;
        }
        s.withheld = true;
        if (gateway->config_.on_auth) {
            const std::string reason =
                "messages of account " + std::to_string(account_of(answer)) + " withheld";
            gateway->config_.on_auth(AuthEvent{.what = "session_account_changed",
                                               .session = s.config.id,
                                               .account = s.config.account,
                                               .address = {},
                                               .reason = reason,
                                               .key = 0,
                                               .suppressed = 0});
        }
    }

    void send(Connection& c, const Answer& answer) {
        if (c.dead) {
            return;
        }
        c.out.append(answer.frame.data(), answer.length);
        if (c.out.unsent_bytes() > gateway->config_.send_buffer_kb * 1024) {
            // A client that does not read is dropped; the core is not held for it.
            bump(counters.dropped_slow, 1);
            end(c, "slow_client");
            return;
        }
        if (!c.dirty) {
            c.dirty = true;
            dirty.push_back(c.fd);
        }
    }

    void flush_dirty() {
        for (const int fd : dirty) {
            const auto found = connections.find(fd);
            if (found == connections.end() || found->second->dead) {
                continue;
            }
            flush(*found->second);
        }
        dirty.clear();
    }

    void flush(Connection& c) {
        c.dirty = false;
        bool blocked = false;
        while (!blocked) {
            replay_more(c);
            if (c.dead) {
                return;
            }
            while (!c.out.empty()) {
                const std::span<const std::byte> unsent = c.out.unsent();
                ssize_t sent = 0;
                if (net == nullptr) [[likely]] {
                    sent = ::send(c.fd, unsent.data(), unsent.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
                } else {
                    sent = static_cast<ssize_t>(net->write(c.fd, unsent));
                    if (sent == 0) {
                        errno = EAGAIN;
                        sent = -1;
                    }
                }
                if (sent < 0) {
                    if (errno == EAGAIN) { // EWOULDBLOCK on Linux
                        blocked = true;
                        break;
                    }
                    if (errno == EINTR) {
                        continue;
                    }
                    end(c, "write_error");
                    return;
                }
                c.out.sent(static_cast<std::size_t>(sent));
                c.sent_ns = now;
            }
            if (!c.replaying || c.closing) {
                break;
            }
        }
        if (c.out.empty()) {
            if (c.writing) {
                c.writing = false;
                rewatch(c.fd, interest(c));
            }
            if (c.closing && !c.shut) {
                if (net == nullptr) {
                    ::shutdown(c.fd, SHUT_WR);
                }
                c.shut = true;
            }
        } else if (!c.writing) {
            c.writing = true;
            rewatch(c.fd, interest(c));
        }
    }

    void close_after_sending(Connection& c, std::string_view why) {
        if (!c.closing) {
            c.closing = true;
            c.closing_why = why;
            c.close_by_ns = now + kCloseWaitNs;
            if (!c.dirty) {
                c.dirty = true;
                dirty.push_back(c.fd);
            }
        }
    }

    void cancel_absent() {
        absent_due = 0;
        if (!gateway->taking_.load()) {
            return;
        }
        for (auto& [id, s] : sessions) {
            if (s.config.cancel_on_disconnect && !s.logged_in_since_start) {
                OrderCommand cmd{};
                cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
                cmd.uid = s.config.account;
                cmd.timestamp = wall_ns();
                enqueue(s, cmd);
                bump(counters.cancels_absent, 1);
            }
        }
        submit_pending();
    }

    void timers() {
        if (gateway->has_tasks_.load(std::memory_order_acquire)) {
            gateway->run_tasks(*this);
        }
        if (absent_due != 0 && now >= absent_due) {
            cancel_absent();
        }
        set_busy_slots();
        if (refusals_unlogged > 0 && now - refusals_since >= kSecondNs) {
            tell_refusals_unlogged();
            refusals_since = now;
            refusals_told = 0;
        }
        const std::int64_t heartbeat = gateway->heartbeat_ms_.load() * kMs;
        const std::int64_t idle = gateway->idle_timeout_ms_.load() * kMs;
        const std::int64_t login_within = gateway->config_.login_timeout_ms * kMs;
        const std::int64_t first_bytes_within = gateway->config_.first_bytes_ms * kMs;
        if (accept_paused && listen_fd >= 0) {
            watch(listen_fd, EPOLLIN);
            accept_paused = false;
        }
        while (!silent_order.empty() && !still_silent(silent_order.front())) {
            silent_order.pop_front();
        }
        std::uint64_t unsent = 0;
        for (auto& [fd, connection] : connections) {
            Connection& c = *connection;
            if (c.dead) {
                continue;
            }
            if (c.closing) {
                if (now >= c.close_by_ns) {
                    end(c, "close_wait");
                }
                continue;
            }
            if (c.session == 0 && c.silent && first_bytes_within > 0
                && now - c.accepted_ns >= first_bytes_within) {
                bump(counters.silent_closed, 1);
                end(c, "first_bytes_timeout");
                continue;
            }
            if (c.session == 0 && now - c.accepted_ns >= login_within) {
                // Bytes sent before a login do not keep it alive.
                if (!c.awaiting_proxy) {
                    auth_refused(c, 0, 0, "login_timeout");
                }
                end(c, "login_timeout");
                continue;
            }
            // A paused connection's silence is the gateway's doing, not the client's.
            if (idle > 0 && !c.paused && now - c.heard_ns >= idle) {
                end(c, "idle_timeout");
                continue;
            }
            if (c.session != 0 && heartbeat > 0 && !c.replaying && now - c.sent_ns >= heartbeat) {
                send(c,
                     frame_of(wire::Heartbeat{.out_seq = sessions.at(c.session).next_out_seq - 1}));
                c.sent_ns = now;
            }
            unsent += c.out.unsent_bytes();
        }
        counters.send_buffer_bytes.store(unsent, std::memory_order_relaxed);
        counters.commands_waiting.store(queued, std::memory_order_relaxed);
        flush_dirty();
    }

    [[nodiscard]] std::vector<SessionView> views() const {
        std::vector<SessionView> out;
        for (const auto& [id, s] : sessions) {
            SessionView view{.id = id,
                             .account = s.config.account,
                             .drop_copy = s.config.drop_copy(),
                             .role = s.config.role,
                             .keys = s.config.second_key.has_value() ? 2 : 1,
                             .cancel_on_disconnect = s.config.cancel_on_disconnect,
                             .disabled = s.disabled,
                             .connected = s.fd >= 0,
                             .address = {},
                             .next_out_seq = s.next_out_seq,
                             .last_client_seq = 0};
            if (const auto found = connections.find(s.fd);
                s.fd >= 0 && found != connections.end()) {
                view.address = peer_text(found->second->peer);
                view.last_client_seq = found->second->last_client_seq;
            }
            out.push_back(std::move(view));
        }
        std::ranges::sort(out, {}, &SessionView::id);
        return out;
    }

    bool kick(std::uint32_t session, std::string_view why = "kicked") {
        const auto found = sessions.find(session);
        if (found == sessions.end() || found->second.fd < 0) {
            return false;
        }
        const auto connection = connections.find(found->second.fd);
        if (connection == connections.end()) {
            return false;
        }
        end(*connection->second, why);
        bump(counters.kicked, 1);
        return true;
    }

    void reload(const std::vector<SessionConfig>& in_force) {
        std::unordered_map<std::uint32_t, const SessionConfig*> given;
        for (const SessionConfig& config : in_force) {
            given.emplace(config.id, &config);
        }
        for (auto& [id, s] : sessions) {
            const auto found = given.find(id);
            if (found == given.end()) {
                if (!s.disabled) {
                    s.disabled = true;
                    kick(id, "removed");
                }
                continue;
            }
            s.disabled = false;
            s.config = *found->second;
            const auto burst = static_cast<double>(s.config.burst);
            s.orders.tokens = std::min(s.orders.tokens, burst);
            s.cancels.tokens = std::min(s.cancels.tokens, burst);
        }
        for (const SessionConfig& config : in_force) {
            if (!sessions.contains(config.id)) {
                add_session(config);
            }
        }
    }

    void end(Connection& c, std::string_view why) {
        if (c.dead) {
            return;
        }
        c.dead = true;
        graves.push_back(c.fd);
        bump(counters.disconnects, 1);
        stop_waiting(c);
        if (c.session == 0) {
            return;
        }
        Session& s = sessions.at(c.session);
        s.fd = -1;
        counters.sessions_logged_in.fetch_sub(1, std::memory_order_relaxed);
        if (!c.logged_out) {
            // Report why it was closing, not how it finally ended.
            auth("session_disconnect", c, s.config.id, s.config.account,
                 c.closing && !c.closing_why.empty() ? c.closing_why : why);
        }
        // Once the node stops taking, no cancel is made: stop_taking may have returned and the
        // drain would miss it. The next run's `absent_cancel_ms` covers the session.
        if (!c.logged_out && s.config.cancel_on_disconnect && gateway->taking_.load()) {
            // The cancel takes the unsent commands' place in the turn, with no priority.
            cut(s);
            OrderCommand cmd{};
            cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
            cmd.uid = s.config.account;
            cmd.timestamp = wall_ns();
            enqueue(s, cmd);
            bump(counters.cancels_on_disconnect, 1);
        }
    }

    void bury() {
        for (const int fd : graves) {
            ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
            close_fd(fd);
            connections.erase(fd);
        }
        if (!graves.empty()) {
            counters.connections.store(connections.size(), std::memory_order_relaxed);
            // A cancel on disconnect goes now, not at the next read.
            submit_pending();
        }
        graves.clear();
    }

    Gateway* gateway;
    CorePort* core;
    LoopNet* net;
    std::uint64_t epoch;
    std::uint64_t first_out;
    std::size_t queue_size;
    std::size_t turn_size;
    std::int64_t absent_due = 0;
    int epoll_fd = -1;
    int listen_fd = -1;
    std::int64_t now = now_ns();
    std::unordered_map<std::uint32_t, Session> sessions;
    std::unordered_map<int, std::unique_ptr<Connection>> connections;
    std::size_t waiting = 0;
    std::uint64_t admitted = 0;
    std::deque<std::pair<int, std::uint64_t>> silent_order;
    std::unordered_map<PeerKey, std::size_t, PeerKeyHash> waiting_by_peer;
    bool accept_paused = false;
    std::vector<int> dirty;
    std::vector<int> graves;
    std::vector<OrderCommand> pending;
    std::vector<Session*> pending_of;
    /// One may be empty after a cut.
    std::vector<Session*> turns;
    std::vector<Session*> served;
    std::size_t queued = 0;
    std::int64_t room = 0;
    std::vector<int> held_back;
    std::vector<int> resuming;
    bool answers_behind = false;
    std::int32_t next_cookie = 0;
    std::unordered_map<std::int64_t, Account> accounts;
    std::int64_t busy_slots = 0;
    std::int64_t refusals_since = 0;
    std::uint64_t refusals_told = 0;
    std::uint64_t refusals_unlogged = 0;
    Counters counters;
};

SessionSet::SessionSet(const std::vector<std::uint32_t>& ids) {
    const std::uint32_t most = ids.empty() ? 0 : *std::ranges::max_element(ids);
    known_.assign(std::size_t{most} + 1, 0);
    for (const std::uint32_t id : ids) {
        known_[id] = 1;
    }
}

void SessionSet::add(std::uint32_t session) {
    if (session >= known_.size()) {
        known_.resize(std::size_t{session} + 1, 0);
    }
    known_[session] = 1;
}

struct Gateway::Task {
    /// kAsked moves to kRunning (the thread) or kGivenUp (the caller), whichever CAS wins.
    static constexpr int kAsked = 0;
    static constexpr int kRunning = 1;
    static constexpr int kGivenUp = 2;
    std::function<void(Loop&)> run;
    std::promise<void> done;
    std::atomic<int> state{kAsked};
};

bool Gateway::in_loop(const std::function<void(Loop&)>& task, std::chrono::milliseconds wait) {
    if (!running_.load()) {
        return false;
    }
    auto asked = std::make_shared<Task>();
    asked->run = task;
    std::future<void> done = asked->done.get_future();
    {
        const std::lock_guard lock{tasks_mutex_};
        tasks_.push_back(asked); // a copy: the caller reads its state if it gives up
        has_tasks_.store(true, std::memory_order_release);
    }
    if (done.wait_for(wait) != std::future_status::ready) {
        // A task not yet taken never runs, so "not done" is reliable. One already taken is short
        // (a view, a kick, a reload): wait for it and report it done.
        int asked_state = Task::kAsked;
        if (asked->state.compare_exchange_strong(asked_state, Task::kGivenUp,
                                                 std::memory_order_acq_rel)) {
            return false;
        }
        done.wait();
    }
    try {
        done.get();
        return true;
    } catch (const std::future_error&) {
        return false; // dropped as the gateway stopped
    }
}

void Gateway::run_tasks(Loop& loop) {
    std::vector<std::shared_ptr<Task>> tasks;
    {
        const std::lock_guard lock{tasks_mutex_};
        tasks.swap(tasks_);
        has_tasks_.store(false, std::memory_order_relaxed);
    }
    for (const std::shared_ptr<Task>& task : tasks) {
        int asked = Task::kAsked;
        if (!task->state.compare_exchange_strong(asked, Task::kRunning,
                                                 std::memory_order_acq_rel)) {
            continue; // the caller gave up: never run late
        }
        task->run(loop);
        task->done.set_value();
    }
}

std::optional<std::vector<SessionView>> Gateway::sessions_now(std::chrono::milliseconds wait) {
    auto out = std::make_shared<std::vector<SessionView>>();
    if (!in_loop([out](Loop& loop) { *out = loop.views(); }, wait)) {
        return std::nullopt;
    }
    return std::move(*out);
}

std::optional<bool> Gateway::kick(std::uint32_t session, std::chrono::milliseconds wait) {
    auto out = std::make_shared<bool>(false);
    if (!in_loop([out, session](Loop& loop) { *out = loop.kick(session); }, wait)) {
        return std::nullopt;
    }
    return *out;
}

bool Gateway::reload(std::vector<SessionConfig> sessions, std::chrono::milliseconds wait) {
    auto given = std::make_shared<std::vector<SessionConfig>>(std::move(sessions));
    return in_loop(
        [this, given](Loop& loop) {
            loop.reload(*given);
            sessions_configured_.store(given->size(), std::memory_order_relaxed);
        },
        wait);
}

Gateway::Gateway(GatewayConfig config)
    : config_{std::move(config)},
      dispatch_{config_.dispatch != nullptr
                    ? config_.dispatch
                    : std::make_shared<Dispatch>(config_.sessions,
                                                 config_.history_messages,
                                                 config_.drop_copy_history)},
      answers_{config_.answer_queue},
      heartbeat_ms_{config_.heartbeat_ms},
      idle_timeout_ms_{config_.idle_timeout_ms},
      busy_percent_{config_.busy_percent},
      sessions_configured_{config_.sessions.size()} {}

Gateway::~Gateway() {
    stop(0);
}

void Gateway::on_result(const core::OrderCommand& cmd, const core::EventPoolView& events) {
    // The gateway's own requests: client commands, duplicates included, carry a client_seq.
    if (cmd.session_id > 0 && cmd.client_seq == 0) {
        if (cmd.command == OrderCommandType::BINARY_DATA_QUERY && cmd.user_cookie < 0) {
            if (cmd.symbol == -1) {
                answer_state(cmd, events);
            }
            return;
        }
        if (cmd.command == OrderCommandType::NOP && cmd.user_cookie == kHistoryCookie) {
            answer_history(cmd);
            return;
        }
    }
    dispatch_->dispatch(cmd, events, [this](const Answer& answer) { answers_.push(answer); });
}

void Gateway::answer_state(const core::OrderCommand& cmd, const core::EventPoolView& events) {
    const auto session = static_cast<std::uint32_t>(cmd.session_id);
    const auto push = [this, session](const auto& message) {
        Answer answer;
        answer.session = session;
        answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), message));
        answers_.push(answer);
    };
    wire::RequestDone done{.result = static_cast<std::int32_t>(cmd.result_code),
                           .kind = wire::kStateAnswer,
                           .time = cmd.timestamp};
    if (cmd.result_code == core::CommandResultCode::SUCCESS) {
        std::optional<core::SingleUserReport> merged;
        if (const auto sections = core::collect_report_sections(events, cmd.matcher_event)) {
            merged.emplace();
            for (const auto& [section, payload] : *sections) {
                const auto part = core::deserialize_single_user(payload);
                if (!part.has_value()) {
                    merged.reset();
                    break;
                }
                merged->merge(*part);
            }
        }
        if (!merged.has_value()) {
            done.result = static_cast<std::int32_t>(core::CommandResultCode::BINARY_COMMAND_FAILED);
        } else {
            for (const auto& [symbol, orders] : merged->orders) {
                for (const core::Order& order : orders) {
                    push(wire::OrderStatus{.symbol = symbol,
                                           .order_id = order.order_id,
                                           .price = order.price,
                                           .size = order.size,
                                           .filled = order.filled,
                                           .reserve_price = order.reserve_bid_price,
                                           .time = order.timestamp,
                                           .side = detail::side_code(order.action),
                                           .post_only = static_cast<std::uint8_t>(
                                               (order.post_only ? 1U : 0U)
                                               | static_cast<unsigned>(order.flags << 1U))});
                }
            }
            for (const auto& [currency, amount] : merged->balances) {
                push(wire::Balance{.currency = currency, .amount = amount});
            }
            for (const core::SymbolPositionRecord& position : merged->positions) {
                push(wire::Position{.symbol = position.symbol,
                                    .volume = position.signed_open_volume(),
                                    .open_price_sum = position.open_price_sum,
                                    .profit = position.profit,
                                    .pending_buy = position.pending_buy_size,
                                    .pending_sell = position.pending_sell_size});
            }
            for (const core::PendingWithdrawal& hold : merged->withdrawals) {
                push(wire::Withdrawal{
                    .currency = hold.currency, .id = hold.id, .amount = hold.amount});
            }
            done.found = merged->found ? std::uint8_t{1} : std::uint8_t{0};
            done.status = static_cast<std::uint8_t>(merged->status);
        }
    }
    push(done);
}

void Gateway::answer_history(const core::OrderCommand& cmd) {
    const auto session = static_cast<std::uint32_t>(cmd.session_id);
    std::int64_t newest = 0;
    const std::size_t sent =
        dispatch_->history().since(session, cmd.price, newest, [this, session](const Answer& held) {
            // A history from before a restart may hold the session's earlier account's messages.
            if (!dispatch_->owns(session, held)) {
                return false;
            }
            Answer again = held;
            wire::Header header = wire::header_of(again.frame.data());
            header.flags |= wire::kSentAgain;
            std::memcpy(again.frame.data(), &header, sizeof(header));
            answers_.push(again);
            return true;
        });
    Answer done;
    done.session = session;
    done.length = static_cast<std::uint32_t>(wire::put(
        done.frame.data(),
        wire::RequestDone{.result = static_cast<std::int32_t>(core::CommandResultCode::SUCCESS),
                          .count = static_cast<std::uint32_t>(sent),
                          .kind = wire::kHistoryAnswer,
                          .time = newest}));
    answers_.push(done);
}

bool Gateway::start(core::PipelinedExchangeCore& core, std::uint64_t epoch, std::string& error) {
    if (running_.load()) {
        error = "the gateway runs already";
        return false;
    }
    loop_.reset();
    core_port_ = std::make_unique<RingPort>(core);
    loop_ = std::make_unique<Loop>(*this, *core_port_, epoch, nullptr);
    if (!loop_->listen(error)) {
        loop_.reset();
        return false;
    }
    taking_.store(true);
    quiet_.store(false);
    sealed_.store(false);
    running_.store(true);
    thread_ = std::thread{[this] { loop_->run(); }};
    return true;
}

bool Gateway::stop_taking(std::chrono::milliseconds wait) {
    taking_.store(false);
    if (!running_.load()) {
        return true; // no thread submits: GatewayHarness drives its own turns
    }
    // Wait for the gateway's own queued cancels, so the claimed sequence read after this covers
    // them and the drain, stop snapshot and switchover include them.
    const auto until = std::chrono::steady_clock::now() + wait;
    while (!quiet_.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < until) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    const bool quiet = quiet_.load(std::memory_order_acquire);
    // Past the wait nothing more is submitted: the rest counts as unsent.
    sealed_.store(true);
    return quiet;
}

void Gateway::stop(std::int64_t linger_ms) {
    // The core may have stopped already: nothing more goes to it, own cancels included.
    taking_.store(false);
    sealed_.store(true);
    if (!thread_.joinable()) {
        return;
    }
    linger_until_.store(now_ns() + linger_ms * kMs);
    running_.store(false);
    thread_.join();
}

GatewayCounters Gateway::counters() const noexcept {
    GatewayCounters out;
    out.answers_spilled = answers_.spilled();
    out.answers_aside = answers_.aside();
    if (loop_ == nullptr) {
        return out;
    }
    const Loop::Counters& c = loop_->counters;
    const auto get = [](const std::atomic<std::uint64_t>& value) {
        return value.load(std::memory_order_relaxed);
    };
    out.connections = get(c.connections);
    out.sessions_logged_in = get(c.sessions_logged_in);
    out.accepted = get(c.accepted);
    out.logins = get(c.logins);
    out.logins_refused = get(c.logins_refused);
    out.commands = get(c.commands);
    out.refused = get(c.refused);
    for (std::size_t i = 0; i < kReasons; ++i) {
        out.refused_by[i] = get(c.refused_by[i]);
        out.logins_refused_by[i] = get(c.logins_refused_by[i]);
    }
    out.throttled = get(c.throttled);
    out.state_requests = get(c.state_requests);
    out.history_requests = get(c.history_requests);
    out.refused_by[reason_of(GatewayResult::THROTTLED)] = out.throttled;
    out.messages = get(c.messages);
    out.resent = get(c.resent);
    out.resend_requests = get(c.resend_requests);
    out.disconnects = get(c.disconnects);
    out.dropped_slow = get(c.dropped_slow);
    out.turned_away = get(c.turned_away);
    out.proxy_refused = get(c.proxy_refused);
    out.evicted = get(c.evicted);
    out.silent_closed = get(c.silent_closed);
    out.cancels_on_disconnect = get(c.cancels_on_disconnect);
    out.kicked = get(c.kicked);
    out.cancels_absent = get(c.cancels_absent);
    out.cancels_unsent = get(c.cancels_unsent);
    out.send_buffer_bytes = get(c.send_buffer_bytes);
    out.commands_waiting = get(c.commands_waiting);
    out.reads_held = get(c.reads_held);
    out.answers_behind = get(c.answers_behind);
    out.withheld = get(c.withheld);
    return out;
}

std::string Gateway::metrics_text() const {
    const GatewayCounters c = counters();
    std::string text;
    const auto add = [&text](std::string_view name, std::string_view type, std::uint64_t value) {
        text += "# TYPE oeme_gateway_";
        text += name;
        text += ' ';
        text += type;
        text += "\noeme_gateway_";
        text += name;
        text += ' ';
        text += std::to_string(value);
        text += '\n';
    };
    add("connections", "gauge", c.connections);
    add("sessions_logged_in", "gauge", c.sessions_logged_in);
    add("sessions_configured", "gauge", sessions_configured_.load(std::memory_order_relaxed));
    add("connections_accepted_total", "counter", c.accepted);
    add("logins_total", "counter", c.logins);
    const auto by_reason = [&text](std::string_view name,
                                   const std::array<std::uint64_t, kReasons>& counts) {
        text += "# TYPE oeme_gateway_";
        text += name;
        text += " counter\n";
        for (std::size_t i = 1; i < kReasons; ++i) {
            std::string_view reason = wire::result_name(-7'000 - static_cast<std::int32_t>(i));
            if (reason.starts_with("GATEWAY_")) {
                reason.remove_prefix(8);
            }
            text += "oeme_gateway_";
            text += name;
            text += "{reason=\"";
            text += reason;
            text += "\"} ";
            text += std::to_string(counts[i]);
            text += '\n';
        }
    };
    by_reason("logins_refused_total", c.logins_refused_by);
    add("commands_total", "counter", c.commands);
    by_reason("commands_refused_total", c.refused_by);
    add("commands_throttled_total", "counter", c.throttled);
    add("state_requests_total", "counter", c.state_requests);
    add("history_requests_total", "counter", c.history_requests);
    add("messages_total", "counter", c.messages);
    add("messages_resent_total", "counter", c.resent);
    add("resend_requests_total", "counter", c.resend_requests);
    add("disconnects_total", "counter", c.disconnects);
    add("dropped_slow_total", "counter", c.dropped_slow);
    add("connections_turned_away_total", "counter", c.turned_away);
    add("connections_proxy_refused_total", "counter", c.proxy_refused);
    add("connections_evicted_total", "counter", c.evicted);
    add("connections_silent_closed_total", "counter", c.silent_closed);
    add("cancels_on_disconnect_total", "counter", c.cancels_on_disconnect);
    add("kicked_total", "counter", c.kicked);
    add("cancels_absent_total", "counter", c.cancels_absent);
    add("cancels_unsent_total", "counter", c.cancels_unsent);
    add("answers_spilled_total", "counter", c.answers_spilled);
    add("answers_aside", "gauge", c.answers_aside);
    add("answers_behind_total", "counter", c.answers_behind);
    add("send_buffer_bytes", "gauge", c.send_buffer_bytes);
    add("commands_waiting", "gauge", c.commands_waiting);
    add("reads_held_total", "counter", c.reads_held);
    add("messages_withheld_total", "counter", c.withheld);
    return text;
}

namespace {

class HeldCore final : public CorePort {
public:
    std::int64_t submit(std::span<const core::OrderCommand> run, bool /*client*/) override {
        if (refusing) {
            return -1;
        }
        unanswered.insert(unanswered.end(), run.begin(), run.end());
        last += static_cast<std::int64_t>(run.size());
        return last;
    }
    [[nodiscard]] std::int64_t in_flight() const override {
        return static_cast<std::int64_t>(unanswered.size());
    }
    [[nodiscard]] std::int64_t slots() const override { return ring; }

    std::deque<core::OrderCommand> unanswered;
    std::int64_t ring = 1'024;
    std::int64_t last = -1;
    bool refusing = false;
};

class HeldNet final : public LoopNet {
public:
    std::size_t write(int fd, std::span<const std::byte> bytes) override {
        std::size_t n = bytes.size();
        if (const auto limited = room.find(fd); limited != room.end()) {
            n = std::min(n, limited->second);
            limited->second -= n;
        }
        std::vector<std::byte>& out = written[fd];
        out.insert(out.end(), bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(n));
        return n;
    }
    void closed(int fd) override { gone.insert(fd); }

    std::unordered_map<int, std::vector<std::byte>> written;
    std::unordered_map<int, std::size_t> room;
    std::unordered_set<int> gone;
};

/// Above any real descriptor, so a handle closed by mistake is none of the process's files.
constexpr int kFirstHandle = 1 << 30;

} // namespace

struct GatewayHarness::State {
    HeldCore core;
    HeldNet net;
    std::unordered_map<int, std::deque<std::byte>> unread;
    std::vector<Answer> taken;
    int next_handle = kFirstHandle;
    /// Last, so it is destroyed first, while the core and the sockets it uses still exist.
    std::unique_ptr<Gateway> gateway;
};

GatewayHarness::GatewayHarness(GatewayConfig config, std::uint64_t epoch)
    : state_{std::make_unique<State>()} {
    state_->gateway = std::make_unique<Gateway>(std::move(config));
    Gateway& g = *state_->gateway;
    g.loop_ = std::make_unique<Gateway::Loop>(g, state_->core, epoch, &state_->net);
    state_->taken.reserve(kTakeAtOnce);
}

GatewayHarness::~GatewayHarness() = default;

int GatewayHarness::connect(std::uint32_t peer) {
    Gateway::Loop& loop = *state_->gateway->loop_;
    const int handle = state_->next_handle++;
    loop.admit(handle, ipv4_peer(peer));
    loop.flush_dirty();
    loop.bury();
    return loop.connections.contains(handle) ? handle : -1;
}

void GatewayHarness::send(int connection, std::span<const std::byte> bytes) {
    std::deque<std::byte>& waiting_bytes = state_->unread[connection];
    waiting_bytes.insert(waiting_bytes.end(), bytes.begin(), bytes.end());
}

void GatewayHarness::socket_room(int connection, std::size_t bytes) {
    Gateway::Loop& loop = *state_->gateway->loop_;
    state_->net.room[connection] = bytes;
    if (const auto found = loop.connections.find(connection); found != loop.connections.end()) {
        loop.mark_dirty(*found->second);
    }
}

void GatewayHarness::hang_up(int connection) {
    Gateway::Loop& loop = *state_->gateway->loop_;
    state_->unread.erase(connection);
    if (const auto found = loop.connections.find(connection); found != loop.connections.end()) {
        loop.end(*found->second, "closed_by_client");
    }
    loop.bury();
}

void GatewayHarness::turn() {
    Gateway::Loop& loop = *state_->gateway->loop_;
    for (auto& [handle, bytes] : state_->unread) {
        const auto found = loop.connections.find(handle);
        if (found == loop.connections.end()) {
            bytes.clear();
            continue;
        }
        Gateway::Loop::Connection& c = *found->second;
        while (!bytes.empty() && !c.dead && !c.paused) {
            const std::size_t space = c.in.size() - c.in_used;
            if (space == 0) {
                break;
            }
            const std::size_t n = std::min(space, bytes.size());
            std::copy_n(bytes.begin(), n, c.in.begin() + static_cast<std::ptrdiff_t>(c.in_used));
            bytes.erase(bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(n));
            loop.take_bytes(c, n);
        }
    }
    loop.after_reads(state_->taken);
    loop.bury();
}

void GatewayHarness::advance(std::int64_t ns) {
    Gateway::Loop& loop = *state_->gateway->loop_;
    loop.now += ns;
    loop.timers();
    loop.bury();
}

std::vector<std::byte> GatewayHarness::received(int connection) {
    std::vector<std::byte> out;
    if (const auto found = state_->net.written.find(connection);
        found != state_->net.written.end()) {
        out.swap(found->second);
    }
    return out;
}

bool GatewayHarness::closed(int connection) const {
    const Gateway::Loop& loop = *state_->gateway->loop_;
    const auto found = loop.connections.find(connection);
    return found == loop.connections.end() || found->second->dead || found->second->closing;
}

std::size_t GatewayHarness::unread(int connection) const {
    const auto found = state_->unread.find(connection);
    return found == state_->unread.end() ? 0 : found->second.size();
}

bool GatewayHarness::held(int connection) const {
    const Gateway::Loop& loop = *state_->gateway->loop_;
    const auto found = loop.connections.find(connection);
    return found != loop.connections.end() && found->second->paused;
}

const std::deque<core::OrderCommand>& GatewayHarness::submitted() const {
    return state_->core.unanswered;
}

void GatewayHarness::answer(std::size_t count,
                            const std::function<void(core::OrderCommand&)>& decide) {
    const core::EventPoolView none{std::span<core::MatcherEventPool* const>{}};
    for (std::size_t i = 0; i < count && !state_->core.unanswered.empty(); ++i) {
        core::OrderCommand cmd = state_->core.unanswered.front();
        state_->core.unanswered.pop_front();
        cmd.result_code = core::CommandResultCode::SUCCESS;
        if (decide) {
            decide(cmd);
        }
        state_->gateway->on_result(cmd, none);
    }
}

void GatewayHarness::set_ring(std::int64_t slots) {
    state_->core.ring = slots;
    state_->gateway->loop_->room = 0; // recomputed from the new ring
}

void GatewayHarness::set_refusing(bool refusing) {
    state_->core.refusing = refusing;
}

std::size_t GatewayHarness::waiting() const {
    return state_->gateway->loop_->queued;
}

Gateway& GatewayHarness::gateway() noexcept {
    return *state_->gateway;
}

GatewayCounters GatewayHarness::counters() const {
    return state_->gateway->counters();
}

} // namespace oeme::gateway
