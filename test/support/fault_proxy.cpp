// SPDX-License-Identifier: Apache-2.0

#include "support/fault_proxy.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <deque>
#include <list>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace oeme::test {

namespace {

using Clock = std::chrono::steady_clock;
using Way = FaultProxy::Way;
using Cut = FaultProxy::Cut;

constexpr std::size_t kReadAtOnce = 64 * 1'024;
/// Bounded, so that a slow way pushes back on its sender as a slow network does.
constexpr std::size_t kHeldMost = std::size_t{4} << 20;
constexpr std::chrono::milliseconds kTick{20};

enum class Mode : std::uint8_t { FORWARD, STALL, DRIP, BLACK_HOLE };

struct Fault {
    Mode mode = Mode::FORWARD;
    std::chrono::microseconds delay{0};
    std::size_t drip_bytes = 0;
    std::chrono::microseconds drip_every{0};
};

constexpr std::array<Way, 2> kWays{Way::TO_TARGET, Way::TO_CLIENT};

bool covers(Way set, Way one) {
    return (static_cast<unsigned>(set) & static_cast<unsigned>(one)) != 0;
}

struct Chunk {
    Clock::time_point due{};
    std::vector<std::byte> bytes;
    std::size_t sent = 0;
};

struct Pipe {
    int from = -1;
    int to = -1;
    std::deque<Chunk> held;
    std::size_t held_bytes = 0;
    bool reading = false;
    bool source_done = false;
    bool closing = false;
    bool shut = false;
    std::optional<std::uint64_t> cut_left;
    Cut cut_how = Cut::RESET;
    Clock::time_point drip_at{};
    std::size_t drip_left = 0;
};

struct Link {
    int client = -1;
    int target = -1;
    std::array<Pipe, 2> pipes{};
    bool dead = false;
};

struct Command {
    enum class Kind : std::uint8_t { CUT, CUT_AFTER, HALF_CLOSE, RELEASE };
    Kind kind = Kind::CUT;
    Way way = Way::BOTH;
    Cut how = Cut::RESET;
    std::uint64_t bytes = 0;
};

void set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    static_cast<void>(::fcntl(fd, F_SETFL, flags | O_NONBLOCK));
}

void tune(int fd, int buffer) {
    const int one = 1;
    static_cast<void>(::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)));
    if (buffer > 0) {
        static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buffer, sizeof(buffer)));
        static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buffer, sizeof(buffer)));
    }
}

void close_fd(int& fd, bool reset) {
    if (fd < 0) {
        return;
    }
    if (reset) {
        const linger hard{.l_onoff = 1, .l_linger = 0};
        static_cast<void>(::setsockopt(fd, SOL_SOCKET, SO_LINGER, &hard, sizeof(hard)));
    }
    ::close(fd);
    fd = -1;
}

void end_link(Link& link, Cut how) {
    close_fd(link.client, how == Cut::RESET);
    close_fd(link.target, how == Cut::RESET);
    link.dead = true;
}

std::optional<Clock::time_point> next_due(const Pipe& p, const Fault& f, Clock::time_point now) {
    if (p.held.empty() || f.mode == Mode::STALL) {
        return std::nullopt;
    }
    Clock::time_point due = p.held.front().due;
    if (f.mode == Mode::DRIP && p.drip_left == 0 && now < p.drip_at) {
        due = std::max(due, p.drip_at);
    }
    return due;
}

} // namespace

struct FaultProxy::Impl {
    Options options;
    int listener = -1;
    std::array<int, 2> wake{-1, -1};
    std::uint16_t port = 0;

    mutable std::mutex mutex;
    // Guarded by `mutex`: what the test asked for, read by the loop each round.
    std::string host;
    std::uint16_t target_port = 0;
    std::array<Fault, 2> faults{};
    bool refusing = false;
    std::vector<Command> commands;
    std::uint64_t generation = 0;
    std::atomic<std::uint64_t> seen{0};

    std::atomic<bool> stopping{false};
    std::atomic<std::size_t> accepted{0};
    std::atomic<std::size_t> open{0};
    std::array<std::atomic<std::uint64_t>, 2> forwarded{};
    std::array<std::atomic<std::uint64_t>, 2> dropped{};

    // The loop's own.
    std::list<Link> links;
    std::vector<Command> armed;
    std::thread loop;

    void poke() {
        const char byte = 1;
        [[maybe_unused]] const ssize_t written = ::write(wake[1], &byte, 1);
    }

    /// Waits until the loop has begun a round with `change`: bytes sent after it meet that fault.
    template <class Edit>
    void control(Edit edit) {
        std::uint64_t mine = 0;
        {
            const std::lock_guard lock{mutex};
            edit();
            mine = ++generation;
        }
        poke();
        const auto deadline = Clock::now() + std::chrono::seconds{30};
        while (seen.load(std::memory_order_acquire) < mine && Clock::now() < deadline
               && !stopping.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::microseconds{100});
        }
    }

    void ask(Command command) {
        control([&] { commands.push_back(command); });
    }

    template <class Change>
    void change(Way way, Change change_fault) {
        control([&] {
            for (std::size_t w = 0; w < kWays.size(); ++w) {
                if (covers(way, kWays[w])) {
                    change_fault(faults[w]);
                }
            }
        });
    }

    [[nodiscard]] int connect_target(const std::string& to_host, std::uint16_t to_port) const {
        const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            return -1;
        }
        tune(fd, options.socket_buffer);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(to_port);
        if (::inet_pton(AF_INET, to_host.c_str(), &address.sin_addr) != 1
            || ::connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
            ::close(fd);
            return -1;
        }
        return fd;
    }

    void apply(Link& link, const Command& command, Clock::time_point now) {
        for (std::size_t w = 0; w < kWays.size() && !link.dead; ++w) {
            Pipe& p = link.pipes[w];
            switch (command.kind) {
            case Command::Kind::CUT:
                end_link(link, command.how);
                break;
            case Command::Kind::CUT_AFTER:
                if (covers(command.way, kWays[w])) {
                    p.cut_left = command.bytes;
                    p.cut_how = command.how;
                    if (command.bytes == 0) {
                        end_link(link, command.how);
                    }
                }
                break;
            case Command::Kind::HALF_CLOSE:
                if (covers(command.way, kWays[w])) {
                    p.closing = true;
                }
                break;
            case Command::Kind::RELEASE:
                if (covers(command.way, kWays[w])) {
                    for (Chunk& chunk : p.held) {
                        chunk.due = std::min(chunk.due, now);
                    }
                    p.drip_left = 0;
                    p.drip_at = now;
                }
                break;
            }
        }
    }

    void apply(const Command& command, Clock::time_point now) {
        const bool waits =
            command.kind == Command::Kind::CUT_AFTER || command.kind == Command::Kind::HALF_CLOSE;
        if (links.empty() && waits) {
            armed.push_back(command);
            return;
        }
        if (command.kind == Command::Kind::CUT) {
            armed.clear();
        }
        for (Link& link : links) {
            apply(link, command, now);
        }
    }

    void accept_all(bool refuse, const std::string& to_host, std::uint16_t to_port) {
        while (true) {
            int client = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
            if (client < 0) {
                return;
            }
            accepted.fetch_add(1, std::memory_order_relaxed);
            int target = refuse ? -1 : connect_target(to_host, to_port);
            if (target < 0) {
                close_fd(client, true);
                continue;
            }
            tune(client, options.socket_buffer);
            set_nonblocking(client);
            set_nonblocking(target);
            Link& link = links.emplace_back();
            link.client = client;
            link.target = target;
            link.pipes[0].from = client;
            link.pipes[0].to = target;
            link.pipes[1].from = target;
            link.pipes[1].to = client;
            const auto now = Clock::now();
            for (const Command& command : armed) {
                apply(link, command, now);
            }
            armed.clear();
        }
    }

    void read_from(Link& link, std::size_t w, const Fault& f, Clock::time_point now) {
        Pipe& p = link.pipes[w];
        std::vector<std::byte> buffer(kReadAtOnce);
        const ssize_t n = ::recv(p.from, buffer.data(), buffer.size(), 0);
        if (n > 0) {
            const auto got = static_cast<std::size_t>(n);
            if (f.mode == Mode::BLACK_HOLE || p.closing || p.shut) {
                dropped[w].fetch_add(got, std::memory_order_relaxed);
                return;
            }
            buffer.resize(got);
            p.held_bytes += got;
            p.held.push_back(Chunk{.due = now + f.delay, .bytes = std::move(buffer), .sent = 0});
        } else if (n == 0) {
            p.source_done = true;
        } else if (errno != EAGAIN && errno != EINTR) {
            end_link(link, Cut::RESET);
        }
    }

    void write_to(Link& link, std::size_t w, const Fault& f, Clock::time_point now) {
        Pipe& p = link.pipes[w];
        if (f.mode == Mode::STALL) {
            return;
        }
        while (!p.held.empty() && !link.dead) {
            Chunk& chunk = p.held.front();
            if (chunk.due > now) {
                return;
            }
            std::size_t amount = chunk.bytes.size() - chunk.sent;
            if (f.mode == Mode::DRIP) {
                if (now >= p.drip_at) {
                    p.drip_left = f.drip_bytes;
                    p.drip_at = now + f.drip_every;
                }
                amount = std::min(amount, p.drip_left);
                if (amount == 0) {
                    return;
                }
            }
            if (p.cut_left.has_value()) {
                if (*p.cut_left < amount) {
                    amount = *p.cut_left;
                }
            }
            const ssize_t n = ::send(p.to, chunk.bytes.data() + chunk.sent, amount, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno != EAGAIN && errno != EINTR) {
                    end_link(link, Cut::RESET);
                }
                return;
            }
            const auto sent = static_cast<std::size_t>(n);
            chunk.sent += sent;
            p.held_bytes -= sent;
            forwarded[w].fetch_add(sent, std::memory_order_relaxed);
            if (f.mode == Mode::DRIP) {
                p.drip_left -= sent;
            }
            if (p.cut_left.has_value()) {
                *p.cut_left -= sent;
                if (*p.cut_left == 0) {
                    end_link(link, p.cut_how);
                    return;
                }
            }
            if (chunk.sent == chunk.bytes.size()) {
                p.held.pop_front();
            }
        }
    }

    static void finish(Pipe& p) {
        if (!p.shut && p.held.empty() && (p.source_done || p.closing)) {
            static_cast<void>(::shutdown(p.to, SHUT_WR));
            p.shut = true;
        }
    }

    void run() {
        std::vector<pollfd> fds;
        while (!stopping.load(std::memory_order_acquire)) {
            std::array<Fault, 2> now_faults{};
            bool refuse = false;
            std::string to_host;
            std::uint16_t to_port = 0;
            std::vector<Command> todo;
            std::uint64_t round = 0;
            {
                const std::lock_guard lock{mutex};
                now_faults = faults;
                refuse = refusing;
                to_host = host;
                to_port = target_port;
                todo.swap(commands);
                round = generation;
            }
            const auto now = Clock::now();
            for (const Command& command : todo) {
                apply(command, now);
            }
            seen.store(round, std::memory_order_release);

            fds.clear();
            fds.push_back(pollfd{.fd = wake[0], .events = POLLIN, .revents = 0});
            fds.push_back(pollfd{.fd = listener, .events = POLLIN, .revents = 0});
            std::chrono::milliseconds timeout = kTick;
            for (Link& link : links) {
                short client_events = 0;
                short target_events = 0;
                for (std::size_t w = 0; w < kWays.size(); ++w) {
                    Pipe& p = link.pipes[w];
                    const Fault& f = now_faults[w];
                    short& from_events = w == 0 ? client_events : target_events;
                    short& to_events = w == 0 ? target_events : client_events;
                    p.reading = !link.dead && !p.source_done && f.mode != Mode::STALL
                                && p.held_bytes < kHeldMost;
                    if (p.reading) {
                        from_events = static_cast<short>(from_events | POLLIN);
                    }
                    if (const auto due = next_due(p, f, now)) {
                        if (*due <= now) {
                            to_events = static_cast<short>(to_events | POLLOUT);
                        } else {
                            timeout = std::min(
                                timeout, std::chrono::ceil<std::chrono::milliseconds>(*due - now));
                        }
                    }
                }
                // Left out: poll reports a hang-up whatever it is asked and would wake every round.
                fds.push_back(pollfd{.fd = client_events != 0 ? link.client : -1,
                                     .events = client_events,
                                     .revents = 0});
                fds.push_back(pollfd{.fd = target_events != 0 ? link.target : -1,
                                     .events = target_events,
                                     .revents = 0});
            }
            static_cast<void>(::poll(fds.data(), fds.size(), static_cast<int>(timeout.count())));
            if ((fds[0].revents & POLLIN) != 0) {
                std::array<char, 64> drained{};
                while (::read(wake[0], drained.data(), drained.size()) > 0) {
                }
            }
            if ((fds[1].revents & POLLIN) != 0) {
                accept_all(refuse, to_host, to_port);
            }

            const auto after = Clock::now();
            std::size_t at = 2;
            for (auto it = links.begin(); it != links.end() && at + 1 < fds.size(); ++it, at += 2) {
                Link& link = *it;
                const std::array<short, 2> from_events{fds[at].revents, fds[at + 1].revents};
                for (std::size_t w = 0; w < kWays.size() && !link.dead; ++w) {
                    if (link.pipes[w].reading
                        && (from_events[w] & (POLLIN | POLLHUP | POLLERR)) != 0) {
                        read_from(link, w, now_faults[w], after);
                    }
                }
                // An end polled only to be written to reports its error here, as no read will.
                for (std::size_t w = 0; w < kWays.size() && !link.dead; ++w) {
                    if (!link.pipes[w].reading && (from_events[w] & (POLLNVAL | POLLERR)) != 0) {
                        end_link(link, Cut::RESET);
                    }
                }
                for (std::size_t w = 0; w < kWays.size() && !link.dead; ++w) {
                    write_to(link, w, now_faults[w], after);
                    if (!link.dead) {
                        finish(link.pipes[w]);
                    }
                }
                const Pipe& up = link.pipes[0];
                const Pipe& down = link.pipes[1];
                if (!link.dead && up.shut && down.shut && up.source_done && down.source_done) {
                    end_link(link, Cut::CLOSE);
                }
            }
            links.remove_if([](const Link& link) { return link.dead; });
            open.store(links.size(), std::memory_order_relaxed);
        }
        for (Link& link : links) {
            end_link(link, Cut::RESET);
        }
        links.clear();
        open.store(0, std::memory_order_relaxed);
    }
};

FaultProxy::FaultProxy(std::string host, std::uint16_t port)
    : FaultProxy(std::move(host), port, Options{}) {}

FaultProxy::FaultProxy(std::string host, std::uint16_t port, Options options)
    : impl_{std::make_unique<Impl>()} {
    impl_->options = options;
    impl_->host = std::move(host);
    impl_->target_port = port;
    impl_->listener = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (impl_->listener < 0) {
        throw std::runtime_error("fault proxy: no socket");
    }
    tune(impl_->listener, options.socket_buffer); // the accepted sockets inherit the buffers
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = 0;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    if (::bind(impl_->listener, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0
        || ::listen(impl_->listener, SOMAXCONN) != 0
        || ::getsockname(impl_->listener, reinterpret_cast<sockaddr*>(&address), &length) != 0
        || ::pipe2(impl_->wake.data(), O_NONBLOCK | O_CLOEXEC) != 0) {
        ::close(impl_->listener);
        throw std::runtime_error("fault proxy: cannot listen");
    }
    impl_->port = ntohs(address.sin_port);
    impl_->loop = std::thread{[impl = impl_.get()] { impl->run(); }};
}

FaultProxy::~FaultProxy() {
    impl_->stopping.store(true, std::memory_order_release);
    impl_->poke();
    impl_->loop.join();
    ::close(impl_->listener);
    ::close(impl_->wake[0]);
    ::close(impl_->wake[1]);
}

std::uint16_t FaultProxy::port() const noexcept {
    return impl_->port;
}

void FaultProxy::retarget(std::string host, std::uint16_t port) {
    impl_->control([&] {
        impl_->host = std::move(host);
        impl_->target_port = port;
    });
}

void FaultProxy::delay(std::chrono::microseconds by, Way way) {
    impl_->change(way, [by](Fault& f) { f.delay = by; });
}

void FaultProxy::stall(Way way) {
    impl_->change(way, [](Fault& f) { f.mode = Mode::STALL; });
}

void FaultProxy::drip(std::size_t bytes, std::chrono::microseconds every, Way way) {
    impl_->change(way, [bytes, every](Fault& f) {
        f.mode = Mode::DRIP;
        f.drip_bytes = bytes;
        f.drip_every = every;
    });
}

void FaultProxy::black_hole(Way way) {
    impl_->change(way, [](Fault& f) { f.mode = Mode::BLACK_HOLE; });
}

void FaultProxy::resume(Way way) {
    impl_->change(way, [](Fault& f) { f = Fault{}; });
    impl_->ask(Command{.kind = Command::Kind::RELEASE, .way = way});
}

void FaultProxy::cut(Cut how) {
    impl_->ask(Command{.kind = Command::Kind::CUT, .how = how});
}

void FaultProxy::cut_after(std::uint64_t bytes, Way way, Cut how) {
    impl_->ask(Command{.kind = Command::Kind::CUT_AFTER, .way = way, .how = how, .bytes = bytes});
}

void FaultProxy::half_close(Way way) {
    impl_->ask(Command{.kind = Command::Kind::HALF_CLOSE, .way = way});
}

void FaultProxy::refuse(bool on) {
    impl_->control([&] { impl_->refusing = on; });
}

std::size_t FaultProxy::accepted() const noexcept {
    return impl_->accepted.load(std::memory_order_relaxed);
}

std::size_t FaultProxy::open_connections() const noexcept {
    return impl_->open.load(std::memory_order_relaxed);
}

std::uint64_t FaultProxy::forwarded(Way way) const noexcept {
    std::uint64_t sum = 0;
    for (std::size_t w = 0; w < kWays.size(); ++w) {
        if (covers(way, kWays[w])) {
            sum += impl_->forwarded[w].load(std::memory_order_relaxed);
        }
    }
    return sum;
}

std::uint64_t FaultProxy::dropped(Way way) const noexcept {
    std::uint64_t sum = 0;
    for (std::size_t w = 0; w < kWays.size(); ++w) {
        if (covers(way, kWays[w])) {
            sum += impl_->dropped[w].load(std::memory_order_relaxed);
        }
    }
    return sum;
}

namespace {

template <class Done>
bool within(std::chrono::milliseconds wait, Done done) {
    const auto deadline = Clock::now() + wait;
    while (!done()) {
        if (Clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    return true;
}

} // namespace

bool FaultProxy::await_accepted(std::size_t count, std::chrono::milliseconds wait) const {
    return within(wait, [&] { return accepted() >= count; });
}

bool FaultProxy::await_open(std::size_t count, std::chrono::milliseconds wait) const {
    return within(wait, [&] { return open_connections() == count; });
}

bool FaultProxy::await_forwarded(Way way,
                                 std::uint64_t bytes,
                                 std::chrono::milliseconds wait) const {
    return within(wait, [&] { return forwarded(way) >= bytes; });
}

} // namespace oeme::test
