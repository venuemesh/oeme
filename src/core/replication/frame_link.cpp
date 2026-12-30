// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/frame_link.hpp"

#include <algorithm>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

namespace oeme::core {

FramePort::~FramePort() = default;

namespace {

struct Channel {
    std::mutex mutex;
    std::deque<std::vector<std::byte>> frames;
};

constexpr std::size_t kMemoryPortFrames = 4'096;

class MemoryFramePort final : public FramePort {
public:
    MemoryFramePort(std::shared_ptr<Channel> out,
                    std::shared_ptr<Channel> in,
                    FrameFaults faults,
                    std::uint64_t seed,
                    std::size_t frame_bytes)
        : out_{std::move(out)},
          in_{std::move(in)},
          faults_{faults},
          random_{seed},
          frame_bytes_{frame_bytes} {}

    [[nodiscard]] std::size_t frame_bytes() const noexcept override { return frame_bytes_; }

    [[nodiscard]] bool send(std::span<const std::byte> frame) override {
        const std::lock_guard lock{out_->mutex};
        if (out_->frames.size() >= kMemoryPortFrames) {
            return false;
        }
        if (chance(faults_.drop)) {
            return true;
        }
        const int copies = chance(faults_.repeat) ? 2 : 1;
        for (int copy = 0; copy < copies; ++copy) {
            out_->frames.emplace_back(frame.begin(), frame.end());
            if (out_->frames.size() >= 2 && chance(faults_.reorder)) {
                std::swap(out_->frames[out_->frames.size() - 1],
                          out_->frames[out_->frames.size() - 2]);
            }
        }
        return true;
    }

    void flush() override {}

    [[nodiscard]] std::span<const std::byte> next() override {
        const std::lock_guard lock{in_->mutex};
        if (in_->frames.empty()) {
            return {};
        }
        current_ = std::move(in_->frames.front());
        in_->frames.pop_front();
        return current_;
    }

private:
    bool chance(double p) {
        return p > 0.0 && std::uniform_real_distribution<double>{0.0, 1.0}(random_) < p;
    }

    std::shared_ptr<Channel> out_;
    std::shared_ptr<Channel> in_;
    FrameFaults faults_;
    std::mt19937_64 random_;
    std::size_t frame_bytes_;
    std::vector<std::byte> current_;
};

} // namespace

std::pair<std::unique_ptr<FramePort>, std::unique_ptr<FramePort>> memory_frame_ports(
    FrameFaults faults,
    std::size_t frame_bytes) {
    auto one_way = std::make_shared<Channel>();
    auto other_way = std::make_shared<Channel>();
    return {std::make_unique<MemoryFramePort>(one_way, other_way, faults, faults.seed, frame_bytes),
            std::make_unique<MemoryFramePort>(other_way, one_way, faults, faults.seed * 31 + 7,
                                              frame_bytes)};
}

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::uint32_t kMagic = 0x314C5258; // "XRL1"
constexpr std::size_t kHeaderBytes = 36;

enum class Kind : std::uint8_t { SYN = 1, SYN_ACK = 2, DATA = 3, FIN = 4, RST = 5 };

constexpr std::uint8_t kProbe = 1; ///< answer at once: the sender's window is shut
constexpr std::uint8_t kOutOfOrder = 2; ///< the segment was not the one expected

struct Segment {
    Kind kind = Kind::DATA;
    std::uint8_t flags = 0;
    std::uint64_t connection = 0;
    std::uint64_t sequence = 0;
    std::uint64_t acknowledged = 0;
    std::uint32_t window = 0;
    std::span<const std::byte> payload;
};

template <typename T>
void put(std::byte* at, T value) noexcept {
    std::memcpy(at, &value, sizeof(T)); // little-endian hosts only
}

template <typename T>
T get(const std::byte* at) noexcept {
    T value;
    std::memcpy(&value, at, sizeof(T));
    return value;
}

std::size_t encode(const Segment& segment, std::span<std::byte> into) noexcept {
    std::byte* at = into.data();
    put<std::uint32_t>(at, kMagic);
    put<std::uint8_t>(at + 4, static_cast<std::uint8_t>(segment.kind));
    put<std::uint8_t>(at + 5, segment.flags);
    put<std::uint16_t>(at + 6, static_cast<std::uint16_t>(segment.payload.size()));
    put<std::uint64_t>(at + 8, segment.connection);
    put<std::uint64_t>(at + 16, segment.sequence);
    put<std::uint64_t>(at + 24, segment.acknowledged);
    put<std::uint32_t>(at + 32, segment.window);
    if (!segment.payload.empty()) {
        std::memcpy(at + kHeaderBytes, segment.payload.data(), segment.payload.size());
    }
    return kHeaderBytes + segment.payload.size();
}

std::optional<Segment> decode(std::span<const std::byte> frame) noexcept {
    if (frame.size() < kHeaderBytes || get<std::uint32_t>(frame.data()) != kMagic) {
        return std::nullopt;
    }
    Segment segment;
    const auto kind = get<std::uint8_t>(frame.data() + 4);
    if (kind < 1 || kind > 5) {
        return std::nullopt;
    }
    segment.kind = static_cast<Kind>(kind);
    segment.flags = get<std::uint8_t>(frame.data() + 5);
    const std::size_t length = get<std::uint16_t>(frame.data() + 6);
    if (kHeaderBytes + length > frame.size()) {
        return std::nullopt;
    }
    segment.connection = get<std::uint64_t>(frame.data() + 8);
    segment.sequence = get<std::uint64_t>(frame.data() + 16);
    segment.acknowledged = get<std::uint64_t>(frame.data() + 24);
    segment.window = get<std::uint32_t>(frame.data() + 32);
    segment.payload = frame.subspan(kHeaderBytes, length);
    return segment;
}

class Ring {
public:
    explicit Ring(std::size_t capacity) : bytes_(capacity) {}

    [[nodiscard]] std::size_t capacity() const noexcept { return bytes_.size(); }

    void write(std::uint64_t offset, std::span<const std::byte> from) noexcept {
        std::size_t at = offset % bytes_.size();
        while (!from.empty()) {
            const std::size_t n = std::min(from.size(), bytes_.size() - at);
            std::memcpy(bytes_.data() + at, from.data(), n);
            from = from.subspan(n);
            at = 0;
        }
    }

    void read(std::uint64_t offset, std::span<std::byte> into) const noexcept {
        std::size_t at = offset % bytes_.size();
        while (!into.empty()) {
            const std::size_t n = std::min(into.size(), bytes_.size() - at);
            std::memcpy(into.data(), bytes_.data() + at, n);
            into = into.subspan(n);
            at = 0;
        }
    }

private:
    std::vector<std::byte> bytes_;
};

enum class Phase : std::uint8_t {
    OPENING,
    OPEN,
    ENDED,
    CLOSED,
};

struct Connection {
    Connection(std::uint64_t id_, Phase phase_, const FrameHub::Config& config)
        : id{id_},
          phase{phase_},
          out{config.send_bytes},
          rto{config.retransmit_after},
          cwnd{config.send_bytes},
          in{config.receive_bytes} {}

    std::uint64_t id;
    Phase phase;

    // Sending: [una, nxt) sent and not acknowledged, [nxt, end) not sent yet.
    Ring out;
    std::uint64_t una = 0;
    std::uint64_t nxt = 0;
    std::uint64_t end = 0;
    std::uint64_t sent_most = 0;
    std::uint64_t peer_window_end = 0;
    Clock::time_point progress{};
    std::uint64_t went_back_at = std::numeric_limits<std::uint64_t>::max();
    int duplicates = 0;
    // RFC 6298 timer: one segment timed at a time, never a resent one (Karn).
    std::chrono::nanoseconds rto;
    std::chrono::nanoseconds srtt{0};
    std::chrono::nanoseconds rttvar{0};
    bool sampling = false;
    std::uint64_t sample_end = 0;
    Clock::time_point sample_at{};
    /// Cut after a loss, so a resend does not overflow the port.
    std::uint64_t cwnd;
    Clock::time_point last_syn{};
    std::chrono::milliseconds send_timeout{1'000};

    // Receiving: [read, rcv) arrived and not read.
    Ring in;
    std::uint64_t rcv = 0;
    std::uint64_t read = 0;
    bool ack_due = false;
    std::uint64_t window_told_end = 0;
};

} // namespace

struct FrameHub::State {
    State(std::unique_ptr<FramePort> port_, Config config_)
        : port{std::move(port_)}, config{config_} {
        config.segment_bytes =
            std::clamp<std::size_t>(config.segment_bytes, 1, port->frame_bytes() - kHeaderBytes);
        config.segment_bytes =
            std::min<std::size_t>(config.segment_bytes, std::numeric_limits<std::uint16_t>::max());
        // std::clamp needs the timer's ceiling at or above its floor.
        config.retransmit_most =
            std::max(config.retransmit_most,
                     std::chrono::ceil<std::chrono::milliseconds>(config.retransmit_after));
        config.burst_segments = std::max<std::size_t>(config.burst_segments, 1);
        frame.resize(kHeaderBytes + config.segment_bytes);
        std::random_device seed;
        random.seed((static_cast<std::uint64_t>(seed()) << 32) ^ seed()
                    ^ static_cast<std::uint64_t>(Clock::now().time_since_epoch().count()));
    }

    std::mutex mutex;
    std::unique_ptr<FramePort> port;
    Config config;
    std::unordered_map<std::uint64_t, std::shared_ptr<Connection>> connections;
    bool listening = false;
    std::deque<std::shared_ptr<Connection>> accepted;
    Counters counters;
    std::vector<std::byte> frame;
    std::mt19937_64 random;

    // All below with `mutex` held.

    [[nodiscard]] bool transmit(const Segment& segment) {
        const std::size_t size = encode(segment, frame);
        if (!port->send({frame.data(), size})) {
            port->flush();
            if (!port->send({frame.data(), size})) {
                ++counters.refused;
                return false;
            }
        }
        ++counters.frames_sent;
        counters.bytes_sent += segment.payload.size();
        return true;
    }

    [[nodiscard]] std::uint32_t window_of(Connection& c) const noexcept {
        return static_cast<std::uint32_t>(std::min<std::uint64_t>(
            c.in.capacity() - (c.rcv - c.read), std::numeric_limits<std::uint32_t>::max()));
    }

    Segment segment_of(Connection& c, Kind kind) {
        Segment segment{.kind = kind,
                        .flags = 0,
                        .connection = c.id,
                        .sequence = c.nxt,
                        .acknowledged = c.rcv,
                        .window = 0,
                        .payload = {}};
        segment.window = window_of(c);
        c.window_told_end = c.rcv + segment.window;
        c.ack_due = false;
        return segment;
    }

    void reset(std::uint64_t connection) {
        if (transmit(Segment{.kind = Kind::RST,
                             .flags = 0,
                             .connection = connection,
                             .sequence = 0,
                             .acknowledged = 0,
                             .window = 0,
                             .payload = {}})) {
            ++counters.resets_sent;
        }
    }

    void bare_ack(Connection& c, std::uint8_t flags) {
        Segment segment = segment_of(c, Kind::DATA);
        segment.flags = flags;
        if (transmit(segment)) {
            ++counters.bare_acks;
        } else {
            c.ack_due = true;
        }
    }

    void take(const Segment& s, Clock::time_point now) {
        if (s.kind == Kind::SYN) {
            const auto found = connections.find(s.connection);
            if (found != connections.end()) {
                // its answer was lost
                static_cast<void>(transmit(segment_of(*found->second, Kind::SYN_ACK)));
                return;
            }
            if (!listening || accepted.size() >= 8) {
                reset(s.connection);
                return;
            }
            auto c = std::make_shared<Connection>(s.connection, Phase::OPEN, config);
            c->peer_window_end = s.window;
            c->progress = now;
            connections.emplace(c->id, c);
            accepted.push_back(c);
            static_cast<void>(transmit(segment_of(*c, Kind::SYN_ACK)));
            return;
        }
        const auto found = connections.find(s.connection);
        if (found == connections.end()) {
            if (s.kind != Kind::RST) {
                reset(s.connection);
            }
            return;
        }
        Connection& c = *found->second;
        if (s.kind == Kind::RST || s.kind == Kind::FIN) {
            if (s.kind == Kind::RST) {
                ++counters.resets_received;
            }
            c.phase = Phase::ENDED; // what is held may still be read
            connections.erase(found);
            return;
        }
        if (c.phase == Phase::OPENING) {
            c.phase = Phase::OPEN; // a SYN_ACK, or data whose SYN_ACK was lost
            c.progress = now;
        }
        acknowledged(c, s, now);
        if (s.kind != Kind::DATA) {
            return;
        }
        if (!s.payload.empty()) {
            const std::size_t room = c.in.capacity() - (c.rcv - c.read);
            if (s.sequence == c.rcv && s.payload.size() <= room) {
                c.in.write(c.rcv, s.payload);
                c.rcv += s.payload.size();
                c.ack_due = true;
            } else if (s.sequence > c.rcv) {
                bare_ack(c, kOutOfOrder);
            } else {
                bare_ack(c, 0);
            }
        }
        if ((s.flags & kProbe) != 0) {
            bare_ack(c, 0);
        }
    }

    void acknowledged(Connection& c, const Segment& s, Clock::time_point now) {
        if (s.acknowledged > c.una && s.acknowledged <= c.sent_most) {
            const std::uint64_t acked = s.acknowledged - c.una;
            c.una = s.acknowledged;
            c.nxt = std::max(c.nxt, c.una);
            c.progress = now;
            c.duplicates = 0;
            c.went_back_at = std::numeric_limits<std::uint64_t>::max();
            if (c.sampling && c.una >= c.sample_end) {
                measured(c, now - c.sample_at);
            }
            c.rto = timeout_of(c);
            c.cwnd = std::min<std::uint64_t>(c.cwnd + acked, config.send_bytes);
        } else if (s.acknowledged == c.una && (s.flags & kOutOfOrder) != 0 && c.una < c.sent_most
                   && c.went_back_at != c.una && ++c.duplicates >= 3) {
            go_back(c, now, false);
        }
        if (s.acknowledged >= c.una) {
            c.peer_window_end = s.acknowledged + s.window;
        }
    }

    void measured(Connection& c, std::chrono::nanoseconds rtt) noexcept {
        c.sampling = false;
        if (c.srtt.count() == 0) {
            c.srtt = rtt;
            c.rttvar = rtt / 2;
        } else {
            const std::chrono::nanoseconds error = c.srtt > rtt ? c.srtt - rtt : rtt - c.srtt;
            c.rttvar = (3 * c.rttvar + error) / 4;
            c.srtt = (7 * c.srtt + rtt) / 8;
        }
    }

    [[nodiscard]] std::chrono::nanoseconds timeout_of(const Connection& c) const noexcept {
        const std::chrono::nanoseconds wanted = c.srtt + 4 * c.rttvar;
        return std::clamp<std::chrono::nanoseconds>(wanted, config.retransmit_after,
                                                    config.retransmit_most);
    }

    void go_back(Connection& c, Clock::time_point now, bool timed_out) {
        const std::uint64_t floor = std::uint64_t{8} * config.segment_bytes;
        if (timed_out) {
            c.rto = std::min<std::chrono::nanoseconds>(2 * c.rto, config.retransmit_most);
            c.cwnd = floor;
        } else {
            c.cwnd = std::max<std::uint64_t>(floor, (c.sent_most - c.una) / 2);
        }
        c.nxt = c.una;
        c.progress = now;
        c.duplicates = 0;
        c.went_back_at = c.una;
        c.sampling = false;
        ++counters.go_backs;
    }

    void serve(Connection& c, Clock::time_point now) {
        if (c.phase == Phase::OPENING) {
            if (now - c.last_syn >= config.syn_every) {
                static_cast<void>(transmit(segment_of(c, Kind::SYN)));
                c.last_syn = now;
            }
            return;
        }
        if (c.phase != Phase::OPEN) {
            return;
        }
        if (c.una < c.nxt && now - c.progress >= c.rto) {
            go_back(c, now, true);
        }
        const std::uint64_t limit = std::min(c.peer_window_end, c.una + c.cwnd);
        for (std::size_t burst = 0; c.nxt < c.end && c.nxt < limit && burst < config.burst_segments;
             ++burst) {
            if (c.una == c.nxt && c.nxt == c.sent_most) {
                c.progress = now;
            }
            const std::size_t length =
                std::min<std::uint64_t>({config.segment_bytes, c.end - c.nxt, limit - c.nxt});
            payload_.resize(length);
            c.out.read(c.nxt, payload_);
            const bool ack_was_due = c.ack_due;
            Segment segment = segment_of(c, Kind::DATA);
            segment.payload = payload_;
            if (!transmit(segment)) {
                c.ack_due = ack_was_due;
                break;
            }
            if (c.nxt < c.sent_most) {
                ++counters.segments_resent;
            } else if (!c.sampling) {
                c.sampling = true;
                c.sample_end = c.nxt + length;
                c.sample_at = now;
            }
            c.nxt += length;
            c.sent_most = std::max(c.sent_most, c.nxt);
        }
        if (c.nxt < c.end && c.nxt >= c.peer_window_end && c.una == c.nxt
            && now - c.progress >= c.rto) {
            Segment probe = segment_of(c, Kind::DATA); // the window shut: ask again
            probe.flags = kProbe;
            static_cast<void>(transmit(probe));
            c.progress = now;
        }
        if (c.ack_due) {
            bare_ack(c, 0);
        }
    }

    void pump() {
        const Clock::time_point now = Clock::now();
        for (int i = 0; i < 64; ++i) {
            const std::span<const std::byte> frame_in = port->next();
            if (frame_in.empty()) {
                break;
            }
            ++counters.frames_received;
            const std::optional<Segment> segment = decode(frame_in);
            if (!segment.has_value()) {
                ++counters.foreign;
                continue;
            }
            take(*segment, now);
        }
        for (auto& [id, c] : connections) {
            serve(*c, now);
        }
        port->flush();
    }

    void close(Connection& c) {
        if (c.phase == Phase::OPEN || c.phase == Phase::OPENING) {
            // if lost, the peer's next frame is reset
            static_cast<void>(transmit(segment_of(c, Kind::FIN)));
            port->flush();
        }
        c.phase = Phase::CLOSED;
        connections.erase(c.id);
    }

private:
    std::vector<std::byte> payload_;
};

namespace {

void breathe(std::uint32_t& idle) {
    ++idle;
    if (idle < 64) {
#if defined(__x86_64__)
        __builtin_ia32_pause();
#endif
    } else {
        std::this_thread::yield();
    }
}

class FrameLink final : public ReplicationLink {
public:
    FrameLink(std::shared_ptr<FrameHub::State> hub, std::shared_ptr<Connection> connection)
        : hub_{std::move(hub)}, c_{std::move(connection)} {}

    ~FrameLink() override { close(); }
    FrameLink(const FrameLink&) = delete;
    FrameLink& operator=(const FrameLink&) = delete;

    bool send(std::span<const std::byte> bytes) override {
        Clock::time_point deadline{};
        std::uint32_t idle = 0;
        while (true) {
            {
                const std::lock_guard lock{hub_->mutex};
                if (c_->phase != Phase::OPEN) {
                    return false;
                }
                const std::size_t room = c_->out.capacity() - (c_->end - c_->una);
                const std::size_t n = std::min(room, bytes.size());
                if (n > 0) {
                    c_->out.write(c_->end, bytes.first(n));
                    c_->end += n;
                    bytes = bytes.subspan(n);
                    idle = 0;
                }
                hub_->pump();
                if (bytes.empty()) {
                    return true;
                }
                if (deadline == Clock::time_point{}) {
                    deadline = Clock::now() + c_->send_timeout;
                } else if (Clock::now() >= deadline) {
                    return false;
                }
            }
            breathe(idle);
        }
    }

    std::ptrdiff_t receive(std::span<std::byte> into) override {
        const std::lock_guard lock{hub_->mutex};
        hub_->pump();
        const std::size_t n = std::min<std::size_t>(into.size(), c_->rcv - c_->read);
        if (n == 0) {
            return c_->phase == Phase::ENDED || c_->phase == Phase::CLOSED ? -1 : 0;
        }
        c_->in.read(c_->read, into.first(n));
        c_->read += n;
        // Announce the freed room once it is half the buffer more than last told.
        if (c_->phase == Phase::OPEN
            && c_->read + c_->in.capacity() >= c_->window_told_end + c_->in.capacity() / 2) {
            c_->ack_due = true;
        }
        return static_cast<std::ptrdiff_t>(n);
    }

    void close() noexcept override {
        const std::lock_guard lock{hub_->mutex};
        if (c_->phase != Phase::CLOSED) {
            hub_->close(*c_);
        }
    }

    bool writable() override {
        const std::lock_guard lock{hub_->mutex};
        hub_->pump();
        return c_->phase == Phase::OPEN
               && c_->out.capacity() - (c_->end - c_->una) >= c_->out.capacity() / 3;
    }

    void set_send_timeout(std::chrono::milliseconds limit) noexcept override {
        const std::lock_guard lock{hub_->mutex};
        c_->send_timeout = std::max(limit, std::chrono::milliseconds{1});
    }

private:
    std::shared_ptr<FrameHub::State> hub_;
    std::shared_ptr<Connection> c_;
};

class FrameEndpoint final : public ReplicationEndpoint {
public:
    explicit FrameEndpoint(std::shared_ptr<FrameHub::State> hub) : hub_{std::move(hub)} {}

    ~FrameEndpoint() override {
        const std::lock_guard lock{hub_->mutex};
        hub_->listening = false;
        for (const auto& c : hub_->accepted) {
            hub_->close(*c);
        }
        hub_->accepted.clear();
    }
    FrameEndpoint(const FrameEndpoint&) = delete;
    FrameEndpoint& operator=(const FrameEndpoint&) = delete;

    std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override {
        const Clock::time_point until = Clock::now() + wait;
        std::uint32_t idle = 0;
        while (true) {
            {
                const std::lock_guard lock{hub_->mutex};
                hub_->pump();
                if (!hub_->accepted.empty()) {
                    std::shared_ptr<Connection> c = std::move(hub_->accepted.front());
                    hub_->accepted.pop_front();
                    return std::make_unique<FrameLink>(hub_, std::move(c));
                }
            }
            if (Clock::now() >= until) {
                return nullptr;
            }
            breathe(idle);
        }
    }

private:
    std::shared_ptr<FrameHub::State> hub_;
};

} // namespace

FrameHub::FrameHub(std::unique_ptr<FramePort> port, Config config)
    : state_{std::make_shared<State>(std::move(port), config)} {}

FrameHub::FrameHub(std::unique_ptr<FramePort> port) : FrameHub{std::move(port), Config{}} {}

FrameHub::~FrameHub() = default;

std::unique_ptr<ReplicationEndpoint> FrameHub::listen() {
    const std::lock_guard lock{state_->mutex};
    if (state_->listening) {
        throw std::logic_error{"FrameHub: already listening"};
    }
    state_->listening = true;
    return std::make_unique<FrameEndpoint>(state_);
}

std::unique_ptr<ReplicationLink> FrameHub::connect(std::chrono::milliseconds timeout) {
    const Clock::time_point until =
        Clock::now() + (timeout.count() > 0 ? timeout : std::chrono::milliseconds{1'000});
    std::shared_ptr<Connection> c;
    {
        const std::lock_guard lock{state_->mutex};
        std::uint64_t id = 0;
        while (id == 0 || state_->connections.contains(id)) {
            id = state_->random();
        }
        c = std::make_shared<Connection>(id, Phase::OPENING, state_->config);
        state_->connections.emplace(id, c);
    }
    std::uint32_t idle = 0;
    while (true) {
        {
            const std::lock_guard lock{state_->mutex};
            state_->pump();
            if (c->phase == Phase::OPEN) {
                return std::make_unique<FrameLink>(state_, std::move(c));
            }
            if (c->phase != Phase::OPENING || Clock::now() >= until) {
                state_->connections.erase(c->id);
                return nullptr;
            }
        }
        breathe(idle);
    }
}

FrameHub::Counters FrameHub::counters() const {
    const std::lock_guard lock{state_->mutex};
    return state_->counters;
}

} // namespace oeme::core
