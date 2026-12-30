// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/replication.hpp"

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/common/crc32.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <system_error>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace oeme::core {

namespace {

void put_u32(std::byte* out, std::uint32_t value) noexcept {
    for (int i = 0; i < 4; ++i) {
        out[i] = static_cast<std::byte>(value >> (8 * i));
    }
}

void put_u64(std::byte* out, std::uint64_t value) noexcept {
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<std::byte>(value >> (8 * i));
    }
}

std::uint32_t get_u32(const std::byte* in) noexcept {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) {
        value |= static_cast<std::uint32_t>(in[i]) << (8 * i);
    }
    return value;
}

std::uint64_t get_u64(const std::byte* in) noexcept {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value |= static_cast<std::uint64_t>(in[i]) << (8 * i);
    }
    return value;
}

bool known(std::uint8_t type) noexcept {
    return type >= static_cast<std::uint8_t>(ReplicationMessage::HELLO)
           && type <= static_cast<std::uint8_t>(kLastReplicationMessage);
}

} // namespace

std::array<std::byte, kHelloPayloadBytes> hello_payload(std::uint64_t fingerprint) noexcept {
    std::array<std::byte, kHelloPayloadBytes> out{};
    put_u64(out.data(), fingerprint);
    return out;
}

std::optional<std::uint64_t> hello_fingerprint(std::span<const std::byte> payload) noexcept {
    if (payload.size() != kHelloPayloadBytes) {
        return std::nullopt;
    }
    return get_u64(payload.data());
}

void encode_seed_piece(const SeedPiece& piece, std::byte* out) noexcept {
    out[0] = static_cast<std::byte>(piece.module);
    out[1] = out[2] = out[3] = std::byte{0};
    put_u32(out + 4, static_cast<std::uint32_t>(piece.instance));
    put_u64(out + 8, piece.offset);
    put_u64(out + 16, piece.total);
    put_u32(out + 24, piece.crc);
    put_u32(out + 28, 0);
    put_u64(out + 32, static_cast<std::uint64_t>(piece.sequence));
    put_u64(out + 40, static_cast<std::uint64_t>(piece.timestamp));
}

std::optional<SeedPiece> decode_seed_piece(std::span<const std::byte> payload) noexcept {
    if (payload.size() < kSeedPieceBytes) {
        return std::nullopt;
    }
    const std::byte* in = payload.data();
    SeedPiece piece{.module = static_cast<std::uint8_t>(in[0]),
                    .instance = static_cast<std::int32_t>(get_u32(in + 4)),
                    .offset = get_u64(in + 8),
                    .total = get_u64(in + 16),
                    .crc = get_u32(in + 24),
                    .sequence = static_cast<std::int64_t>(get_u64(in + 32)),
                    .timestamp = static_cast<std::int64_t>(get_u64(in + 40))};
    const std::uint64_t data = payload.size() - kSeedPieceBytes;
    if (piece.offset > piece.total || data > piece.total - piece.offset) {
        return std::nullopt;
    }
    return piece;
}

void encode_replication_header(const ReplicationHeader& header, std::byte* out) noexcept {
    put_u32(out, kReplicationMagic | kReplicationVersion);
    out[4] = static_cast<std::byte>(header.type);
    out[5] = out[6] = out[7] = std::byte{0};
    put_u64(out + 8, static_cast<std::uint64_t>(header.sequence));
    put_u64(out + 16, header.epoch);
    put_u32(out + 24, header.payload);
    put_u32(out + 28, crc32(std::span<const std::byte>{out, 28}));
}

std::optional<ReplicationHeader> decode_replication_header(
    std::span<const std::byte> bytes) noexcept {
    if (bytes.size() < kReplicationHeaderBytes) {
        return std::nullopt;
    }
    const std::byte* in = bytes.data();
    if (crc32(bytes.first(28)) != get_u32(in + 28)) {
        return std::nullopt;
    }
    if (get_u32(in) != (kReplicationMagic | kReplicationVersion)) {
        return std::nullopt;
    }
    const auto type = static_cast<std::uint8_t>(in[4]);
    const std::uint32_t payload = get_u32(in + 24);
    if (!known(type) || in[5] != std::byte{0} || in[6] != std::byte{0} || in[7] != std::byte{0}
        || payload > kMaxReplicationPayload) {
        return std::nullopt;
    }
    return ReplicationHeader{.type = static_cast<ReplicationMessage>(type),
                             .sequence = static_cast<std::int64_t>(get_u64(in + 8)),
                             .epoch = get_u64(in + 16),
                             .payload = payload};
}

bool journal_frame_intact(std::span<const std::byte> frame) noexcept {
    if (frame.size() < kFrameHeaderBytes) {
        return false;
    }
    BytesReader in{frame};
    const auto tag = static_cast<std::uint32_t>(*in.read_i32());
    const std::int32_t length = *in.read_i32();
    const auto payload_crc = static_cast<std::uint32_t>(*in.read_i32());
    const auto header_crc = static_cast<std::uint32_t>(*in.read_i32());
    if (crc32(frame.first(kFrameHeaderBytes - 4)) != header_crc
        || tag != (kJournalMagic | kJournalVersion) || length <= 0
        || static_cast<std::size_t>(length) != frame.size() - kFrameHeaderBytes) {
        return false;
    }
    return crc32(frame.subspan(kFrameHeaderBytes)) == payload_crc;
}

void MessageAssembler::feed(std::span<const std::byte> bytes) {
    if (begin_ != 0 && begin_ * 2 >= buffer_.size()) {
        buffer_.erase(buffer_.begin(), buffer_.begin() + static_cast<std::ptrdiff_t>(begin_));
        begin_ = 0;
    }
    buffer_.insert(buffer_.end(), bytes.begin(), bytes.end());
}

MessageAssembler::Next MessageAssembler::next(ReplicationHeader& header,
                                              std::span<const std::byte>& payload) {
    const std::span<const std::byte> rest{buffer_.data() + begin_, buffer_.size() - begin_};
    if (rest.size() < kReplicationHeaderBytes) {
        return Next::NEED_MORE;
    }
    const std::optional<ReplicationHeader> decoded = decode_replication_header(rest);
    if (!decoded.has_value()) {
        return Next::DAMAGED;
    }
    if (rest.size() - kReplicationHeaderBytes < decoded->payload + trailer_bytes_) {
        return Next::NEED_MORE;
    }
    header = *decoded;
    payload = rest.subspan(kReplicationHeaderBytes, decoded->payload);
    last_at_ = begin_;
    last_payload_ = decoded->payload;
    begin_ += kReplicationHeaderBytes + decoded->payload + trailer_bytes_;
    return Next::MESSAGE;
}

std::span<const std::byte> MessageAssembler::header_bytes() const noexcept {
    return {buffer_.data() + last_at_, kReplicationHeaderBytes};
}

std::span<const std::byte> MessageAssembler::trailer() const noexcept {
    return {buffer_.data() + last_at_ + kReplicationHeaderBytes + last_payload_, trailer_bytes_};
}

ReplicationLink::~ReplicationLink() = default;
ReplicationEndpoint::~ReplicationEndpoint() = default;

namespace {

struct Pipe {
    std::mutex mutex;
    std::deque<std::byte> bytes;
    bool closed = false;
};

class MemoryLink final : public ReplicationLink {
public:
    MemoryLink(std::shared_ptr<Pipe> out, std::shared_ptr<Pipe> in)
        : out_{std::move(out)}, in_{std::move(in)} {}
    ~MemoryLink() override { close(); }
    MemoryLink(const MemoryLink&) = delete;
    MemoryLink& operator=(const MemoryLink&) = delete;

    bool send(std::span<const std::byte> bytes) override {
        const std::lock_guard lock{out_->mutex};
        if (out_->closed) {
            return false;
        }
        out_->bytes.insert(out_->bytes.end(), bytes.begin(), bytes.end());
        return true;
    }

    std::ptrdiff_t receive(std::span<std::byte> into) override {
        const std::lock_guard lock{in_->mutex};
        if (in_->bytes.empty()) {
            return in_->closed ? -1 : 0;
        }
        const std::size_t n = std::min(into.size(), in_->bytes.size());
        std::copy_n(in_->bytes.begin(), n, into.begin());
        in_->bytes.erase(in_->bytes.begin(), in_->bytes.begin() + static_cast<std::ptrdiff_t>(n));
        return static_cast<std::ptrdiff_t>(n);
    }

    void close() noexcept override {
        for (Pipe* pipe : {out_.get(), in_.get()}) {
            const std::lock_guard lock{pipe->mutex};
            pipe->closed = true;
        }
    }

private:
    std::shared_ptr<Pipe> out_;
    std::shared_ptr<Pipe> in_;
};

} // namespace

std::pair<std::unique_ptr<ReplicationLink>, std::unique_ptr<ReplicationLink>> memory_link_pair() {
    auto a_to_b = std::make_shared<Pipe>();
    auto b_to_a = std::make_shared<Pipe>();
    return {std::make_unique<MemoryLink>(a_to_b, b_to_a),
            std::make_unique<MemoryLink>(b_to_a, a_to_b)};
}

struct MemoryEndpoint::State {
    std::mutex mutex;
    std::condition_variable arrived;
    std::deque<std::unique_ptr<ReplicationLink>> waiting;
};

MemoryEndpoint::MemoryEndpoint() : state_{std::make_unique<State>()} {}
MemoryEndpoint::~MemoryEndpoint() = default;

std::unique_ptr<ReplicationLink> MemoryEndpoint::connect() {
    auto [primary, standby] = memory_link_pair();
    {
        const std::lock_guard lock{state_->mutex};
        state_->waiting.push_back(std::move(primary));
    }
    state_->arrived.notify_all();
    return std::move(standby);
}

std::unique_ptr<ReplicationLink> MemoryEndpoint::accept(std::chrono::milliseconds wait) {
    std::unique_lock lock{state_->mutex};
    if (!state_->arrived.wait_for(lock, wait, [this] { return !state_->waiting.empty(); })) {
        return nullptr;
    }
    std::unique_ptr<ReplicationLink> link = std::move(state_->waiting.front());
    state_->waiting.pop_front();
    return link;
}

namespace {

class TcpLink final : public ReplicationLink {
public:
    TcpLink(int fd, TcpTuning tuning) : fd_{fd} {
        const int one = 1;
        static_cast<void>(::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)));
        // Read back what is in force: a kernel may refuse it.
        if (tuning.busy_poll.count() > 0) {
            const auto wanted = static_cast<int>(
                std::min<std::int64_t>(tuning.busy_poll.count(), std::numeric_limits<int>::max()));
            static_cast<void>(::setsockopt(fd_, SOL_SOCKET, SO_BUSY_POLL, &wanted, sizeof(wanted)));
        }
        int held = 0;
        socklen_t size = sizeof(held);
        if (::getsockopt(fd_, SOL_SOCKET, SO_BUSY_POLL, &held, &size) == 0) {
            busy_poll_ = std::chrono::microseconds{held};
        }
    }
    ~TcpLink() override {
        close();
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    TcpLink(const TcpLink&) = delete;
    TcpLink& operator=(const TcpLink&) = delete;

    /// One deadline for the whole message, so a standby reading in dribbles cannot stretch it.
    bool send(std::span<const std::byte> bytes) override {
        const auto deadline = std::chrono::steady_clock::now() + send_timeout_;
        while (!bytes.empty()) {
            const ssize_t sent =
                ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
            if (sent > 0) {
                bytes = bytes.subspan(static_cast<std::size_t>(sent));
                continue;
            }
            if (sent < 0 && errno != EINTR && errno != EAGAIN) {
                return false;
            }
            const auto left = std::chrono::ceil<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now());
            if (left.count() <= 0) {
                return false;
            }
            pollfd one{.fd = fd_, .events = POLLOUT, .revents = 0};
            if (::poll(&one, 1, static_cast<int>(std::min<std::int64_t>(left.count(), 1'000))) < 0
                && errno != EINTR) {
                return false;
            }
        }
        return true;
    }

    std::ptrdiff_t receive(std::span<std::byte> into) override {
        for (;;) {
            const ssize_t got = ::recv(fd_, into.data(), into.size(), MSG_DONTWAIT);
            if (got > 0) {
                return got;
            }
            if (got == 0) {
                return -1;
            }
            if (errno == EINTR) {
                continue;
            }
            // EWOULDBLOCK is EAGAIN on Linux; -Wlogical-op refuses naming both.
            return errno == EAGAIN ? 0 : -1;
        }
    }

    void close() noexcept override {
        // Called from any thread, more than once: on a standby's verdict, at its stop, and on a
        // failure elsewhere.
        if (!shut_.exchange(true, std::memory_order_acq_rel)) {
            static_cast<void>(::shutdown(fd_, SHUT_RDWR));
        }
    }

    bool writable() override {
        // POLLOUT is set once a third of the send buffer is free.
        pollfd one{.fd = fd_, .events = POLLOUT, .revents = 0};
        return ::poll(&one, 1, 0) > 0 && (one.revents & (POLLOUT | POLLERR | POLLHUP)) != 0;
    }

    void set_send_timeout(std::chrono::milliseconds limit) noexcept override {
        send_timeout_ = std::max(limit, std::chrono::milliseconds{1});
    }

    [[nodiscard]] std::chrono::microseconds busy_poll() const noexcept override {
        return busy_poll_;
    }

private:
    int fd_;
    std::atomic<bool> shut_{false};
    std::chrono::microseconds busy_poll_{0};
    // Bounds `send`, so a stuck standby cannot hold the replicator.
    std::chrono::milliseconds send_timeout_{1'000};
};

} // namespace

TcpEndpoint::TcpEndpoint(std::uint16_t port, const std::string& address, TcpTuning tuning)
    : tuning_{tuning} {
    // Non-blocking, so a connection gone between `poll` and `accept4` cannot block
    // the replicator's thread. On Linux accepted sockets do not inherit the flag.
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (listener_ < 0) {
        throw std::system_error{errno, std::generic_category(), "replication: socket()"};
    }
    const int one = 1;
    static_cast<void>(::setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)));
    sockaddr_in where{};
    where.sin_family = AF_INET;
    where.sin_port = htons(port);
    if (::inet_pton(AF_INET, address.c_str(), &where.sin_addr) != 1) {
        ::close(listener_);
        throw std::system_error{std::make_error_code(std::errc::invalid_argument),
                                "replication: " + address + " is not an IPv4 address"};
    }
    if (::bind(listener_, reinterpret_cast<const sockaddr*>(&where), sizeof(where)) != 0
        || ::listen(listener_, 4) != 0) {
        const int error = errno; // before the close, which may change it
        ::close(listener_);
        throw std::system_error{error, std::generic_category(),
                                "replication: cannot listen on " + address + ":"
                                    + std::to_string(port)};
    }
    socklen_t length = sizeof(where);
    static_cast<void>(::getsockname(listener_, reinterpret_cast<sockaddr*>(&where), &length));
    port_ = ntohs(where.sin_port);
}

TcpEndpoint::~TcpEndpoint() {
    if (listener_ >= 0) {
        ::close(listener_);
    }
}

std::unique_ptr<ReplicationLink> TcpEndpoint::accept(std::chrono::milliseconds wait) {
    std::uint32_t peer = 0;
    return accept_from(wait, peer);
}

std::unique_ptr<ReplicationLink> TcpEndpoint::accept_from(std::chrono::milliseconds wait,
                                                          std::uint32_t& peer) {
    peer = 0;
    pollfd ready{.fd = listener_, .events = POLLIN, .revents = 0};
    if (::poll(&ready, 1, static_cast<int>(wait.count())) <= 0) {
        return nullptr;
    }
    sockaddr_in from{};
    socklen_t from_bytes = sizeof(from);
    const int fd =
        ::accept4(listener_, reinterpret_cast<sockaddr*>(&from), &from_bytes, SOCK_CLOEXEC);
    if (fd < 0) {
        return nullptr;
    }
    if (from_bytes >= sizeof(from) && from.sin_family == AF_INET) {
        peer = ntohl(from.sin_addr.s_addr);
    }
    return std::make_unique<TcpLink>(fd, tuning_);
}

std::unique_ptr<ReplicationLink> tcp_connect(const std::string& host,
                                             std::uint16_t port,
                                             std::chrono::milliseconds timeout,
                                             TcpTuning tuning) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* found = nullptr;
    if (::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &found) != 0
        || found == nullptr) {
        return nullptr;
    }
    std::unique_ptr<ReplicationLink> link;
    for (const addrinfo* at = found; at != nullptr && link == nullptr; at = at->ai_next) {
        const int fd = ::socket(at->ai_family, at->ai_socktype | SOCK_CLOEXEC, at->ai_protocol);
        if (fd < 0) {
            continue;
        }
        bool connected = false;
        if (timeout.count() <= 0) {
            connected = ::connect(fd, at->ai_addr, at->ai_addrlen) == 0;
        } else {
            const int flags = ::fcntl(fd, F_GETFL);
            if (flags >= 0 && ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0) {
                if (::connect(fd, at->ai_addr, at->ai_addrlen) == 0) {
                    connected = true;
                } else if (errno == EINPROGRESS) {
                    pollfd wait{.fd = fd, .events = POLLOUT, .revents = 0};
                    int error = 0;
                    socklen_t size = sizeof(error);
                    connected = ::poll(&wait, 1, static_cast<int>(timeout.count())) == 1
                                && ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) == 0
                                && error == 0;
                }
                connected = connected && ::fcntl(fd, F_SETFL, flags) == 0;
            }
        }
        if (connected) {
            link = std::make_unique<TcpLink>(fd, tuning);
        } else {
            ::close(fd);
        }
    }
    ::freeaddrinfo(found);
    return link;
}

namespace {

std::optional<std::size_t> frame_length(std::span<const std::byte> header) noexcept {
    BytesReader in{header};
    const auto tag = static_cast<std::uint32_t>(*in.read_i32());
    const std::int32_t length = *in.read_i32();
    static_cast<void>(in.read_i32());
    const auto header_crc = static_cast<std::uint32_t>(*in.read_i32());
    if (crc32(header.first(kFrameHeaderBytes - 4)) != header_crc
        || tag != (kJournalMagic | kJournalVersion) || length <= 0
        || static_cast<std::size_t>(length) > kMaxFrameBytes) {
        return std::nullopt;
    }
    return kFrameHeaderBytes + static_cast<std::size_t>(length);
}

std::optional<std::pair<std::int64_t, std::int64_t>> frame_records(
    std::span<const std::byte> frame) {
    std::int64_t first = -1;
    std::int64_t last = -1;
    bool any = false;
    if (!read_journal_records(frame.subspan(kFrameHeaderBytes),
                              [&](const OrderCommand&, std::int64_t sequence) {
                                  if (!any) {
                                      first = sequence;
                                      any = true;
                                  }
                                  last = sequence;
                              })
        || !any) {
        return std::nullopt;
    }
    return std::pair{first, last};
}

constexpr std::size_t kReadAhead = std::size_t{1} << 20;

} // namespace

JournalReader::JournalReader(SnapshotStorage& store, std::int64_t base)
    : store_{&store}, base_{base} {}

std::optional<std::int64_t> journal_first_record(SnapshotStorage& store,
                                                 std::int64_t base,
                                                 std::int32_t partition) {
    std::array<std::byte, kFrameHeaderBytes> header{};
    const std::optional<std::size_t> got = store.read_journal_at(base, partition, 0, header);
    if (!got.has_value() || *got < header.size()) {
        return std::nullopt;
    }
    const std::optional<std::size_t> length = frame_length(header);
    if (!length.has_value()) {
        return std::nullopt;
    }
    std::vector<std::byte> frame(*length);
    const std::optional<std::size_t> whole = store.read_journal_at(base, partition, 0, frame);
    if (!whole.has_value() || *whole < frame.size() || !journal_frame_intact(frame)) {
        return std::nullopt;
    }
    const auto records = frame_records(frame);
    return records.has_value() ? std::optional<std::int64_t>{records->first} : std::nullopt;
}

std::size_t drop_journal_before(SnapshotStorage& store, std::int64_t base, std::int64_t sequence) {
    std::vector<std::int32_t> partitions;
    try {
        partitions = store.journal_partitions(base);
    } catch (const JournalUnreadable&) {
        return 0;
    }
    std::size_t dropped = 0;
    for (std::size_t i = 0; i + 1 < partitions.size(); ++i) {
        const std::optional<std::int64_t> next =
            journal_first_record(store, base, partitions[i + 1]);
        if (!next.has_value() || *next > sequence + 1
            || !store.drop_journal_partition(base, partitions[i])) {
            break;
        }
        ++dropped;
    }
    return dropped;
}

std::optional<std::int64_t> JournalReader::first_record(std::int32_t partition) {
    return journal_first_record(*store_, base_, partition);
}

bool JournalReader::seek(std::int64_t held) {
    Seek step = begin_seek(held);
    while (step == Seek::MORE) {
        step = seek_step();
    }
    return step == Seek::FOUND;
}

JournalReader::Seek JournalReader::begin_seek(std::int64_t held) {
    try {
        partitions_ = store_->journal_partitions(base_);
    } catch (const JournalUnreadable&) {
        partitions_.clear();
        return Seek::NONE;
    }
    target_ = held + 1;
    low_ = 0;
    high_ = partitions_.size();
    return high_ == 0 ? Seek::NONE : Seek::MORE;
}

bool JournalReader::begin_at_start() {
    try {
        partitions_ = store_->journal_partitions(base_);
    } catch (const JournalUnreadable&) {
        partitions_.clear();
    }
    if (partitions_.empty() || partitions_.front() != 1) {
        partitions_.clear();
        return false;
    }
    index_ = 0;
    offset_ = 0;
    buffer_.clear();
    buffer_at_ = 0;
    return true;
}

std::vector<std::int64_t> journal_bases(SnapshotStorage& store) {
    std::vector<std::int64_t> bases = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    // Also bases of snapshots never made whole: the journal moves to a base before its snapshot
    // is stored, so a catch-up that skipped one would lose its commands.
    const std::vector<std::int64_t> journaled = store.journal_base_ids();
    bases.insert(bases.end(), journaled.begin(), journaled.end());
    bases.push_back(0);
    if (const std::optional<std::int64_t> now = store.journal_base_now(); now.has_value()) {
        bases.push_back(*now);
    }
    std::ranges::sort(bases);
    const auto [first, last] = std::ranges::unique(bases);
    bases.erase(first, last);
    std::erase_if(bases, [&store](std::int64_t base) {
        try {
            return store.journal_partitions(base).empty();
        } catch (const JournalUnreadable&) {
            return true;
        }
    });
    return bases;
}

JournalReader::Seek JournalReader::seek_step() {
    if (low_ < high_) {
        // A partition with no whole frame yet is the one being written: it sorts after any target.
        const std::size_t middle = low_ + (high_ - low_) / 2;
        const std::optional<std::int64_t> first = first_record(partitions_[middle]);
        if (first.has_value() && *first <= target_) {
            low_ = middle + 1;
        } else {
            high_ = middle;
        }
        if (low_ < high_) {
            return Seek::MORE;
        }
    }
    if (low_ == 0) {
        // Before a run's first record: unjournaled commands may have used those sequences and
        // nothing older holds them, so start at partition 1 while it is kept.
        if (!base_zero_begins_run_ || base_ != 0 || partitions_.empty()
            || partitions_.front() != 1) {
            partitions_.clear();
            return Seek::NONE;
        }
        low_ = 1;
    }
    index_ = low_ - 1;
    offset_ = 0;
    buffer_.clear();
    buffer_at_ = 0;
    return Seek::FOUND;
}

std::optional<std::size_t> JournalReader::ensure(std::size_t bytes) {
    if (offset_ >= buffer_at_ && offset_ + bytes <= buffer_at_ + buffer_.size()) {
        return bytes;
    }
    buffer_.resize(std::max(bytes, kReadAhead));
    const std::optional<std::size_t> got =
        store_->read_journal_at(base_, partitions_[index_], offset_, buffer_);
    if (!got.has_value()) {
        buffer_.clear();
        return std::nullopt;
    }
    buffer_.resize(*got);
    buffer_at_ = offset_;
    return std::min(bytes, *got);
}

JournalReader::Step JournalReader::advance() {
    // List again, since a partition may have begun; find the current one by number,
    // since earlier ones may have been deleted.
    const std::int32_t current = partitions_[index_];
    try {
        partitions_ = store_->journal_partitions(base_);
    } catch (const JournalUnreadable&) {
        // Not the end of the journal: what it would have listed is unknown.
        partitions_ = {current};
        index_ = 0;
        return Step::UNREADABLE;
    }
    const auto after = std::ranges::upper_bound(partitions_, current);
    const bool listed = std::ranges::binary_search(partitions_, current);
    if (after == partitions_.end()) {
        if (!listed) {
            partitions_.push_back(current);
        }
        index_ =
            static_cast<std::size_t>(std::ranges::find(partitions_, current) - partitions_.begin());
        return Step::STAY;
    }
    buffer_.clear();
    buffer_at_ = 0;
    if (listed && tail_read_again_ != current) {
        // A later partition means this one is finished; reread its tail for what was written
        // after the read that found its end.
        tail_read_again_ = current;
        index_ =
            static_cast<std::size_t>(std::ranges::find(partitions_, current) - partitions_.begin());
        return Step::MOVED;
    }
    index_ = static_cast<std::size_t>(after - partitions_.begin());
    offset_ = 0;
    return Step::MOVED;
}

bool JournalReader::written_past(std::size_t end) const {
    const std::optional<SnapshotStorage::JournalPosition> position = store_->journal_position_now();
    return position.has_value() && position->base == base_ && index_ < partitions_.size()
           && position->partition == partitions_[index_] && position->written >= end;
}

JournalReader::Next JournalReader::next(Frame& frame) {
    if (partitions_.empty()) {
        return Next::NOT_YET;
    }
    for (;;) {
        const std::optional<std::size_t> head = ensure(kFrameHeaderBytes);
        if (!head.has_value()) {
            return Next::DAMAGED;
        }
        std::optional<std::size_t> length;
        if (*head == kFrameHeaderBytes) {
            length = frame_length(std::span<const std::byte>{buffer_}.subspan(offset_ - buffer_at_,
                                                                              kFrameHeaderBytes));
        }
        std::optional<std::size_t> have;
        if (length.has_value()) {
            have = ensure(*length + 1); // one byte beyond, to see whether more follows
            if (!have.has_value()) {
                return Next::DAMAGED;
            }
        }
        if (!length.has_value() || *have < *length) {
            // An invalid header the store has written past is damage; anywhere else it
            // is the end of the partition, torn if another follows.
            if (*head == kFrameHeaderBytes && !length.has_value()
                && written_past(offset_ + kFrameHeaderBytes)) {
                return Next::DAMAGED;
            }
            if (const Step step = advance(); step != Step::MOVED) {
                return step == Step::UNREADABLE ? Next::DAMAGED : Next::NOT_YET;
            }
            continue;
        }
        const std::span<const std::byte> bytes =
            std::span<const std::byte>{buffer_}.subspan(offset_ - buffer_at_, *length);
        const bool more = *have > *length;
        const std::optional<std::pair<std::int64_t, std::int64_t>> records =
            journal_frame_intact(bytes) ? frame_records(bytes) : std::nullopt;
        if (!records.has_value()) {
            if (more || written_past(offset_ + *length)) {
                return Next::DAMAGED;
            }
            if (const Step step = advance(); step != Step::MOVED) {
                return step == Step::UNREADABLE ? Next::DAMAGED : Next::NOT_YET;
            }
            continue;
        }
        offset_ += *length;
        frame = Frame{.bytes = bytes, .last = records->second};
        return Next::FRAME;
    }
}

RetainedMessages::RetainedMessages(std::size_t bytes, std::size_t entries)
    : bytes_{std::make_unique_for_overwrite<std::byte[]>(bytes)},
      capacity_{bytes},
      entries_(std::bit_ceil(std::max<std::size_t>(entries, 2))),
      entry_mask_{entries_.size() - 1} {}

std::byte* RetainedMessages::reserve(std::size_t size) noexcept {
    if (count_ == entries_.size() || size == 0 || size > capacity_) {
        return nullptr;
    }
    const std::size_t free = capacity_ - used_;
    if (write_ + size <= capacity_ && size <= free) {
        reserved_at_ = write_;
        reserved_skip_ = 0;
        return bytes_.get() + write_;
    }
    const std::size_t skip = capacity_ - write_;
    if (skip + size <= free) {
        reserved_at_ = 0;
        reserved_skip_ = skip;
        return bytes_.get();
    }
    return nullptr;
}

void RetainedMessages::commit(std::size_t size, std::int64_t sequence) noexcept {
    entries_[(first_ + count_) & entry_mask_] = Entry{
        .offset = reserved_at_, .size = size, .span = size + reserved_skip_, .sequence = sequence};
    ++count_;
    used_ += size + reserved_skip_;
    write_ = reserved_at_ + size;
    if (write_ == capacity_) {
        write_ = 0;
    }
}

void RetainedMessages::release(std::int64_t acknowledged) noexcept {
    while (count_ != 0 && entries_[first_].sequence <= acknowledged) {
        const Entry& entry = entries_[first_];
        used_ -= entry.span;
        released_to_ = entry.sequence;
        first_ = (first_ + 1) & entry_mask_;
        --count_;
    }
    if (count_ == 0) {
        write_ = 0;
        used_ = 0;
    }
}

} // namespace oeme::core
