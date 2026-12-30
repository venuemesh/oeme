// SPDX-License-Identifier: Apache-2.0

#pragma once

// Header, 32 bytes LE: "ECR"+version (4), type (1), 3 zeros, sequence (8), epoch (8), payload
// length (4), CRC-32 of the first 28 (4). Its own checksum makes the length trustworthy.

#include "oeme/core/persistence/journal.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace oeme::core {

enum class ReplicationMessage : std::uint8_t {
    /// Held sequence (-1: none), fingerprint, nonce if keyed; a newer epoch fences the primary.
    HELLO = 1,
    /// An empty one still advances the standby.
    FRAME = 2,
    /// Cumulative.
    ACK = 3,
    PROBE = 4,
    PROBE_RESULT = 5,
    /// The standby's oldest snapshot is at `sequence`; the journal before it may go.
    RETAIN = 6,
    HEARTBEAT = 7,
    CHALLENGE = 8,
    PROOF = 9,
    /// Sent before any frame with a record past `sequence`: both sides take the state hash there.
    MARK = 10,
    /// Sent after every frame with a record before `sequence`: an open mark there is taken now.
    REACHED = 11,
    /// This run began at `sequence` of the payload's run; a standby holding exactly that continues.
    NEXT_RUN = 12,
    NEEDS_SEED = 13,
    /// Headed by `SeedPiece`.
    SEED = 14,
    SEED_END = 15,
    /// On restart: the primary holds up to `sequence`; the standby sends the frames after.
    FETCH = 16,
    FETCHED = 17,
    /// Switchover: all to `sequence` sent, lease given up; the standby promotes on holding it.
    HANDOVER = 18,
};
inline constexpr ReplicationMessage kLastReplicationMessage = ReplicationMessage::HANDOVER;

/// A HELLO for this sequence asks to be seeded.
inline constexpr std::int64_t kSeedRequest = -2;

/// The head of a SEED's payload, little-endian.
struct SeedPiece {
    std::uint8_t module = 0;
    std::int32_t instance = 0;
    std::uint64_t offset = 0;
    std::uint64_t total = 0;
    std::uint32_t crc = 0; ///< CRC-32 of the whole body
    std::int64_t sequence = 0;
    std::int64_t timestamp = 0;
};
inline constexpr std::size_t kSeedPieceBytes = 48;
inline constexpr std::size_t kSeedPieceData = std::size_t{1} << 20;
void encode_seed_piece(const SeedPiece& piece, std::byte* out) noexcept;
[[nodiscard]] std::optional<SeedPiece> decode_seed_piece(
    std::span<const std::byte> payload) noexcept;

/// A NEXT_RUN's payload: the run it began from, and the state hash it began from.
inline constexpr std::size_t kNextRunHeadBytes = 8;
/// A SEED_END's payload: the snapshot's id and its count of bodies.
inline constexpr std::size_t kSeedEndBytes = 16;

/// "ECR" in the top three bytes; the low byte is the version.
inline constexpr std::uint32_t kReplicationMagic = 0x4543'5200U;
/// Moves with the journal version: frames travel as written, so a mismatch fails at the header.
inline constexpr std::uint32_t kReplicationVersion = 1;

/// A HELLO's payload: the configuration fingerprint, eight bytes little-endian.
inline constexpr std::size_t kHelloPayloadBytes = 8;
[[nodiscard]] std::array<std::byte, kHelloPayloadBytes> hello_payload(
    std::uint64_t fingerprint) noexcept;
[[nodiscard]] std::optional<std::uint64_t> hello_fingerprint(
    std::span<const std::byte> payload) noexcept;
inline constexpr std::size_t kReplicationHeaderBytes = 32;
/// The largest payload a reader believes: a journal frame's bound and its header.
inline constexpr std::size_t kMaxReplicationPayload = kMaxFrameBytes + kFrameHeaderBytes;

struct ReplicationHeader {
    ReplicationMessage type = ReplicationMessage::FRAME;
    std::int64_t sequence = 0;
    std::uint64_t epoch = 0;
    std::uint32_t payload = 0;

    friend bool operator==(const ReplicationHeader&, const ReplicationHeader&) = default;
};

void encode_replication_header(const ReplicationHeader& header, std::byte* out) noexcept;

[[nodiscard]] std::optional<ReplicationHeader> decode_replication_header(
    std::span<const std::byte> bytes) noexcept;

[[nodiscard]] bool journal_frame_intact(std::span<const std::byte> frame) noexcept;

class MessageAssembler {
public:
    void feed(std::span<const std::byte> bytes);

    enum class Next {
        MESSAGE,
        NEED_MORE,
        DAMAGED,
    };

    [[nodiscard]] Next next(ReplicationHeader& header, std::span<const std::byte>& payload);

    void set_trailer(std::size_t bytes) noexcept { trailer_bytes_ = bytes; }
    [[nodiscard]] std::span<const std::byte> header_bytes() const noexcept;
    [[nodiscard]] std::span<const std::byte> trailer() const noexcept;

    [[nodiscard]] std::size_t buffered() const noexcept { return buffer_.size() - begin_; }

private:
    std::vector<std::byte> buffer_;
    std::size_t begin_ = 0;
    std::size_t trailer_bytes_ = 0;
    std::size_t last_at_ = 0;
    std::size_t last_payload_ = 0;
};

class ReplicationLink {
public:
    virtual ~ReplicationLink();

    [[nodiscard]] virtual bool send(std::span<const std::byte> bytes) = 0;

    [[nodiscard]] virtual std::ptrdiff_t receive(std::span<std::byte> into) = 0;

    virtual void close() noexcept = 0;

    [[nodiscard]] virtual bool writable() { return true; }

    virtual void set_send_timeout(std::chrono::milliseconds limit) noexcept {
        static_cast<void>(limit);
    }

    [[nodiscard]] virtual std::chrono::microseconds busy_poll() const noexcept { return {}; }
};

class ReplicationEndpoint {
public:
    virtual ~ReplicationEndpoint();

    [[nodiscard]] virtual std::unique_ptr<ReplicationLink> accept(
        std::chrono::milliseconds wait) = 0;
};

[[nodiscard]] std::pair<std::unique_ptr<ReplicationLink>, std::unique_ptr<ReplicationLink>>
memory_link_pair();

class MemoryEndpoint final : public ReplicationEndpoint {
public:
    MemoryEndpoint();
    ~MemoryEndpoint() override;
    MemoryEndpoint(const MemoryEndpoint&) = delete;
    MemoryEndpoint& operator=(const MemoryEndpoint&) = delete;

    [[nodiscard]] std::unique_ptr<ReplicationLink> connect();
    [[nodiscard]] std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override;

private:
    struct State;
    std::unique_ptr<State> state_;
};

struct TcpTuning {
    std::chrono::microseconds busy_poll{0};
};

class TcpEndpoint final : public ReplicationEndpoint {
public:
    explicit TcpEndpoint(std::uint16_t port,
                         const std::string& address = "0.0.0.0",
                         TcpTuning tuning = {});
    ~TcpEndpoint() override;
    TcpEndpoint(const TcpEndpoint&) = delete;
    TcpEndpoint& operator=(const TcpEndpoint&) = delete;

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] std::unique_ptr<ReplicationLink> accept(std::chrono::milliseconds wait) override;
    [[nodiscard]] std::unique_ptr<ReplicationLink> accept_from(std::chrono::milliseconds wait,
                                                               std::uint32_t& peer);

private:
    int listener_ = -1;
    std::uint16_t port_ = 0;
    TcpTuning tuning_;
};

[[nodiscard]] std::unique_ptr<ReplicationLink> tcp_connect(
    const std::string& host,
    std::uint16_t port,
    std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
    TcpTuning tuning = {});

class SnapshotStorage;

[[nodiscard]] std::optional<std::int64_t> journal_first_record(SnapshotStorage& store,
                                                               std::int64_t base,
                                                               std::int32_t partition);

/// Never the last partition.
std::size_t drop_journal_before(SnapshotStorage& store, std::int64_t base, std::int64_t sequence);

[[nodiscard]] std::vector<std::int64_t> journal_bases(SnapshotStorage& store);

class JournalReader {
public:
    JournalReader(SnapshotStorage& store, std::int64_t base);

    [[nodiscard]] bool seek(std::int64_t held);

    enum class Seek {
        MORE,
        FOUND,
        NONE,
    };
    [[nodiscard]] Seek begin_seek(std::int64_t held);
    [[nodiscard]] Seek seek_step();
    /// A primary's base 0 begins at partition 1: unjournaled commands may have used earlier ones.
    void base_zero_begins_run() noexcept { base_zero_begins_run_ = true; }

    [[nodiscard]] bool begin_at_start();

    struct Frame {
        std::span<const std::byte> bytes;
        std::int64_t last = -1;
    };
    enum class Next {
        FRAME,
        NOT_YET,
        DAMAGED,
    };
    [[nodiscard]] Next next(Frame& frame);

    [[nodiscard]] std::int64_t base() const noexcept { return base_; }

private:
    [[nodiscard]] std::optional<std::size_t> ensure(std::size_t bytes);
    enum class Step {
        STAY,
        MOVED,
        UNREADABLE,
    };
    [[nodiscard]] Step advance();
    /// An unreadable frame before where the store wrote to is damage, not a torn tail.
    [[nodiscard]] bool written_past(std::size_t end) const;
    [[nodiscard]] std::optional<std::int64_t> first_record(std::int32_t partition);

    SnapshotStorage* store_;
    std::int64_t base_;
    std::vector<std::int32_t> partitions_;
    std::size_t index_ = 0;
    std::size_t offset_ = 0;
    std::vector<std::byte> buffer_;
    std::size_t buffer_at_ = 0; ///< the partition offset of `buffer_[0]`
    /// The partition whose tail was read again once a later one was seen; -1, none.
    std::int32_t tail_read_again_ = -1;
    bool base_zero_begins_run_ = false;
    /// Binary search: partitions before `low_` begin at or before `target_`, from `high_` after it.
    std::int64_t target_ = 0;
    std::size_t low_ = 0;
    std::size_t high_ = 0;
};

/// A message that does not fit at the ring's end wraps whole.
class RetainedMessages {
public:
    RetainedMessages(std::size_t bytes, std::size_t entries);

    [[nodiscard]] std::byte* reserve(std::size_t size) noexcept;
    void commit(std::size_t size, std::int64_t sequence) noexcept;

    void release(std::int64_t acknowledged) noexcept;

    template <typename Fn>
    bool each_after(std::int64_t after, Fn&& fn) const {
        for (std::size_t i = 0; i < count_; ++i) {
            const Entry& entry = entries_[(first_ + i) & entry_mask_];
            if (entry.sequence > after
                && !fn(std::span<const std::byte>{bytes_.get() + entry.offset, entry.size},
                       entry.sequence)) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] std::int64_t released_to() const noexcept { return released_to_; }
    void set_released_to(std::int64_t sequence) noexcept { released_to_ = sequence; }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }
    [[nodiscard]] std::size_t bytes_held() const noexcept { return used_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

private:
    struct Entry {
        std::size_t offset = 0;
        std::size_t size = 0;
        std::size_t span = 0; ///< `size` plus the bytes skipped at the end of the ring before it
        std::int64_t sequence = 0;
    };

    std::unique_ptr<std::byte[]> bytes_;
    std::size_t capacity_;
    std::vector<Entry> entries_;
    std::size_t entry_mask_;
    std::size_t first_ = 0;
    std::size_t count_ = 0;
    std::size_t write_ = 0;
    std::size_t used_ = 0; ///< bytes held, the skipped ones included
    std::size_t reserved_at_ = 0;
    std::size_t reserved_skip_ = 0;
    std::int64_t released_to_ = -1;
};

} // namespace oeme::core
