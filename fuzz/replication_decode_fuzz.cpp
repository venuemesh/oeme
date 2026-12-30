// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/replication/replication.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <vector>

namespace {

using namespace oeme::core;

[[noreturn]] void broken(const char* what) {
    std::fprintf(stderr, "replication_decode_fuzz: %s\n", what);
    std::abort();
}

class Input {
public:
    explicit Input(std::span<const std::byte> bytes) : bytes_{bytes} {}
    std::uint64_t take(std::size_t n) {
        std::uint64_t value = 0;
        for (std::size_t i = 0; i < n; ++i) {
            value = (value << 8U)
                    | (at_ < bytes_.size() ? static_cast<std::uint64_t>(bytes_[at_++]) : 0U);
        }
        return value;
    }
    [[nodiscard]] bool done() const noexcept { return at_ >= bytes_.size(); }

private:
    std::span<const std::byte> bytes_;
    std::size_t at_ = 0;
};

struct Message {
    ReplicationHeader header;
    std::vector<std::byte> payload;
};

void headers(std::span<const std::byte> body) {
    if (body.size() < kReplicationHeaderBytes) {
        return;
    }
    const std::optional<ReplicationHeader> header = decode_replication_header(body);
    if (!header.has_value()) {
        return;
    }
    std::array<std::byte, kReplicationHeaderBytes> again{};
    encode_replication_header(*header, again.data());
    if (!std::equal(again.begin(), again.end(), body.begin())) {
        broken("a header that decoded does not encode back to its bytes");
    }
}

void stream(std::span<const std::byte> body) {
    Input in{body};
    std::vector<Message> sent;
    std::vector<std::byte> wire;
    const std::size_t count = 1 + in.take(1) % 8;
    for (std::size_t m = 0; m < count; ++m) {
        Message message;
        message.header.type = static_cast<ReplicationMessage>(1 + in.take(1) % 7);
        message.header.sequence = static_cast<std::int64_t>(in.take(8));
        message.header.epoch = in.take(8);
        message.payload.resize(in.take(1) % 65);
        for (std::byte& b : message.payload) {
            b = static_cast<std::byte>(in.take(1));
        }
        message.header.payload = static_cast<std::uint32_t>(message.payload.size());
        std::array<std::byte, kReplicationHeaderBytes> header{};
        encode_replication_header(message.header, header.data());
        wire.insert(wire.end(), header.begin(), header.end());
        wire.insert(wire.end(), message.payload.begin(), message.payload.end());
        sent.push_back(std::move(message));
    }
    const bool damage = in.take(1) % 2 == 1;
    if (damage) {
        const std::size_t where = in.take(4) % wire.size();
        wire[where] ^= static_cast<std::byte>(1U + in.take(1) % 255U);
    }

    MessageAssembler assembler;
    std::size_t fed = 0;
    std::size_t got = 0;
    bool stopped = false;
    while (fed < wire.size() && !stopped) {
        const std::size_t piece = std::min<std::size_t>(wire.size() - fed, 1 + in.take(1) % 97);
        assembler.feed(std::span<const std::byte>{wire}.subspan(fed, piece));
        fed += piece;
        for (;;) {
            ReplicationHeader header;
            std::span<const std::byte> payload;
            const MessageAssembler::Next next = assembler.next(header, payload);
            if (next == MessageAssembler::Next::NEED_MORE) {
                break;
            }
            if (next == MessageAssembler::Next::DAMAGED) {
                if (!damage) {
                    broken("an undamaged stream was called damaged");
                }
                stopped = true;
                break;
            }
            if (header.payload != payload.size()) {
                broken("a message's payload is not as long as its header says");
            }
            if (!damage) {
                if (got >= sent.size() || header != sent[got].header
                    || !std::equal(payload.begin(), payload.end(), sent[got].payload.begin(),
                                   sent[got].payload.end())) {
                    broken("an undamaged stream gave back another message than was sent");
                }
            }
            ++got;
        }
    }
    if (!damage && got != sent.size()) {
        broken("an undamaged stream did not give back every message");
    }
}

void frames(std::span<const std::byte> body) {
    if (!journal_frame_intact(body)) {
        return;
    }
    const JournalEnd end = read_journal(body, [](const OrderCommand&, std::int64_t) {});
    if (end == JournalEnd::TORN_TAIL || end == JournalEnd::WRONG_VERSION) {
        broken("a frame called intact reads as torn or of another version");
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};
    switch (data[0] % 3) {
    case 0:
        headers(body);
        break;
    case 1:
        stream(body);
        break;
    default:
        frames(body);
        break;
    }
    return 0;
}
