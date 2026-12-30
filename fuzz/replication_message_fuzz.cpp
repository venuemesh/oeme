// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

namespace {

using namespace oeme::core;
using oeme::fuzz::broken;
using oeme::fuzz::Input;

constexpr const char* kTarget = "replication_message_fuzz";

void payloads(std::span<const std::byte> body) {
    if (const std::optional<std::uint64_t> fingerprint = hello_fingerprint(body);
        fingerprint.has_value()) {
        const auto again = hello_payload(*fingerprint);
        if (!std::equal(again.begin(), again.end(), body.begin(), body.end())) {
            broken(kTarget, "a HELLO's payload does not encode back to its bytes");
        }
    }
    if (const std::optional<AuthHello> hello = auth_hello(body); hello.has_value()) {
        const auto again = auth_hello_payload(*hello);
        if (!std::equal(again.begin(), again.end(), body.begin(), body.end())) {
            broken(kTarget, "an authenticated HELLO's payload does not encode back to its bytes");
        }
    }
    if (const std::optional<SeedPiece> piece = decode_seed_piece(body); piece.has_value()) {
        if (piece->offset > piece->total
            || body.size() - kSeedPieceBytes > piece->total - piece->offset) {
            broken(kTarget, "a SEED piece reaches past the body it is a piece of");
        }
        std::array<std::byte, kSeedPieceBytes> head{};
        encode_seed_piece(*piece, head.data());
        const std::optional<SeedPiece> again = decode_seed_piece(head);
        if (!again.has_value() || again->module != piece->module
            || again->instance != piece->instance || again->offset != piece->offset
            || again->total != piece->total || again->crc != piece->crc
            || again->sequence != piece->sequence || again->timestamp != piece->timestamp) {
            broken(kTarget, "a SEED piece does not decode as it was encoded");
        }
    }
}

void sealed_stream(std::span<const std::byte> body) {
    Input in{body};
    PeerKey key;
    key.secret.resize(kPeerKeyMinBytes);
    for (std::byte& b : key.secret) {
        b = static_cast<std::byte>(in.take(1));
    }
    key.cluster = "fuzz";
    Greeting greeting;
    greeting.hello_epoch = in.take(8);
    greeting.held = static_cast<std::int64_t>(in.take(8));
    greeting.hello.fingerprint = in.take(8);
    greeting.hello.frame_mac = true;
    greeting.primary_epoch = in.take(8);
    for (std::byte& b : greeting.primary_nonce) {
        b = static_cast<std::byte>(in.take(1));
    }

    MessageSeal sender{key, greeting, PeerRole::PRIMARY};
    MessageSeal receiver{key, greeting, PeerRole::PRIMARY};
    MessageSeal wrong_way{key, greeting, PeerRole::STANDBY};

    std::vector<std::byte> wire;
    const std::size_t count = 1 + in.take(1) % 6;
    for (std::size_t m = 0; m < count; ++m) {
        ReplicationHeader header;
        header.type = static_cast<ReplicationMessage>(
            1 + in.take(1) % static_cast<std::uint64_t>(kLastReplicationMessage));
        header.sequence = static_cast<std::int64_t>(in.take(8));
        header.epoch = in.take(8);
        std::vector<std::byte> payload(in.take(1) % 65);
        for (std::byte& b : payload) {
            b = static_cast<std::byte>(in.take(1));
        }
        header.payload = static_cast<std::uint32_t>(payload.size());
        std::array<std::byte, kReplicationHeaderBytes> head{};
        encode_replication_header(header, head.data());
        const Sha256::Digest tag = sender.seal(head, payload);
        wire.insert(wire.end(), head.begin(), head.end());
        wire.insert(wire.end(), payload.begin(), payload.end());
        wire.insert(wire.end(), tag.begin(), tag.end());
    }
    const bool damage = in.take(1) % 2 == 1;
    if (damage) {
        const std::size_t where = in.take(4) % wire.size();
        wire[where] ^= static_cast<std::byte>(1U + in.take(1) % 255U);
    }

    MessageAssembler assembler;
    assembler.set_trailer(kPeerTagBytes);
    std::size_t fed = 0;
    std::size_t opened = 0;
    bool refused = false;
    while (fed < wire.size() && !refused) {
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
                    broken(kTarget, "an undamaged sealed stream was called damaged");
                }
                refused = true;
                break;
            }
            if (assembler.trailer().size() != kPeerTagBytes) {
                broken(kTarget, "a message's trailer is not a tag long");
            }
            if (opened == 0
                && wrong_way.open(assembler.header_bytes(), payload, assembler.trailer())) {
                broken(kTarget, "a message sealed one way opened the other");
            }
            if (!receiver.open(assembler.header_bytes(), payload, assembler.trailer())) {
                if (!damage) {
                    broken(kTarget, "an undamaged sealed message did not open");
                }
                refused = true;
                break;
            }
            ++opened;
        }
    }
    if (!damage && opened != count) {
        broken(kTarget, "an undamaged sealed stream did not open every message");
    }
    if (damage && !refused && opened == count) {
        broken(kTarget, "a damaged sealed stream opened whole");
    }
}

void key_text(std::span<const std::byte> body) {
    const std::string_view text{reinterpret_cast<const char*>(body.data()), body.size()};
    const PeerKeyFile file = parse_peer_key(text);
    if (!file.secret.empty() && (!file.error.empty() || file.secret.size() < kPeerKeyMinBytes)) {
        broken(kTarget, "a key file's key was taken with an error or too short");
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
        payloads(body);
        break;
    case 1:
        sealed_stream(body);
        break;
    default:
        key_text(body);
        break;
    }
    return 0;
}
