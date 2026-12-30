// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/seed.hpp"

#include "oeme/core/common/crc32.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>
#include <new>
#include <optional>
#include <vector>

namespace oeme::core {

namespace {

/// Instance numbers may have gaps, so every number below this is probed.
constexpr std::int32_t kMaxInstances = 256;

/// Caps the first reserve: the total is the peer's word; a larger body grows piece by piece.
constexpr std::uint64_t kSeedReserveBytes = std::uint64_t{64} << 20;

void put_u64(std::byte* out, std::uint64_t value) noexcept {
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<std::byte>(value >> (8 * i));
    }
}

std::uint64_t get_u64(const std::byte* in) noexcept {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value |= static_cast<std::uint64_t>(in[i]) << (8 * i);
    }
    return value;
}

bool known_module(std::uint8_t module) noexcept {
    return module <= static_cast<std::uint8_t>(SnapshotModule::DESCRIPTOR);
}

} // namespace

SeedSent send_seed(ReplicationLink& link,
                   MessageSeal& seal,
                   SnapshotStorage& store,
                   const SeedSnapshot& snapshot,
                   std::uint64_t epoch,
                   const std::atomic<bool>* stop) {
    SeedSent sent;
    std::vector<std::pair<SnapshotModule, std::int32_t>> bodies;
    for (const SnapshotModule module :
         {SnapshotModule::RISK_ENGINE, SnapshotModule::MATCHING_ENGINE, SnapshotModule::SESSIONS}) {
        for (std::int32_t instance = 0; instance < kMaxInstances; ++instance) {
            if (store.exists(snapshot.id, module, instance)) {
                bodies.emplace_back(module, instance);
            }
        }
    }
    // Last, as the core writes it: a standby cut off before it holds no whole snapshot.
    bodies.emplace_back(SnapshotModule::DESCRIPTOR, 0);

    std::vector<std::byte> message;
    std::vector<std::byte> scratch;
    for (const auto& [module, instance] : bodies) {
        if (stop != nullptr && stop->load(std::memory_order_acquire)) {
            return sent;
        }
        const std::optional<std::vector<std::byte>> body =
            store.load(snapshot.id, module, instance);
        if (!body.has_value()) {
            return sent;
        }
        const std::uint32_t crc = crc32(*body);
        std::uint64_t offset = 0;
        do {
            const std::size_t piece =
                std::min<std::uint64_t>(body->size() - offset, kSeedPieceData);
            message.assign(kReplicationHeaderBytes + kSeedPieceBytes + piece, std::byte{0});
            encode_replication_header(
                ReplicationHeader{.type = ReplicationMessage::SEED,
                                  .sequence = snapshot.id,
                                  .epoch = epoch,
                                  .payload = static_cast<std::uint32_t>(kSeedPieceBytes + piece)},
                message.data());
            encode_seed_piece(SeedPiece{.module = static_cast<std::uint8_t>(module),
                                        .instance = instance,
                                        .offset = offset,
                                        .total = body->size(),
                                        .crc = crc,
                                        .sequence = snapshot.sequence,
                                        .timestamp = snapshot.timestamp},
                              message.data() + kReplicationHeaderBytes);
            std::copy_n(body->begin() + static_cast<std::ptrdiff_t>(offset), piece,
                        message.begin() + kReplicationHeaderBytes + kSeedPieceBytes);
            if (!send_sealed(link, seal,
                             std::span<const std::byte>{message}.first(kReplicationHeaderBytes),
                             std::span<const std::byte>{message}.subspan(kReplicationHeaderBytes),
                             scratch)) {
                return sent;
            }
            offset += piece;
        } while (offset < body->size());
        ++sent.bodies;
        sent.bytes += body->size();
    }
    std::array<std::byte, kReplicationHeaderBytes + kSeedEndBytes> end{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::SEED_END,
                                                .sequence = snapshot.sequence,
                                                .epoch = epoch,
                                                .payload = kSeedEndBytes},
                              end.data());
    put_u64(end.data() + kReplicationHeaderBytes, static_cast<std::uint64_t>(snapshot.id));
    put_u64(end.data() + kReplicationHeaderBytes + 8, sent.bodies);
    sent.ok =
        send_sealed(link, seal, std::span<const std::byte>{end}.first(kReplicationHeaderBytes),
                    std::span<const std::byte>{end}.subspan(kReplicationHeaderBytes), scratch);
    return sent;
}

SeedTaken take_seed(ReplicationLink& link,
                    MessageAssembler& incoming,
                    MessageSeal& in,
                    SnapshotStorage& into,
                    std::chrono::milliseconds silence,
                    const std::atomic<bool>* stop) {
    SeedTaken taken;
    std::vector<std::byte> body;
    std::optional<SeedPiece> current;
    std::optional<std::int64_t> id;
    for (;;) {
        ReplicationHeader header;
        std::span<const std::byte> payload;
        const Received got = receive_message(link, incoming, in, silence, header, payload, stop);
        if (got != Received::MESSAGE) {
            taken.why = got == Received::FORGED    ? "a seed message whose MAC does not hold"
                        : got == Received::DAMAGED ? "a damaged seed message"
                                                   : "the seed's link was lost";
            return taken;
        }
        if (header.type == ReplicationMessage::NEEDS_SEED) {
            continue;
        }
        if (id.has_value() && header.epoch != taken.epoch) {
            taken.why = "a seed message of another epoch";
            return taken;
        }
        taken.epoch = header.epoch;
        if (header.type == ReplicationMessage::SEED) {
            const std::optional<SeedPiece> piece = decode_seed_piece(payload);
            if (!piece.has_value() || !known_module(piece->module)
                || (id.has_value() && *id != header.sequence)) {
                taken.why = "a seed piece that does not hold";
                return taken;
            }
            id = header.sequence;
            const bool same_body = current.has_value() && current->module == piece->module
                                   && current->instance == piece->instance;
            if (!same_body) {
                if (current.has_value() || piece->offset != 0) {
                    taken.why = "a seed body that began before the last ended";
                    return taken;
                }
                current = piece;
                body.clear();
                body.reserve(static_cast<std::size_t>(std::min(piece->total, kSeedReserveBytes)));
            }
            const auto data = payload.subspan(kSeedPieceBytes);
            if (piece->offset != body.size() || piece->total != current->total
                || data.size() > current->total - body.size()) {
                taken.why = "a seed piece out of its place";
                return taken;
            }
            try {
                body.insert(body.end(), data.begin(), data.end());
            } catch (const std::bad_alloc&) {
                // A failed seed, which the standby retries, rather than an exception.
                taken.why = "a seed body larger than the standby can hold";
                return taken;
            }
            if (body.size() == current->total) {
                if (crc32(body) != current->crc) {
                    taken.why = "a seed body whose checksum does not hold";
                    return taken;
                }
                taken.snapshot = SeedSnapshot{
                    .id = *id, .sequence = current->sequence, .timestamp = current->timestamp};
                if (!into.store(*id, current->sequence, current->timestamp,
                                static_cast<SnapshotModule>(current->module), current->instance,
                                body)) {
                    taken.why = "a seed body could not be stored";
                    return taken;
                }
                ++taken.bodies;
                taken.bytes += body.size();
                current.reset();
                body.clear();
            }
        } else if (header.type == ReplicationMessage::SEED_END) {
            if (payload.size() != kSeedEndBytes || current.has_value() || !id.has_value()
                || static_cast<std::int64_t>(get_u64(payload.data())) != *id
                || get_u64(payload.data() + 8) != taken.bodies
                || header.sequence != taken.snapshot.sequence) {
                taken.why = "a seed's end that does not match what came";
                return taken;
            }
            taken.ok = true;
            return taken;
        } else {
            taken.why = "a message that is no part of a seed";
            return taken;
        }
    }
}

} // namespace oeme::core
