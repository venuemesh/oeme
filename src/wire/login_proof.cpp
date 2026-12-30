// SPDX-License-Identifier: Apache-2.0

#include "oeme/wire/order_entry.hpp"

#include "oeme/core/common/sha256.hpp"

#include <cstring>
#include <string_view>

namespace oeme::wire {

namespace {

Key signature(const Key& stored,
              const Challenge& challenge,
              std::uint32_t session,
              std::uint64_t last_seen) noexcept {
    constexpr std::string_view kLabel = "oeme-login";
    std::array<std::byte, sizeof(session) + sizeof(last_seen)> numbers{};
    std::memcpy(numbers.data(), &session, sizeof(session));
    std::memcpy(numbers.data() + sizeof(session), &last_seen, sizeof(last_seen));
    const core::Sha256::Digest digest = core::hmac_sha256(
        std::as_bytes(std::span{stored}), {std::as_bytes(std::span{kLabel.data(), kLabel.size()}),
                                           std::as_bytes(std::span{challenge.nonce}), numbers});
    Key out{};
    std::memcpy(out.data(), digest.data(), out.size());
    return out;
}

} // namespace

Key stored_key(const Key& key) noexcept {
    const core::Sha256::Digest digest = core::Sha256::of(std::as_bytes(std::span{key}));
    Key out{};
    std::memcpy(out.data(), digest.data(), out.size());
    return out;
}

Key login_proof(const Key& key,
                const Challenge& challenge,
                std::uint32_t session,
                std::uint64_t last_seen) noexcept {
    const Key mask = signature(stored_key(key), challenge, session, last_seen);
    Key proof{};
    for (std::size_t i = 0; i < proof.size(); ++i) {
        proof[i] = static_cast<std::uint8_t>(key[i] ^ mask[i]);
    }
    return proof;
}

bool login_proven(const Key& stored,
                  const Challenge& challenge,
                  std::uint32_t session,
                  std::uint64_t last_seen,
                  const Key& proof) noexcept {
    const Key mask = signature(stored, challenge, session, last_seen);
    Key key{};
    for (std::size_t i = 0; i < key.size(); ++i) {
        key[i] = static_cast<std::uint8_t>(proof[i] ^ mask[i]);
    }
    const Key hashed = stored_key(key);
    return core::same_digest(std::as_bytes(std::span{hashed}), std::as_bytes(std::span{stored}));
}

} // namespace oeme::wire
