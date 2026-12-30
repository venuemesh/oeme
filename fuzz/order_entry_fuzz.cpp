// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>
#include <vector>

namespace {

using namespace oeme::wire;
using oeme::fuzz::broken;
using oeme::fuzz::Input;

constexpr const char* kTarget = "order_entry_fuzz";

template <class... Ms>
struct Messages {
    static void round_trip(std::span<const std::byte> frame) {
        oeme::fuzz::round_trip_any<Ms...>(kTarget, frame);
    }

    static void put_nth(std::size_t n,
                        Input& in,
                        std::vector<std::byte>& stream,
                        std::vector<std::vector<std::byte>>& frames) {
        std::size_t i = 0;
        static_cast<void>(((i++ == n ? (put_one<Ms>(in, stream, frames), true) : false) || ...));
    }

    static constexpr std::size_t kCount = sizeof...(Ms);

private:
    template <class M>
    static void put_one(Input& in,
                        std::vector<std::byte>& stream,
                        std::vector<std::vector<std::byte>>& frames) {
        M message{};
        if constexpr (!std::is_empty_v<M>) {
            const std::span<const std::byte> bytes = in.bytes(sizeof(M));
            if (!bytes.empty()) {
                std::memcpy(&message, bytes.data(), bytes.size());
            }
        }
        const auto flags = static_cast<std::uint16_t>(in.take(1) & 3U);
        std::array<std::byte, kFrameLength<M>> frame{};
        put(frame.data(), message, flags);
        stream.insert(stream.end(), frame.begin(), frame.end());
        frames.emplace_back(frame.begin(), frame.end());
    }
};

using All = Messages<Heartbeat,
                     Challenge,
                     Login,
                     Logout,
                     Resend,
                     NewOrder,
                     Cancel,
                     Move,
                     Reduce,
                     Replace,
                     Increase,
                     CancelAll,
                     StateRequest,
                     HistoryRequest,
                     LoginAccepted,
                     LoginRejected,
                     LoggedOut,
                     Ack,
                     Fill,
                     OrderDone,
                     Triggered,
                     OrderStatus,
                     Balance,
                     Position,
                     RequestDone>;

void stream(std::span<const std::byte> body) {
    Input cuts{body};
    oeme::fuzz::same_in_pieces(kTarget, body, cuts);
    for (const std::vector<std::byte>& frame : oeme::fuzz::frames_of(body).frames) {
        All::round_trip(frame);
    }
}

void well_formed(std::span<const std::byte> body) {
    Input in{body};
    std::vector<std::byte> bytes;
    std::vector<std::vector<std::byte>> written;
    const std::size_t count = 1 + in.take(1) % 16;
    for (std::size_t m = 0; m < count && !in.done(); ++m) {
        All::put_nth(in.take(1) % All::kCount, in, bytes, written);
    }
    const oeme::fuzz::Framed framed = oeme::fuzz::frames_of(bytes);
    if (framed.malformed || framed.frames != written) {
        broken(kTarget, "well-formed messages did not frame as they were written");
    }
    for (const std::vector<std::byte>& frame : framed.frames) {
        All::round_trip(frame);
    }
    Input cuts{body};
    oeme::fuzz::same_in_pieces(kTarget, bytes, cuts);
}

void order_ids(std::span<const std::byte> body) {
    Input in{body};
    while (!in.done()) {
        const auto session = static_cast<std::uint32_t>(in.take(4) & kMaxSession);
        const auto client =
            static_cast<std::int64_t>(in.take(8) & static_cast<std::uint64_t>(kMaxClientOrderId));
        const std::int64_t id = order_id_of(session, client);
        if (session_of(id) != session || client_order_id_of(id) != client) {
            broken(kTarget, "an order id does not give back its session and client id");
        }
        Key key{};
        Challenge challenge{};
        for (std::uint8_t& b : key) {
            b = static_cast<std::uint8_t>(in.take(1));
        }
        for (std::uint8_t& b : challenge.nonce) {
            b = static_cast<std::uint8_t>(in.take(1));
        }
        const std::uint64_t last_seen = in.take(8);
        if (login_proof(key, challenge, session, last_seen)
            != login_proof(key, challenge, session, last_seen)) {
            broken(kTarget, "a login proof is not a function of what it proves");
        }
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
        stream(body);
        break;
    case 1:
        well_formed(body);
        break;
    default:
        order_ids(body);
        break;
    }
    return 0;
}
