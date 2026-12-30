// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/core/pipeline/client_sessions.hpp"
#include "oeme/gateway/gateway_harness.hpp"
#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <limits>
#include <map>
#include <set>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

namespace {

using namespace oeme;
using oeme::fuzz::broken;
using oeme::fuzz::Input;
using wire::GatewayResult;

constexpr const char* kTarget = "gateway_session_fuzz";

constexpr std::size_t kSlots = 4;
constexpr std::uint32_t kSessions = 3;
constexpr std::int64_t kMs = 1'000'000;
constexpr unsigned kLoginShift = 24;
constexpr std::uint32_t kMostLogins = 0xFFFF;

constexpr std::int32_t code(GatewayResult result) {
    return static_cast<std::int32_t>(result);
}

wire::Key key_of(std::uint32_t session) {
    wire::Key key{};
    for (std::size_t i = 0; i < key.size(); ++i) {
        key[i] = static_cast<std::uint8_t>(session * 31U + i);
    }
    return key;
}

std::int64_t account_of(std::uint32_t session) {
    return session == 2 ? 102 : 101;
}

gateway::GatewayConfig config_of(std::uint64_t choice) {
    gateway::GatewayConfig config;
    for (std::uint32_t id = 1; id <= kSessions; ++id) {
        gateway::SessionConfig session;
        session.id = id;
        session.account = account_of(id);
        session.key = wire::stored_key(key_of(id));
        session.cancel_on_disconnect = id == 1;
        session.role = id == 3 ? gateway::SessionRole::CANCEL_ONLY : gateway::SessionRole::TRADE;
        if (id == 2) {
            session.rate = 200;
            session.burst = 6;
        }
        config.sessions.push_back(session);
    }
    config.resend_messages = 16;
    config.history_messages = 32;
    config.drop_copy_history = 32;
    config.send_buffer_kb = 1'024;
    config.answer_queue = 4'096;
    config.session_queue = 0; // the least the gateway allows
    config.turn = 1 + (choice & 3U);
    config.batch = 1 + ((choice >> 2U) & 7U);
    config.busy_percent = (choice & 0x40U) != 0 ? 50 : 0;
    config.account_order_rate = (choice & 0x80U) != 0 ? 400 : 0;
    return config;
}

template <class M>
std::vector<std::byte> frame_of(const M& message) {
    std::vector<std::byte> out(wire::kFrameLength<M>);
    wire::put(out.data(), message);
    return out;
}

std::int64_t id_of(std::uint32_t login, std::uint32_t counter) {
    return static_cast<std::int64_t>((std::uint64_t{login} << kLoginShift)
                                     | (counter & 0xFF'FFFFU));
}

std::uint32_t login_of(std::int64_t order_id) {
    return static_cast<std::uint32_t>(wire::client_order_id_of(order_id) >> kLoginShift);
}

struct Slot {
    int handle = -1;
    bool closing = false;
    std::vector<std::byte> in;
    bool challenged = false;
    wire::Challenge challenge{};
    std::uint32_t asked = 0;
    bool in_range = false;
    bool right_key = false;
    std::uint64_t asked_last_seen = 0;
    std::uint32_t session = 0;
    std::uint32_t login = 0;
    std::uint64_t expect = 0;
    std::uint64_t last_seq = 0;
    std::uint32_t counter = 0;
};

struct SessionState {
    std::uint64_t highest = 0;
    std::map<std::uint64_t, std::vector<std::byte>> messages;
    std::deque<std::pair<std::uint64_t, std::int32_t>> answers;
    std::uint64_t answers_mark = 0;
    std::pair<std::uint32_t, std::uint64_t> last_submitted{0, 0};
    std::uint32_t most_login_submitted = 0;
    std::uint32_t floor = 0;
    std::vector<std::uint64_t> sent;
};

using Key = std::pair<std::uint32_t, std::uint64_t>;

struct Model {
    explicit Model(std::uint64_t choice) : harness{config_of(choice)} {}

    gateway::GatewayHarness harness;
    std::array<Slot, kSlots> slots{};
    std::array<SessionState, kSessions + 1> sessions{};
    std::map<Key, int> sends;
    std::map<Key, int> acks;
    std::map<std::uint32_t, std::uint32_t> request_login;
    std::map<std::uint32_t, int> requests_done;
    std::set<std::tuple<std::uint32_t, std::uint32_t, std::uint64_t>> cut;
    std::set<std::tuple<std::uint32_t, std::uint32_t, std::uint64_t>> reached;
    core::SessionSequences sequences;
    core::SessionOutcomes outcomes;
    std::uint32_t logins = 0;
    std::uint32_t next_request = 1;
    std::uint64_t observed = 0;
    std::uint64_t answered = 0;
    bool refusing = false;
};

template <class M>
M must(std::span<const std::byte> frame) {
    const auto message = wire::as<M>(frame);
    if (!message.has_value()) {
        broken(kTarget, "a frame's length is not its type's");
    }
    return *message;
}

bool numbered(Model& m,
              Slot& slot,
              std::span<const std::byte> frame,
              std::uint64_t out_seq,
              bool again) {
    if (slot.session == 0) {
        broken(kTarget, "a numbered message before a login");
    }
    SessionState& state = m.sessions[slot.session];
    if (out_seq >= slot.expect) {
        if (out_seq != slot.expect) {
            broken(kTarget, "a gap in a connection's new numbers");
        }
        ++slot.expect;
    } else if (!again) {
        broken(kTarget, "a number already sent, not flagged as sent again");
    }
    std::vector<std::byte> bytes(frame.begin(), frame.end());
    bytes[6] = std::byte{0};
    bytes[7] = std::byte{0};
    const auto [at, first] = state.messages.try_emplace(out_seq, bytes);
    if (!first && at->second != bytes) {
        broken(kTarget, "one number names two messages");
    }
    state.highest = std::max(state.highest, out_seq);
    return first;
}

void on_ack(Model& m, Slot& slot, std::span<const std::byte> frame, bool again) {
    const auto ack = must<wire::Ack>(frame);
    if (ack.out_seq == 0) {
        if (ack.result != code(GatewayResult::MALFORMED)
            && ack.result != code(GatewayResult::NOT_LOGGED_IN)) {
            broken(kTarget, "an unnumbered ACK that is not MALFORMED or NOT_LOGGED_IN");
        }
        slot.closing = true;
        return;
    }
    if (!numbered(m, slot, frame, ack.out_seq, again)) {
        return;
    }
    if (ack.account != account_of(slot.session)) {
        broken(kTarget, "an ACK names another account");
    }
    const std::uint32_t login = login_of(ack.order_id);
    const bool gateway_code = ack.result <= code(GatewayResult::MALFORMED)
                              && ack.result >= code(GatewayResult::DISCONNECTED);
    if (gateway_code) {
        if (ack.result == code(GatewayResult::MALFORMED)
            || ack.result == code(GatewayResult::NOT_LOGGED_IN)
            || ack.result == code(GatewayResult::LOGIN_REFUSED)
            || ack.result == code(GatewayResult::SESSION_BUSY)
            || ack.result == code(GatewayResult::VERSION)) {
            broken(kTarget, "a numbered ACK carries a refusal that is never numbered");
        }
        if (ack.result == code(GatewayResult::DISCONNECTED) && login != 0) {
            const auto what = std::make_tuple(slot.session, login, ack.client_seq);
            if (m.reached.contains(what)) {
                broken(kTarget, "a command answered GATEWAY_DISCONNECTED reached the core");
            }
            m.cut.insert(what);
        }
    }
    // A resent message was already checked against the core's answers when first seen live.
    if (again) {
        return;
    }
    SessionState& state = m.sessions[slot.session];
    if (!gateway_code && ack.out_seq > state.answers_mark) {
        state.answers_mark = ack.out_seq;
        auto& answers = state.answers;
        const auto found = std::ranges::find(answers, std::make_pair(ack.client_seq, ack.result));
        if (found == answers.end()) {
            broken(kTarget, "an answer the core did not give, or out of the order it gave them");
        }
        answers.erase(answers.begin(), found + 1);
    }
    // client_seq 0 counts too: it is refused GATEWAY_SEQUENCE in a numbered ACK echoing it.
    if (login != 0) {
        const Key key{login, ack.client_seq};
        if (++m.acks[key] > m.sends[key]) {
            broken(kTarget, "a command answered more often than it was sent");
        }
    }
}

void on_frame(Model& m, Slot& slot, std::span<const std::byte> frame) {
    const wire::Header header = wire::header_of(frame.data());
    const bool again = (header.flags & wire::kSentAgain) != 0;
    if (!slot.challenged) {
        slot.challenge = must<wire::Challenge>(frame);
        slot.challenged = true;
        return;
    }
    std::uint64_t out_seq = 0;
    if (frame.size() >= sizeof(wire::Header) + sizeof(out_seq)) {
        std::memcpy(&out_seq, frame.data() + sizeof(wire::Header), sizeof(out_seq));
    }
    switch (static_cast<wire::Type>(header.type)) {
    case wire::Type::LOGIN_ACCEPTED: {
        const auto accepted = must<wire::LoginAccepted>(frame);
        if (slot.asked == 0 || slot.session != 0) {
            broken(kTarget, "LOGIN_ACCEPTED with no LOGIN waiting for it");
        }
        if (!slot.in_range || !slot.right_key || slot.asked > kSessions) {
            broken(kTarget, "a login accepted that should have been refused");
        }
        if (accepted.session != slot.asked || wire::granted(accepted) != 0
            || (accepted.flags & 0xFFFFU & ~wire::kLoginGap) != 0) {
            broken(kTarget, "LOGIN_ACCEPTED's session, capabilities or flags are wrong");
        }
        SessionState& state = m.sessions[accepted.session];
        if (accepted.next_out_seq <= state.highest
            || accepted.replay_from > accepted.next_out_seq) {
            broken(kTarget, "a login's numbers are not above every number seen");
        }
        if ((accepted.flags & wire::kLoginGap) == 0 && slot.asked_last_seen != 0
            && accepted.replay_from != slot.asked_last_seen + 1) {
            broken(kTarget, "no gap told, and what is sent again does not follow last_seen");
        }
        slot.session = accepted.session;
        slot.login = ++m.logins;
        slot.expect = accepted.next_out_seq;
        slot.asked = 0;
        return;
    }
    case wire::Type::LOGIN_REJECTED: {
        const auto rejected = must<wire::LoginRejected>(frame);
        if (rejected.newest != wire::kVersion || rejected.oldest != wire::kOldestVersion) {
            broken(kTarget, "LOGIN_REJECTED does not name the versions served");
        }
        if (slot.asked == 0) {
            broken(kTarget, "LOGIN_REJECTED with no LOGIN waiting for it");
        }
        const std::int32_t expected = !slot.in_range ? code(GatewayResult::VERSION)
                                      : (!slot.right_key || slot.asked > kSessions)
                                          ? code(GatewayResult::LOGIN_REFUSED)
                                          : code(GatewayResult::SESSION_BUSY);
        if (rejected.result != expected) {
            broken(kTarget, "a login refused for the wrong reason");
        }
        slot.asked = 0;
        slot.closing = true;
        return;
    }
    case wire::Type::HEARTBEAT:
    case wire::Type::LOGGED_OUT: {
        if (header.type == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
            static_cast<void>(must<wire::Heartbeat>(frame));
        } else {
            static_cast<void>(must<wire::LoggedOut>(frame));
            slot.closing = true;
        }
        if (slot.session == 0 || out_seq + 1 != slot.expect) {
            broken(kTarget, "a heartbeat or LOGGED_OUT does not name the last message sent");
        }
        return;
    }
    case wire::Type::ACK:
        on_ack(m, slot, frame, again);
        return;
    case wire::Type::REQUEST_DONE: {
        const auto done = must<wire::RequestDone>(frame);
        if (numbered(m, slot, frame, out_seq, again) && !again
            && m.request_login.contains(done.request) && ++m.requests_done[done.request] > 1) {
            broken(kTarget, "a request answered twice");
        }
        return;
    }
    case wire::Type::ORDER_STATUS:
        static_cast<void>(must<wire::OrderStatus>(frame));
        break;
    case wire::Type::BALANCE:
        static_cast<void>(must<wire::Balance>(frame));
        break;
    case wire::Type::POSITION:
        static_cast<void>(must<wire::Position>(frame));
        break;
    case wire::Type::WITHDRAWAL:
        static_cast<void>(must<wire::Withdrawal>(frame));
        break;
    case wire::Type::FILL:
        static_cast<void>(must<wire::Fill>(frame));
        break;
    case wire::Type::ORDER_DONE:
        static_cast<void>(must<wire::OrderDone>(frame));
        break;
    case wire::Type::TRIGGERED:
        static_cast<void>(must<wire::Triggered>(frame));
        break;
    case wire::Type::FUNDS_MOVEMENT:
        static_cast<void>(must<wire::FundsMovement>(frame));
        break;
    default:
        broken(kTarget, "a frame of a type the gateway does not send");
    }
    static_cast<void>(numbered(m, slot, frame, out_seq, again));
}

void read_output(Model& m, Slot& slot) {
    const std::vector<std::byte> got = m.harness.received(slot.handle);
    slot.in.insert(slot.in.end(), got.begin(), got.end());
    std::size_t at = 0;
    while (true) {
        const std::span<const std::byte> rest{slot.in.data() + at, slot.in.size() - at};
        const wire::Next next = wire::next_frame(rest);
        if (next.kind == wire::Next::Kind::MALFORMED) {
            broken(kTarget, "the gateway wrote a length no frame has");
        }
        if (next.kind == wire::Next::Kind::MORE) {
            break;
        }
        on_frame(m, slot, rest.first(next.length));
        at += next.length;
    }
    slot.in.erase(slot.in.begin(), slot.in.begin() + static_cast<std::ptrdiff_t>(at));
    if (m.harness.closed(slot.handle)) {
        slot.closing = true;
    }
}

[[nodiscard]] bool cancel_only(core::OrderCommandType type) {
    return type == core::OrderCommandType::CANCEL_ORDER
           || type == core::OrderCommandType::REDUCE_ORDER
           || type == core::OrderCommandType::CANCEL_ALL_ORDERS
           || type == core::OrderCommandType::CANCEL_ACCOUNT_ORDERS;
}

void on_submitted(Model& m, const core::OrderCommand& cmd) {
    if (cmd.client_seq <= 0) {
        if (cmd.session_id == 0 && cmd.command == core::OrderCommandType::CANCEL_ACCOUNT_ORDERS) {
            if (cmd.uid != account_of(1)) {
                broken(kTarget, "a cancel on disconnect for an account that has none");
            }
            m.sessions[1].floor = m.sessions[1].most_login_submitted + 1;
        } else if (cmd.session_id < 1 || cmd.session_id > static_cast<std::int32_t>(kSessions)) {
            broken(kTarget, "a request submitted for no session served");
        }
        return;
    }
    if (cmd.session_id < 1 || cmd.session_id > static_cast<std::int32_t>(kSessions)) {
        broken(kTarget, "a command submitted for no session served");
    }
    const auto session = static_cast<std::uint32_t>(cmd.session_id);
    if (cmd.uid != account_of(session)) {
        broken(kTarget, "a command submitted for another account than its session's");
    }
    if (session == 3 && !cancel_only(cmd.command)) {
        broken(kTarget, "a cancel-only session's order reached the core");
    }
    const std::uint32_t login = login_of(cmd.order_id);
    if (login == 0) {
        return;
    }
    const auto seq = static_cast<std::uint64_t>(cmd.client_seq);
    const auto what = std::make_tuple(session, login, seq);
    if (m.cut.contains(what)) {
        broken(kTarget, "a command answered GATEWAY_DISCONNECTED reached the core");
    }
    m.reached.insert(what);
    SessionState& state = m.sessions[session];
    if (login < state.floor) {
        broken(kTarget, "a command of a connection that ended came after its cancel on disconnect");
    }
    const Key now{login, seq};
    if (now <= state.last_submitted) {
        broken(kTarget, "a session's commands reached the core out of the order it sent them");
    }
    state.last_submitted = now;
    state.most_login_submitted = std::max(state.most_login_submitted, login);
}

void look(Model& m) {
    for (Slot& slot : m.slots) {
        if (slot.handle >= 0) {
            read_output(m, slot);
        }
    }
    const std::deque<core::OrderCommand>& waiting = m.harness.submitted();
    const std::uint64_t total = m.answered + waiting.size();
    for (std::uint64_t i = m.observed; i < total; ++i) {
        on_submitted(m, waiting[i - m.answered]);
    }
    m.observed = total;
}

void answer(Model& m, std::size_t count, core::CommandResultCode result) {
    const std::size_t n = std::min(count, m.harness.submitted().size());
    m.harness.answer(n, [&m, result](core::OrderCommand& cmd) {
        if (cmd.client_seq <= 0 || cmd.session_id <= 0
            || cmd.session_id > static_cast<std::int32_t>(kSessions)) {
            return;
        }
        if (m.sequences.admit(cmd.session_id, cmd.client_seq)) {
            cmd.result_code = result;
            m.outcomes.record(cmd.session_id, cmd.client_seq, result);
        } else {
            constexpr auto kUnknown = core::CommandResultCode::SESSION_DUPLICATE_OUTCOME_UNKNOWN;
            cmd.result_code = m.outcomes.find(cmd.session_id, cmd.client_seq).value_or(kUnknown);
        }
        m.sessions[static_cast<std::size_t>(cmd.session_id)].answers.emplace_back(
            static_cast<std::uint64_t>(cmd.client_seq), static_cast<std::int32_t>(cmd.result_code));
    });
    m.answered += n;
}

void send(Model& m, Slot& slot, const std::vector<std::byte>& bytes) {
    m.harness.send(slot.handle, bytes);
}

[[nodiscard]] bool counting(const Slot& slot) {
    return slot.session != 0 && !slot.closing;
}

std::uint64_t pick_seq(Model& m, Slot& slot, Input& in) {
    const std::uint64_t choice = in.take(1) % 10;
    const std::vector<std::uint64_t>& sent = m.sessions[slot.session].sent;
    std::uint64_t seq = slot.last_seq + 1;
    if (choice == 6) {
        seq = slot.last_seq;
    } else if (choice == 7 && !sent.empty()) {
        seq = sent[in.take(2) % sent.size()];
    } else if (choice == 8) {
        seq = slot.last_seq + 2 + in.take(1);
    } else if (choice == 9) {
        seq = in.take(1) % 2 == 0 ? 0 : (std::uint64_t{1} << 63U) + in.take(1);
    }
    constexpr auto kMost = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    if (seq > slot.last_seq && seq <= kMost) {
        slot.last_seq = seq;
    }
    return seq;
}

std::vector<std::byte> command(Model& m, Slot& slot, Input& in) {
    const std::uint64_t seq = slot.session != 0 ? pick_seq(m, slot, in) : in.take(1);
    const std::int64_t id = id_of(slot.login, ++slot.counter);
    bool has_id = true;
    std::vector<std::byte> bytes;
    switch (in.take(1) % 8) {
    case 0:
    case 1: {
        static constexpr std::array<std::uint8_t, 6> kTypes{0, 1, 4, 5, 6, 9};
        wire::NewOrder order{.client_seq = seq,
                             .cl_ord_id = id,
                             .symbol = 1,
                             .side = static_cast<std::uint8_t>(in.take(1) % 3),
                             .type = kTypes[in.take(1) % kTypes.size()],
                             .post_only = static_cast<std::uint8_t>(in.take(1) % 40),
                             .stp = static_cast<std::uint8_t>(in.take(1) % 3),
                             .price = 100,
                             .size = 1,
                             .reserve_price = 0,
                             .display_size = 0,
                             .stop_price = 0,
                             .expire_time = in.take(1) % 4 == 0 ? 5 : 0};
        if (in.take(1) % 16 == 0) {
            order.cl_ord_id = in.take(1) % 2 == 0 ? 0 : wire::kMaxClientOrderId + 1;
            has_id = false;
        }
        bytes = frame_of(order);
        break;
    }
    case 2:
        bytes =
            frame_of(wire::Cancel{.client_seq = seq, .order_id = id, .symbol = 1, .reserved = 0});
        break;
    case 3:
        bytes = frame_of(wire::Move{
            .client_seq = seq, .order_id = id, .symbol = 1, .reserved = 0, .price = 101});
        break;
    case 4:
        bytes = frame_of(
            wire::Reduce{.client_seq = seq, .order_id = id, .symbol = 1, .reserved = 0, .size = 1});
        break;
    case 5:
        bytes = frame_of(wire::Replace{.client_seq = seq,
                                       .order_id = id,
                                       .symbol = 1,
                                       .side = static_cast<std::uint8_t>(in.take(1) % 3),
                                       .reserved = {},
                                       .price = 99,
                                       .size_change = 1,
                                       .reserve_price = 0});
        break;
    case 6:
        bytes = frame_of(wire::Increase{.client_seq = seq,
                                        .order_id = id,
                                        .symbol = 1,
                                        .side = static_cast<std::uint8_t>(in.take(1) % 3),
                                        .reserved = {},
                                        .size = 1,
                                        .reserve_price = 0});
        break;
    default:
        bytes = frame_of(wire::CancelAll{.client_seq = seq,
                                         .symbol = in.take(1) % 2 == 0 ? wire::kEverySymbol : 1,
                                         .reserved = 0});
        has_id = false;
        break;
    }
    if (counting(slot)) {
        if (has_id) {
            ++m.sends[Key{slot.login, seq}];
        }
        if (seq > 0) {
            m.sessions[slot.session].sent.push_back(seq);
        }
    }
    return bytes;
}

void login(Model& m, Slot& slot, Input& in) {
    const auto session = static_cast<std::uint32_t>(1 + in.take(1) % (kSessions + 1));
    const bool right = in.take(1) % 6 != 0;
    const std::uint64_t version_choice = in.take(1) % 8;
    const auto version = static_cast<std::uint16_t>(version_choice == 6   ? wire::kOldestVersion - 1
                                                    : version_choice == 7 ? wire::kVersion + 1
                                                                          : wire::kVersion);
    const std::uint64_t held = session <= kSessions ? m.sessions[session].highest : 0;
    std::uint64_t last_seen = 0;
    switch (in.take(1) % 6) {
    case 0:
        break;
    case 1:
    case 2:
        last_seen = held;
        break;
    case 3:
        last_seen = held + 1 + in.take(1);
        break;
    case 4:
        last_seen = 1 + in.take(2);
        break;
    default:
        last_seen = std::uint64_t{1} << 63U;
        break;
    }
    const auto capabilities = static_cast<std::uint16_t>(in.take(2));
    const wire::Key key = right ? key_of(session) : key_of(session + 7);
    send(m, slot,
         frame_of(wire::Login{.version = version,
                              .capabilities = capabilities,
                              .session = session,
                              .proof = wire::login_proof(key, slot.challenge, session, last_seen),
                              .last_seen = last_seen}));
    if (slot.session != 0) {
        slot.closing = true; // a second LOGIN is MALFORMED and closes
        return;
    }
    slot.asked = session;
    slot.in_range = version >= wire::kOldestVersion && version <= wire::kVersion;
    slot.right_key = right;
    slot.asked_last_seen = last_seen;
}

void request(Model& m, Slot& slot, Input& in) {
    const std::uint32_t id = m.next_request++;
    if (in.take(1) % 2 == 0) {
        send(m, slot,
             frame_of(wire::StateRequest{.request = id,
                                         .symbol = in.take(1) % 2 == 0 ? wire::kEverySymbol : 1}));
    } else {
        send(m, slot,
             frame_of(wire::HistoryRequest{
                 .request = id,
                 .reserved = 0,
                 .since = in.take(1) % 2 == 0 ? 0 : static_cast<std::int64_t>(in.take(7))}));
    }
    if (counting(slot)) {
        m.request_login[id] = slot.login;
    }
}

Slot* slot_of(Model& m, Input& in) {
    Slot& slot = m.slots[in.take(1) % kSlots];
    return slot.handle >= 0 ? &slot : nullptr;
}

void step(Model& m, Input& in) {
    const std::uint64_t op = in.take(1) % 19;
    if (op == 0) {
        Slot& slot = m.slots[in.take(1) % kSlots];
        if (slot.handle >= 0 && !slot.closing) {
            return;
        }
        slot = Slot{};
        slot.handle = m.harness.connect(0x0100'007FU + static_cast<std::uint32_t>(in.take(1) % 2));
        if (slot.handle < 0) {
            return;
        }
        read_output(m, slot);
        return;
    }
    if (op >= 11 && op <= 15) {
        switch (op) {
        case 11: {
            static constexpr std::array<std::int64_t, 5> kSteps{1 * kMs, 60 * kMs, 1'100 * kMs,
                                                                6'000 * kMs, 11'000 * kMs};
            m.harness.advance(kSteps[in.take(1) % kSteps.size()]);
            break;
        }
        case 12:
        case 13: {
            static constexpr std::array<core::CommandResultCode, 4> kResults{
                core::CommandResultCode::SUCCESS, core::CommandResultCode::SUCCESS,
                core::CommandResultCode::INVALID_SYMBOL, core::CommandResultCode::RISK_NSF};
            answer(m, in.take(1) % 12, kResults[in.take(1) % kResults.size()]);
            break;
        }
        case 14: {
            static constexpr std::array<std::int64_t, 6> kRings{0, 1, 2, 5, 64, 1'024};
            m.harness.set_ring(kRings[in.take(1) % kRings.size()]);
            break;
        }
        default:
            if (in.take(1) % 8 == 0) {
                m.refusing = !m.refusing;
                m.harness.set_refusing(m.refusing);
            }
            break;
        }
        m.harness.turn();
        look(m);
        return;
    }
    Slot* const found = slot_of(m, in);
    if (found == nullptr) {
        return;
    }
    Slot& slot = *found;
    switch (op) {
    case 1:
        if (slot.challenged && slot.asked == 0) {
            login(m, slot, in);
        }
        break;
    case 2:
    case 3:
    case 4:
        send(m, slot, command(m, slot, in));
        break;
    case 5:
        request(m, slot, in);
        break;
    case 6: {
        const std::uint64_t held = slot.session != 0 ? m.sessions[slot.session].highest : 0;
        const std::uint64_t choice = in.take(1) % 4;
        const std::uint64_t from = choice == 0   ? 0
                                   : choice == 1 ? held
                                   : choice == 2 ? held - std::min<std::uint64_t>(held, in.take(1))
                                                 : std::numeric_limits<std::uint64_t>::max();
        send(m, slot, frame_of(wire::Resend{.from = from}));
        break;
    }
    case 7:
        send(m, slot, frame_of(wire::Heartbeat{}));
        break;
    case 8:
        send(m, slot, frame_of(wire::Logout{}));
        break;
    case 9: {
        std::vector<std::byte> garbage;
        switch (in.take(1) % 3) {
        case 0:
            garbage = frame_of(wire::Ack{});
            break;
        case 1: {
            const wire::Header header{
                .length = static_cast<std::uint32_t>(in.take(1) % 8), .type = 10, .flags = 0};
            garbage.resize(sizeof(header));
            std::memcpy(garbage.data(), &header, sizeof(header));
            break;
        }
        default: {
            // A type no client sends, so the gateway never frames what follows.
            const std::span<const std::byte> body = in.bytes(in.take(1) % 40);
            const wire::Header header{
                .length = static_cast<std::uint32_t>(sizeof(wire::Header) + body.size()),
                .type = 50,
                .flags = 0};
            garbage.resize(sizeof(header));
            std::memcpy(garbage.data(), &header, sizeof(header));
            garbage.insert(garbage.end(), body.begin(), body.end());
            break;
        }
        }
        send(m, slot, garbage);
        slot.closing = true;
        break;
    }
    case 10:
        m.harness.hang_up(slot.handle);
        slot.closing = true;
        break;
    case 16: {
        const std::vector<std::byte> bytes = command(m, slot, in);
        const std::size_t cut = 1 + in.take(1) % (bytes.size() - 1);
        m.harness.send(slot.handle, std::span<const std::byte>{bytes}.first(cut));
        m.harness.turn();
        look(m);
        m.harness.send(slot.handle, std::span<const std::byte>{bytes}.subspan(cut));
        break;
    }
    default: {
        const std::uint64_t count = 1 + in.take(1) % 48;
        std::vector<std::byte> bytes;
        for (std::uint64_t i = 0; i < count && !in.done(); ++i) {
            const std::vector<std::byte> one = command(m, slot, in);
            bytes.insert(bytes.end(), one.begin(), one.end());
        }
        send(m, slot, bytes);
        break;
    }
    }
    m.harness.turn();
    look(m);
}

void drain(Model& m) {
    m.harness.set_refusing(false);
    m.harness.set_ring(std::int64_t{1} << 20U);
    for (int round = 0; round < 512; ++round) {
        const std::size_t left = m.harness.submitted().size();
        answer(m, left, core::CommandResultCode::SUCCESS);
        m.harness.turn();
        look(m);
        bool unread = false;
        for (const Slot& slot : m.slots) {
            unread = unread || (slot.handle >= 0 && m.harness.unread(slot.handle) > 0);
        }
        if (left == 0 && m.harness.submitted().empty() && m.harness.waiting() == 0 && !unread) {
            break;
        }
    }
    for (const Slot& slot : m.slots) {
        if (slot.handle < 0 || slot.closing || slot.session == 0 || m.harness.closed(slot.handle)) {
            continue;
        }
        for (const auto& [key, sent] : m.sends) {
            if (key.first == slot.login && m.acks[key] != sent) {
                broken(kTarget, "a command of a connection still open has no answer");
            }
        }
        for (const auto& [id, login] : m.request_login) {
            if (login == slot.login && m.requests_done[id] != 1) {
                broken(kTarget, "a request of a connection still open has no answer");
            }
        }
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    Input in{std::span<const std::byte>{reinterpret_cast<const std::byte*>(data), size}};
    Model m{in.take(1)};
    while (!in.done() && m.logins < kMostLogins) {
        step(m, in);
    }
    drain(m);
    return 0;
}
