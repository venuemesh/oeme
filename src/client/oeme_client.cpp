// SPDX-License-Identifier: Apache-2.0
// The session key comes from the environment: the command line is readable by every host user.

#include "oeme/client/client.hpp"
#include "oeme/client/order_ids.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

namespace {

using namespace std::chrono_literals;
using oeme::client::Connection;
using oeme::client::Session;
namespace wire = oeme::wire;

int usage() {
    std::cerr << "usage: oeme-client HOST:PORT SESSION buy|sell SYMBOL PRICE SIZE [ioc] [id=N]\n"
                 "       oeme-client HOST:PORT SESSION cancel SYMBOL ID\n"
                 "       oeme-client HOST:PORT SESSION move SYMBOL ID PRICE\n"
                 "       oeme-client HOST:PORT SESSION cancel-all [SYMBOL]\n"
                 "       oeme-client HOST:PORT SESSION watch [SECONDS]\n"
                 "       oeme-client HOST:PORT SESSION state [SYMBOL]\n"
                 "       oeme-client HOST:PORT SESSION history SINCE_NS\n"
                 "       oeme-client book HOST:PORT SYMBOL [DEPTH] [SECONDS]\n"
                 "  the session's key: OEME_SESSION_KEY, 64 hex digits\n";
    return 2;
}

template <class T>
std::optional<T> number(std::string_view text) {
    T value{};
    const auto [end, failed] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (failed != std::errc{} || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

std::optional<std::pair<std::string, std::uint16_t>> address_of(std::string_view text) {
    const std::size_t colon = text.rfind(':');
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    const auto port = number<std::uint16_t>(text.substr(colon + 1));
    if (!port) {
        return std::nullopt;
    }
    return std::pair{std::string{text.substr(0, colon)}, *port};
}

std::optional<wire::Key> key_from_environment() {
    const char* text = std::getenv("OEME_SESSION_KEY");
    if (text == nullptr || std::string_view{text}.size() != 64) {
        return std::nullopt;
    }
    wire::Key key{};
    for (std::size_t i = 0; i < key.size(); ++i) {
        unsigned value = 0;
        const auto [end, failed] = std::from_chars(text + 2 * i, text + 2 * i + 2, value, 16);
        if (failed != std::errc{} || end != text + 2 * i + 2) {
            return std::nullopt;
        }
        key[i] = static_cast<std::uint8_t>(value);
    }
    return key;
}

std::int64_t now_in(auto unit) {
    return std::chrono::duration_cast<decltype(unit)>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

const char* side_name(std::uint8_t side) {
    return side == wire::kBid ? "buy" : "sell";
}

const char* why_name(wire::Why why) {
    switch (why) {
    case wire::Why::CANCELLED:
        return "cancelled";
    case wire::Why::NOT_PUT_IN:
        return "not put in";
    case wire::Why::SELF_TRADE:
        return "self-trade";
    case wire::Why::MASS_CANCEL:
        return "mass cancel";
    case wire::Why::EXPIRED:
        return "expired";
    }
    return "?";
}

std::optional<std::string> describe(std::span<const std::byte> frame) {
    char line[320];
    const auto client = [](std::int64_t order_id) {
        return static_cast<long long>(wire::client_order_id_of(order_id));
    };
    if (const auto m = wire::as<wire::Ack>(frame)) {
        std::snprintf(line, sizeof(line), "%llu ACK seq %llu id %lld: %s (shard %d, %lld)",
                      static_cast<unsigned long long>(m->out_seq),
                      static_cast<unsigned long long>(m->client_seq), client(m->order_id),
                      std::string{wire::result_name(m->result)}.c_str(), m->shard,
                      static_cast<long long>(m->shard_seq));
    } else if (const auto f = wire::as<wire::Fill>(frame)) {
        char fee[64] = "";
        if ((f->flags & wire::kFeeKnown) != 0) {
            std::snprintf(fee, sizeof(fee), ", fee %lld in %d", static_cast<long long>(f->fee),
                          f->fee_currency);
        }
        std::snprintf(line, sizeof(line),
                      "%llu FILL id %lld %s %lld at %lld, %s%s, trade %lld, account %lld%s",
                      static_cast<unsigned long long>(f->out_seq), client(f->order_id),
                      side_name(f->side), static_cast<long long>(f->size),
                      static_cast<long long>(f->price), f->role == wire::kTaker ? "taker" : "maker",
                      f->done != 0 ? ", done" : "", static_cast<long long>(f->trade_id),
                      static_cast<long long>(f->account), fee);
    } else if (const auto d = wire::as<wire::OrderDone>(frame)) {
        std::snprintf(line, sizeof(line), "%llu DONE id %lld %s %lld: %s%s",
                      static_cast<unsigned long long>(d->out_seq), client(d->order_id),
                      side_name(d->side), static_cast<long long>(d->size), why_name(d->why),
                      d->why == wire::Why::NOT_PUT_IN
                          ? (" (reason " + std::to_string(d->reason) + ")").c_str()
                          : "");
    } else if (const auto t = wire::as<wire::Triggered>(frame)) {
        std::snprintf(line, sizeof(line), "%llu TRIGGERED id %lld",
                      static_cast<unsigned long long>(t->out_seq), client(t->order_id));
    } else if (const auto st = wire::as<wire::OrderStatus>(frame)) {
        std::snprintf(line, sizeof(line),
                      "%llu ORDER request %u symbol %d id %lld %s %lld at %lld, filled %lld",
                      static_cast<unsigned long long>(st->out_seq), st->request, st->symbol,
                      client(st->order_id), side_name(st->side), static_cast<long long>(st->size),
                      static_cast<long long>(st->price), static_cast<long long>(st->filled));
    } else if (const auto b = wire::as<wire::Balance>(frame)) {
        std::snprintf(line, sizeof(line), "%llu BALANCE request %u currency %d: %lld",
                      static_cast<unsigned long long>(b->out_seq), b->request, b->currency,
                      static_cast<long long>(b->amount));
    } else if (const auto p = wire::as<wire::Position>(frame)) {
        std::snprintf(line, sizeof(line),
                      "%llu POSITION request %u symbol %d: %lld, profit %lld, pending %lld/%lld",
                      static_cast<unsigned long long>(p->out_seq), p->request, p->symbol,
                      static_cast<long long>(p->volume), static_cast<long long>(p->profit),
                      static_cast<long long>(p->pending_buy),
                      static_cast<long long>(p->pending_sell));
    } else if (const auto fm = wire::as<wire::FundsMovement>(frame)) {
        static constexpr const char* kKinds[] = {"deposit", "withdrawal held", "withdrawal settled",
                                                 "withdrawal cancelled"};
        const auto kind = static_cast<std::size_t>(fm->kind);
        std::snprintf(line, sizeof(line),
                      "%llu FUNDS %s, currency %d, number %lld: %lld, balance %lld, held %lld",
                      static_cast<unsigned long long>(fm->out_seq),
                      kind < std::size(kKinds) ? kKinds[kind] : "unknown", fm->currency,
                      static_cast<long long>(fm->transaction), static_cast<long long>(fm->amount),
                      static_cast<long long>(fm->balance), static_cast<long long>(fm->held));
    } else if (const auto w = wire::as<wire::Withdrawal>(frame)) {
        std::snprintf(line, sizeof(line), "%llu WITHDRAWAL request %u currency %d id %lld: %lld",
                      static_cast<unsigned long long>(w->out_seq), w->request, w->currency,
                      static_cast<long long>(w->id), static_cast<long long>(w->amount));
    } else if (const auto r = wire::as<wire::RequestDone>(frame)) {
        std::snprintf(line, sizeof(line), "%llu DONE request %u: %s, %u messages, time %lld",
                      static_cast<unsigned long long>(r->out_seq), r->request,
                      std::string{wire::result_name(r->result)}.c_str(), r->count,
                      static_cast<long long>(r->time));
    } else if (const auto o = wire::as<wire::LoggedOut>(frame)) {
        std::snprintf(line, sizeof(line), "%llu LOGGED_OUT",
                      static_cast<unsigned long long>(o->out_seq));
    } else if (wire::header_of(frame.data()).type
               == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
        return std::nullopt;
    } else {
        std::snprintf(line, sizeof(line), "type %u", wire::header_of(frame.data()).type);
    }
    return std::string{line};
}

std::optional<std::int32_t> print_until(Session& s,
                                        std::uint64_t client_seq,
                                        std::chrono::steady_clock::time_point until,
                                        bool again,
                                        bool closing = false,
                                        std::uint32_t request = 0) {
    std::optional<std::int32_t> result;
    std::uint64_t skipped = 0;
    while (std::chrono::steady_clock::now() < until) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            until - std::chrono::steady_clock::now());
        const auto frame = s.next(std::max(left, 1ms));
        if (!frame) {
            if (s.connection().closed() || s.connection().malformed()) {
                if (!closing) {
                    std::cerr << "the gateway closed the connection\n";
                }
                break;
            }
            continue;
        }
        // Sent again at the login: an earlier run has seen it already.
        if (!again && (wire::header_of(frame->data()).flags & wire::kSentAgain) != 0) {
            ++skipped;
            continue;
        }
        if (const auto line = describe(*frame)) {
            std::cout << *line << '\n';
        }
        if (const auto ack = wire::as<wire::Ack>(*frame);
            ack && client_seq != 0 && ack->client_seq == client_seq && !result) {
            result = ack->result;
            until = std::min(until, std::chrono::steady_clock::now() + 500ms);
        }
        if (const auto done = wire::as<wire::RequestDone>(*frame);
            done && request != 0 && done->request == request && !result) {
            result = done->result;
            until = std::min(until, std::chrono::steady_clock::now() + 500ms);
        }
    }
    if (skipped != 0) {
        std::cout << "(" << skipped << " messages of earlier connections sent again, not shown)\n";
    }
    return result;
}

int book(int argc, char** argv) {
    if (argc < 4) {
        return usage();
    }
    const auto address = address_of(argv[2]);
    const auto symbol = number<std::int32_t>(argv[3]);
    const auto depth = argc > 4 ? number<std::uint16_t>(argv[4]) : std::optional<std::uint16_t>{10};
    const auto seconds = argc > 5 ? number<std::int64_t>(argv[5]) : std::optional<std::int64_t>{0};
    if (!address || !symbol || !depth || !seconds) {
        return usage();
    }
    std::string error;
    auto connection = Connection::open(address->first, address->second, error);
    if (connection == nullptr) {
        std::cerr << error << '\n';
        return 1;
    }
    oeme::client::Subscriber subscriber{std::move(connection)};
    subscriber.subscribe(*symbol, *depth);
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds{*seconds};
    std::int64_t printed = -1;
    do {
        subscriber.poll(200ms);
        if (subscriber.rejected() != 0) {
            std::cerr << "the feed refused the subscription\n";
            return 1;
        }
        const oeme::client::Book* b = subscriber.book(*symbol);
        if (b == nullptr || !b->whole || b->seq == printed) {
            continue;
        }
        printed = b->seq;
        std::cout << "symbol " << *symbol << " at " << b->seq;
        if (b->trades != 0) {
            std::cout << ", last trade " << b->last_trade_price;
        }
        std::cout << '\n';
        for (auto ask = b->asks.rbegin(); ask != b->asks.rend(); ++ask) {
            std::printf("            %12lld  %10lld (%lld)\n", static_cast<long long>(ask->first),
                        static_cast<long long>(ask->second.size),
                        static_cast<long long>(ask->second.orders));
        }
        for (const auto& [price, level] : b->bids) {
            std::printf("%10lld (%lld)  %12lld\n", static_cast<long long>(level.size),
                        static_cast<long long>(level.orders), static_cast<long long>(price));
        }
        std::cout << std::flush;
    } while (std::chrono::steady_clock::now() < until && !subscriber.connection().closed());
    return printed >= 0 ? 0 : 1;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        return usage();
    }
    if (std::string_view{argv[1]} == "book") {
        return book(argc, argv);
    }
    if (argc < 4) {
        return usage();
    }
    const auto address = address_of(argv[1]);
    const auto session_id = number<std::uint32_t>(argv[2]);
    const std::string_view command{argv[3]};
    if (!address || !session_id) {
        return usage();
    }
    const std::optional<wire::Key> key = key_from_environment();
    if (!key) {
        std::cerr << "OEME_SESSION_KEY must be the session's key, 64 hex digits\n";
        return 2;
    }
    const auto arg = [&](int i) -> std::string_view { return i < argc ? argv[i] : ""; };

    std::string error;
    auto connection = Connection::open(address->first, address->second, error);
    if (connection == nullptr) {
        std::cerr << error << '\n';
        return 1;
    }
    Session s{std::move(connection), *session_id, *key};
    const oeme::client::LoginOutcome login = s.login(5s);
    if (!login.accepted) {
        std::cerr << "login refused: " << wire::result_name(login.result) << '\n';
        return 1;
    }
    s.set_client_seq(static_cast<std::uint64_t>(now_in(std::chrono::microseconds{})));

    std::uint64_t sent = 0;
    std::uint32_t request = 0;
    auto until = std::chrono::steady_clock::now() + 5s;
    if (command == "buy" || command == "sell") {
        const auto symbol = number<std::int32_t>(arg(4));
        const auto price = number<std::int64_t>(arg(5));
        const auto size = number<std::int64_t>(arg(6));
        if (!symbol || !price || !size) {
            return usage();
        }
        oeme::client::OrderIds ids;
        wire::NewOrder order{.cl_ord_id = ids.next(now_in(std::chrono::microseconds{})),
                             .symbol = *symbol,
                             .side = command == "buy" ? wire::kBid : wire::kAsk,
                             .type = wire::kGtc,
                             .price = *price,
                             .size = *size};
        for (int i = 7; i < argc; ++i) {
            const std::string_view extra{argv[i]};
            if (extra == "ioc") {
                order.type = wire::kIoc;
            } else if (const auto given = oeme::client::given_cl_ord_id(extra)) {
                order.cl_ord_id = *given;
            } else {
                return usage();
            }
        }
        std::cout << "order id " << order.cl_ord_id << '\n';
        sent = s.place(order);
    } else if (command == "cancel" || command == "move") {
        const auto symbol = number<std::int32_t>(arg(4));
        const auto id = number<std::int64_t>(arg(5));
        const auto price = number<std::int64_t>(arg(6));
        if (!symbol || !id || (command == "move" && !price)) {
            return usage();
        }
        sent = command == "cancel" ? s.cancel(s.order_id(*id), *symbol)
                                   : s.move(s.order_id(*id), *symbol, *price);
    } else if (command == "cancel-all") {
        const auto symbol = argc > 4 ? number<std::int32_t>(arg(4))
                                     : std::optional<std::int32_t>{wire::kEverySymbol};
        if (!symbol) {
            return usage();
        }
        sent = s.cancel_all(*symbol);
    } else if (command == "state" || command == "history") {
        request = 1;
        if (command == "state") {
            const auto symbol = argc > 4 ? number<std::int32_t>(arg(4))
                                         : std::optional<std::int32_t>{wire::kEverySymbol};
            if (!symbol || !s.state_request(request, *symbol)) {
                return symbol ? 1 : usage();
            }
        } else {
            const auto since = number<std::int64_t>(arg(4));
            if (!since || !s.history_request(request, *since)) {
                return since ? 1 : usage();
            }
        }
    } else if (command == "watch") {
        const auto seconds =
            argc > 4 ? number<std::int64_t>(arg(4)) : std::optional<std::int64_t>{60};
        if (!seconds) {
            return usage();
        }
        until = std::chrono::steady_clock::now() + std::chrono::seconds{*seconds};
    } else {
        return usage();
    }
    if (command != "watch" && sent == 0 && request == 0) {
        std::cerr << "the gateway closed the connection\n";
        return 1;
    }
    // `watch` shows resent messages too: they are what the session missed.
    const bool again = command == "watch" || command == "history";
    const std::optional<std::int32_t> result = print_until(s, sent, until, again, false, request);
    s.logout();
    print_until(s, 0, std::chrono::steady_clock::now() + 200ms, again, true);
    if (command == "watch") {
        return 0;
    }
    if (!result) {
        std::cerr << "no answer in time\n";
        return 1;
    }
    return *result == 100 ? 0 : 1; // the core's SUCCESS
}
