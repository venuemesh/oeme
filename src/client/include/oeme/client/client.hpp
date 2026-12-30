// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/wire/admin.hpp"
#include "oeme/wire/feed.hpp"
#include "oeme/wire/frame.hpp"
#include "oeme/wire/order_entry.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oeme::client {

class Connection {
public:
    static std::unique_ptr<Connection> open(const std::string& host,
                                            std::uint16_t port,
                                            std::string& error);
    static std::unique_ptr<Connection> open_local(const std::string& path, std::string& error);

    ~Connection();
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    bool send(std::span<const std::byte> frame);
    template <class M>
        requires requires { M::kType; }
    bool send(const M& message) {
        std::array<std::byte, wire::kFrameLength<M>> frame{};
        wire::put(frame.data(), message);
        return send(std::span<const std::byte>{frame});
    }

    /// The frame stays valid until the next call.
    std::optional<std::span<const std::byte>> next(std::chrono::milliseconds wait);

    [[nodiscard]] bool closed() const noexcept { return closed_; }
    [[nodiscard]] bool malformed() const noexcept { return malformed_; }
    [[nodiscard]] int fd() const noexcept { return fd_; }
    void close();

private:
    explicit Connection(int fd);
    int fd_;
    std::vector<std::byte> in_;
    std::size_t begin_ = 0;
    std::size_t end_ = 0;
    std::size_t taken_ = 0;
    bool closed_ = false;
    bool malformed_ = false;
};

struct AdminAnswer {
    std::int32_t result = 0;
    std::string text;
};

std::optional<AdminAnswer> ask_admin(const std::string& path,
                                     const wire::AdminRequest& request,
                                     std::string_view text,
                                     std::chrono::milliseconds wait,
                                     std::string& error);

struct LoginOutcome {
    bool accepted = false;
    std::int32_t result =
        0; ///< LOGIN_REJECTED's, or GATEWAY_MALFORMED if the answer was not a login's
    wire::LoginAccepted accepted_as{};
    std::uint16_t newest = 0;
    std::uint16_t oldest = 0;
};

class Session {
public:
    Session(std::unique_ptr<Connection> connection, std::uint32_t session, const wire::Key& key);

    LoginOutcome login(std::chrono::milliseconds wait,
                       std::uint64_t last_seen = 0,
                       std::uint16_t capabilities = 0);
    bool logout();

    /// A ceiling `reserve` ahead is made durable before a command passes it: after a restart
    /// client_seq stays above all sent, so no command is taken for a duplicate. Unsent if it fails.
    bool keep_numbering(const std::string& path, std::string& error, std::uint64_t reserve = 1'024);
    [[nodiscard]] const std::string& numbering_error() const noexcept { return numbering_error_; }

    std::uint64_t place(wire::NewOrder order);
    std::uint64_t cancel(std::int64_t order_id, std::int32_t symbol);
    std::uint64_t move(std::int64_t order_id, std::int32_t symbol, std::int64_t price);
    std::uint64_t reduce(std::int64_t order_id, std::int32_t symbol, std::int64_t size);
    /// `side` and, for a bid, `reserve_price` as the order has them.
    std::uint64_t replace(std::int64_t order_id,
                          std::int32_t symbol,
                          std::uint8_t side,
                          std::int64_t price,
                          std::int64_t size_change,
                          std::int64_t reserve_price = 0);
    std::uint64_t increase(std::int64_t order_id,
                           std::int32_t symbol,
                           std::uint8_t side,
                           std::int64_t size,
                           std::int64_t reserve_price);
    std::uint64_t cancel_all(std::int32_t symbol);
    bool resend(std::uint64_t from);
    bool heartbeat();
    /// One at a time: a second before the first's REQUEST_DONE is refused BUSY.
    bool state_request(std::uint32_t request, std::int32_t symbol = wire::kEverySymbol);
    /// `since`: the gateway's clock, ns.
    bool history_request(std::uint32_t request, std::int64_t since);

    std::optional<std::span<const std::byte>> next(std::chrono::milliseconds wait);

    [[nodiscard]] std::int64_t order_id(std::int64_t cl_ord_id) const noexcept {
        return wire::order_id_of(session_, cl_ord_id);
    }
    [[nodiscard]] std::uint64_t last_seen() const noexcept { return last_seen_; }
    [[nodiscard]] std::uint64_t gaps() const noexcept { return gaps_; }
    [[nodiscard]] std::uint64_t next_client_seq() const noexcept { return client_seq_ + 1; }
    void set_client_seq(std::uint64_t last_sent) noexcept { client_seq_ = last_sent; }
    [[nodiscard]] Connection& connection() noexcept { return *connection_; }

private:
    template <class M>
    std::uint64_t command(M message);
    bool reserve_numbers();

    std::unique_ptr<Connection> connection_;
    std::uint32_t session_;
    wire::Key key_;
    std::uint64_t client_seq_ = 0;
    std::uint64_t last_seen_ = 0;
    std::uint64_t gaps_ = 0;
    std::string numbering_path_;
    std::uint64_t ceiling_ = 0;
    std::uint64_t reserve_ = 0;
    std::string numbering_error_;
};

[[nodiscard]] std::optional<std::uint64_t> out_seq_of(std::span<const std::byte> frame) noexcept;

struct Book {
    std::map<std::int64_t, wire::Level, std::greater<>> bids;
    std::map<std::int64_t, wire::Level> asks;
    std::int64_t seq = 0;
    std::int64_t time = 0;
    std::int64_t status = 0;
    std::int64_t trades = 0;
    std::int64_t last_trade_price = 0;
    bool whole = false;
    std::map<std::int64_t, wire::Item> orders;
};

class Subscriber {
public:
    struct Refusal {
        std::int32_t result = 0;
        bool after_gap = false;
    };
    using RefusedHandler = std::function<void(std::int32_t symbol, const Refusal& refusal)>;

    explicit Subscriber(std::unique_ptr<Connection> connection);

    bool subscribe(std::int32_t symbol,
                   std::uint16_t depth,
                   bool trades = true,
                   bool top = false,
                   bool orders = false,
                   bool conflate = false,
                   bool stats = false);
    bool unsubscribe(std::int32_t symbol);

    std::size_t poll(std::chrono::milliseconds wait);

    [[nodiscard]] const Book* book(std::int32_t symbol) const;
    /// Symbol 0: the connection itself was refused (FEED_FULL, FEED_BUFFER_BUDGET).
    [[nodiscard]] std::optional<Refusal> refused(std::int32_t symbol) const;
    /// Called within `poll` as each refusal comes, so a book a gap lost is not dropped silently.
    void on_refused(RefusedHandler handler) { on_refused_ = std::move(handler); }
    [[nodiscard]] std::uint64_t epoch() const noexcept { return epoch_; }
    bool replay_trades(std::int32_t symbol, std::int64_t from);
    [[nodiscard]] const std::vector<wire::TradeRecord>& replayed(std::int32_t symbol) const;
    [[nodiscard]] std::optional<wire::ReplayDone> replay_done(std::int32_t symbol) const;
    bool retransmit(std::int32_t symbol, std::int64_t from, std::int64_t to = 0);
    [[nodiscard]] const std::vector<wire::Batch>& retransmitted(std::int32_t symbol) const;
    [[nodiscard]] std::optional<wire::RetransmitDone> retransmit_done(std::int32_t symbol) const;
    [[nodiscard]] std::optional<wire::Statistics> statistics(std::int32_t symbol) const;
    [[nodiscard]] std::uint64_t conflated() const noexcept { return conflated_; }
    [[nodiscard]] std::uint64_t gaps() const noexcept { return gaps_; }
    [[nodiscard]] std::uint64_t rejected() const noexcept { return rejected_; }
    [[nodiscard]] Connection& connection() noexcept { return *connection_; }

private:
    void apply(std::span<const std::byte> frame);

    struct Wanted {
        std::uint16_t depth = 0;
        bool trades = true;
        bool top = false;
        bool orders = false;
        bool conflate = false;
        bool stats = false;
    };

    std::unique_ptr<Connection> connection_;
    std::map<std::int32_t, Book> books_;
    std::map<std::int32_t, Wanted> wanted_;
    std::map<std::int32_t, std::vector<wire::TradeRecord>> replayed_;
    std::map<std::int32_t, wire::ReplayDone> replay_done_;
    std::map<std::int32_t, std::vector<wire::Batch>> retransmitted_;
    std::map<std::int32_t, wire::RetransmitDone> retransmit_done_;
    std::map<std::int32_t, wire::Statistics> statistics_;
    std::map<std::int32_t, Refusal> refused_;
    std::set<std::int32_t> resubscribing_;
    RefusedHandler on_refused_;
    std::uint64_t conflated_ = 0;
    std::uint64_t epoch_ = 0;
    std::uint64_t gaps_ = 0;
    std::uint64_t rejected_ = 0;
};

} // namespace oeme::client
