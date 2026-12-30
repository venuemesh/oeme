// SPDX-License-Identifier: Apache-2.0
#include "oeme/client/client.hpp"

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <limits>

namespace oeme::client {

namespace {

std::optional<std::uint64_t> read_ceiling(const std::string& path, std::string& error) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) {
            return 0;
        }
        error = path + ": " + std::strerror(errno);
        return std::nullopt;
    }
    std::array<char, 32> text{};
    std::size_t held = 0;
    while (held < text.size()) {
        const ssize_t got = ::read(fd, text.data() + held, text.size() - held);
        if (got < 0 && errno == EINTR) {
            continue;
        }
        if (got <= 0) {
            break;
        }
        held += static_cast<std::size_t>(got);
    }
    ::close(fd);
    std::uint64_t ceiling = 0;
    const char* const end = text.data() + held;
    const auto [at, failed] = std::from_chars(text.data(), end, ceiling);
    if (failed != std::errc{} || (at != end && !(*at == '\n' && at + 1 == end))) {
        error = path + ": not a client_seq ceiling";
        return std::nullopt;
    }
    return ceiling;
}

/// A crash leaves the old file or the new one, whole: temporary file, fsync, rename, folder fsync.
bool write_ceiling(const std::string& path, std::uint64_t ceiling, std::string& error) {
    const std::string temporary = path + ".tmp";
    const int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        error = temporary + ": " + std::strerror(errno);
        return false;
    }
    const std::string text = std::to_string(ceiling) + "\n";
    std::size_t written = 0;
    while (written < text.size()) {
        const ssize_t n = ::write(fd, text.data() + written, text.size() - written);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            break;
        }
        written += static_cast<std::size_t>(n);
    }
    const bool durable = written == text.size() && ::fsync(fd) == 0;
    const int saved = errno;
    ::close(fd);
    if (!durable) {
        error = temporary + ": " + std::strerror(saved);
        ::unlink(temporary.c_str());
        return false;
    }
    if (::rename(temporary.c_str(), path.c_str()) != 0) {
        error = path + ": " + std::strerror(errno);
        ::unlink(temporary.c_str());
        return false;
    }
    const std::size_t slash = path.find_last_of('/');
    const std::string folder = slash == std::string::npos ? std::string{"."}
                               : slash == 0               ? std::string{"/"}
                                                          : path.substr(0, slash);
    const int dir = ::open(folder.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0 || ::fsync(dir) != 0) {
        error = folder + ": " + std::strerror(errno);
        if (dir >= 0) {
            ::close(dir);
        }
        return false;
    }
    ::close(dir);
    return true;
}

} // namespace

std::unique_ptr<Connection> Connection::open(const std::string& host,
                                             std::uint16_t port,
                                             std::string& error) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* found = nullptr;
    const std::string service = std::to_string(port);
    if (const int failed = ::getaddrinfo(host.c_str(), service.c_str(), &hints, &found);
        failed != 0) {
        error = host + ": " + ::gai_strerror(failed);
        return nullptr;
    }
    int fd = -1;
    for (const addrinfo* at = found; at != nullptr; at = at->ai_next) {
        fd = ::socket(at->ai_family, at->ai_socktype | SOCK_CLOEXEC, at->ai_protocol);
        if (fd < 0) {
            continue;
        }
        if (::connect(fd, at->ai_addr, at->ai_addrlen) == 0) {
            break;
        }
        error = host + ":" + service + ": " + std::strerror(errno);
        ::close(fd);
        fd = -1;
    }
    ::freeaddrinfo(found);
    if (fd < 0) {
        if (error.empty()) {
            error = host + ":" + service + ": cannot connect";
        }
        return nullptr;
    }
    const int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return std::unique_ptr<Connection>{new Connection{fd}};
}

std::unique_ptr<Connection> Connection::open_local(const std::string& path, std::string& error) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (path.size() >= sizeof(address.sun_path)) {
        error = path + ": too long for a Unix socket";
        return nullptr;
    }
    std::memcpy(address.sun_path, path.c_str(), path.size() + 1);
    const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0
        || ::connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
        error = path + ": " + std::strerror(errno);
        if (fd >= 0) {
            ::close(fd);
        }
        return nullptr;
    }
    return std::unique_ptr<Connection>{new Connection{fd}};
}

std::optional<AdminAnswer> ask_admin(const std::string& path,
                                     const wire::AdminRequest& request,
                                     std::string_view text,
                                     std::chrono::milliseconds wait,
                                     std::string& error) {
    if (text.size() > wire::kMaxAdminText) {
        error = "the text is longer than a request carries";
        return std::nullopt;
    }
    const std::unique_ptr<Connection> connection = Connection::open_local(path, error);
    if (connection == nullptr) {
        return std::nullopt;
    }
    std::vector<std::byte> frame(sizeof(wire::Header) + sizeof(wire::AdminRequest) + text.size());
    wire::put_with_text(frame.data(), request, text);
    if (!connection->send(frame)) {
        error = path + ": the node closed the channel";
        return std::nullopt;
    }
    AdminAnswer answer;
    for (bool first = true;; first = false) {
        const auto got = connection->next(wait);
        if (!got) {
            error =
                path
                + (connection->closed() ? ": the node closed the channel" : ": no answer in time")
                + (first ? "" : " (part of the answer came)");
            return std::nullopt;
        }
        const auto result = wire::as_with_text<wire::AdminResult>(*got);
        if (!result || result->head.request != request.request
            || (!first && result->head.result != answer.result)) {
            error = path + ": the answer could not be read";
            return std::nullopt;
        }
        answer.result = result->head.result;
        answer.text += result->text;
        if ((result->head.flags & wire::kAdminMore) == 0) {
            return answer;
        }
    }
}

Connection::Connection(int fd) : fd_{fd}, in_(4 * wire::kMaxFrame) {}

Connection::~Connection() {
    close();
}

void Connection::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    closed_ = true;
}

bool Connection::send(std::span<const std::byte> frame) {
    std::size_t sent = 0;
    while (sent < frame.size() && fd_ >= 0) {
        const ssize_t n = ::send(fd_, frame.data() + sent, frame.size() - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            closed_ = true;
            return false;
        }
        sent += static_cast<std::size_t>(n);
    }
    return fd_ >= 0 && sent == frame.size();
}

std::optional<std::span<const std::byte>> Connection::next(std::chrono::milliseconds wait) {
    begin_ += taken_;
    taken_ = 0;
    const auto deadline = std::chrono::steady_clock::now() + wait;
    while (true) {
        const std::span<const std::byte> held{in_.data() + begin_, end_ - begin_};
        const wire::Next next = wire::next_frame(held);
        if (next.kind == wire::Next::Kind::FRAME) {
            taken_ = next.length;
            return held.first(next.length);
        }
        if (next.kind == wire::Next::Kind::MALFORMED) {
            malformed_ = true;
            return std::nullopt;
        }
        if (closed_ || fd_ < 0) {
            return std::nullopt;
        }
        if (in_.size() - end_ < wire::kMaxFrame) {
            std::memmove(in_.data(), in_.data() + begin_, end_ - begin_);
            end_ -= begin_;
            begin_ = 0;
        }
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        pollfd p{.fd = fd_, .events = POLLIN, .revents = 0};
        const int ready = ::poll(&p, 1, static_cast<int>(std::max<std::int64_t>(left.count(), 0)));
        if (ready < 0 && errno == EINTR) {
            continue;
        }
        if (ready <= 0) {
            return std::nullopt;
        }
        const ssize_t got = ::recv(fd_, in_.data() + end_, in_.size() - end_, 0);
        if (got <= 0) {
            if (got < 0 && errno == EINTR) {
                continue;
            }
            closed_ = true;
            continue; // what is held may still hold whole frames
        }
        end_ += static_cast<std::size_t>(got);
    }
}

std::optional<std::uint64_t> out_seq_of(std::span<const std::byte> frame) noexcept {
    if (frame.size() < sizeof(wire::Header) + sizeof(std::uint64_t)) {
        return std::nullopt;
    }
    switch (static_cast<wire::Type>(wire::header_of(frame.data()).type)) {
    case wire::Type::ACK:
    case wire::Type::FILL:
    case wire::Type::ORDER_DONE:
    case wire::Type::TRIGGERED:
    case wire::Type::ORDER_STATUS:
    case wire::Type::BALANCE:
    case wire::Type::POSITION:
    case wire::Type::FUNDS_MOVEMENT:
    case wire::Type::WITHDRAWAL:
    case wire::Type::REQUEST_DONE: {
        std::uint64_t seq = 0;
        std::memcpy(&seq, frame.data() + sizeof(wire::Header), sizeof(seq));
        return seq;
    }
    default:
        return std::nullopt;
    }
}

Session::Session(std::unique_ptr<Connection> connection,
                 std::uint32_t session,
                 const wire::Key& key)
    : connection_{std::move(connection)}, session_{session}, key_{key} {}

LoginOutcome Session::login(std::chrono::milliseconds wait,
                            std::uint64_t last_seen,
                            std::uint16_t capabilities) {
    last_seen_ = last_seen;
    // The gateway speaks first: the challenge the login proves the key over.
    const auto first = connection_->next(wait);
    if (!first) {
        return {};
    }
    const auto challenge = wire::as<wire::Challenge>(*first);
    if (!challenge) {
        return {.accepted = false,
                .result = static_cast<std::int32_t>(wire::GatewayResult::MALFORMED),
                .accepted_as = {}};
    }
    if (!connection_->send(
            wire::Login{.capabilities = capabilities,
                        .session = session_,
                        .proof = wire::login_proof(key_, *challenge, session_, last_seen),
                        .last_seen = last_seen})) {
        return {};
    }
    const auto frame = connection_->next(wait);
    if (!frame) {
        return {};
    }
    if (const auto accepted = wire::as<wire::LoginAccepted>(*frame)) {
        if (accepted->replay_from > 0) {
            // Resumes after `last_seen`, or from the oldest held message if those between are gone.
            last_seen_ = accepted->replay_from - 1;
        }
        return {.accepted = true, .result = 0, .accepted_as = *accepted};
    }
    if (const auto rejected = wire::as<wire::LoginRejected>(*frame)) {
        return {.accepted = false,
                .result = rejected->result,
                .accepted_as = {},
                .newest = rejected->newest,
                .oldest = rejected->oldest};
    }
    return {.accepted = false,
            .result = static_cast<std::int32_t>(wire::GatewayResult::MALFORMED),
            .accepted_as = {}};
}

bool Session::logout() {
    return connection_->send(wire::Logout{});
}

bool Session::keep_numbering(const std::string& path, std::string& error, std::uint64_t reserve) {
    const std::optional<std::uint64_t> stored = read_ceiling(path, error);
    if (!stored) {
        return false;
    }
    // Nothing sent before the restart is above the stored ceiling: the numbers go on above it.
    client_seq_ = std::max(client_seq_, *stored);
    numbering_path_ = path;
    reserve_ = std::max<std::uint64_t>(reserve, 1);
    if (!reserve_numbers()) {
        error = numbering_error_;
        numbering_path_.clear();
        return false;
    }
    return true;
}

bool Session::reserve_numbers() {
    // The gateway takes no client_seq above the largest int64.
    constexpr auto kMost = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    const std::uint64_t ceiling =
        client_seq_ >= kMost - std::min(reserve_, kMost) ? kMost : client_seq_ + reserve_;
    numbering_error_.clear();
    if (!write_ceiling(numbering_path_, ceiling, numbering_error_)) {
        return false;
    }
    ceiling_ = ceiling;
    return true;
}

template <class M>
std::uint64_t Session::command(M message) {
    if (!numbering_path_.empty() && client_seq_ >= ceiling_ && !reserve_numbers()) {
        return 0;
    }
    message.client_seq = ++client_seq_;
    return connection_->send(message) ? message.client_seq : 0;
}

std::uint64_t Session::place(wire::NewOrder order) {
    return command(order);
}
std::uint64_t Session::cancel(std::int64_t order_id, std::int32_t symbol) {
    return command(wire::Cancel{.order_id = order_id, .symbol = symbol});
}
std::uint64_t Session::move(std::int64_t order_id, std::int32_t symbol, std::int64_t price) {
    return command(wire::Move{.order_id = order_id, .symbol = symbol, .price = price});
}
std::uint64_t Session::reduce(std::int64_t order_id, std::int32_t symbol, std::int64_t size) {
    return command(wire::Reduce{.order_id = order_id, .symbol = symbol, .size = size});
}
std::uint64_t Session::replace(std::int64_t order_id,
                               std::int32_t symbol,
                               std::uint8_t side,
                               std::int64_t price,
                               std::int64_t size_change,
                               std::int64_t reserve_price) {
    return command(wire::Replace{.order_id = order_id,
                                 .symbol = symbol,
                                 .side = side,
                                 .price = price,
                                 .size_change = size_change,
                                 .reserve_price = reserve_price});
}
std::uint64_t Session::increase(std::int64_t order_id,
                                std::int32_t symbol,
                                std::uint8_t side,
                                std::int64_t size,
                                std::int64_t reserve_price) {
    return command(wire::Increase{.order_id = order_id,
                                  .symbol = symbol,
                                  .side = side,
                                  .size = size,
                                  .reserve_price = reserve_price});
}
std::uint64_t Session::cancel_all(std::int32_t symbol) {
    return command(wire::CancelAll{.symbol = symbol});
}
bool Session::resend(std::uint64_t from) {
    return connection_->send(wire::Resend{.from = from});
}
bool Session::heartbeat() {
    return connection_->send(wire::Heartbeat{});
}
bool Session::state_request(std::uint32_t request, std::int32_t symbol) {
    return connection_->send(wire::StateRequest{.request = request, .symbol = symbol});
}
bool Session::history_request(std::uint32_t request, std::int64_t since) {
    return connection_->send(wire::HistoryRequest{.request = request, .since = since});
}

std::optional<std::span<const std::byte>> Session::next(std::chrono::milliseconds wait) {
    const auto frame = connection_->next(wait);
    if (frame) {
        if (const auto seq = out_seq_of(*frame)) {
            if (*seq > last_seen_ + 1) {
                gaps_ += *seq - last_seen_ - 1;
            }
            if (*seq > last_seen_) {
                last_seen_ = *seq;
            }
        }
    }
    return frame;
}

Subscriber::Subscriber(std::unique_ptr<Connection> connection)
    : connection_{std::move(connection)} {}

bool Subscriber::subscribe(std::int32_t symbol,
                           std::uint16_t depth,
                           bool trades,
                           bool top,
                           bool orders,
                           bool conflate,
                           bool stats) {
    wanted_[symbol] = Wanted{.depth = depth,
                             .trades = trades,
                             .top = top,
                             .orders = orders,
                             .conflate = conflate,
                             .stats = stats};
    books_[symbol] = Book{};
    refused_.erase(symbol);
    resubscribing_.erase(symbol);
    const auto flag = [](bool on) { return on ? std::uint8_t{1} : std::uint8_t{0}; };
    return connection_->send(wire::Subscribe{.depth = depth,
                                             .symbol = symbol,
                                             .trades = flag(trades),
                                             .top = flag(top),
                                             .orders = flag(orders),
                                             .conflate = flag(conflate),
                                             .stats = flag(stats)});
}

bool Subscriber::retransmit(std::int32_t symbol, std::int64_t from, std::int64_t to) {
    retransmitted_[symbol].clear();
    retransmit_done_.erase(symbol);
    return connection_->send(wire::Retransmit{.symbol = symbol, .from = from, .to = to});
}

const std::vector<wire::Batch>& Subscriber::retransmitted(std::int32_t symbol) const {
    static const std::vector<wire::Batch> kNone;
    const auto found = retransmitted_.find(symbol);
    return found == retransmitted_.end() ? kNone : found->second;
}

std::optional<wire::RetransmitDone> Subscriber::retransmit_done(std::int32_t symbol) const {
    const auto found = retransmit_done_.find(symbol);
    if (found == retransmit_done_.end()) {
        return std::nullopt;
    }
    return found->second;
}

std::optional<wire::Statistics> Subscriber::statistics(std::int32_t symbol) const {
    const auto found = statistics_.find(symbol);
    if (found == statistics_.end()) {
        return std::nullopt;
    }
    return found->second;
}

bool Subscriber::unsubscribe(std::int32_t symbol) {
    wanted_.erase(symbol);
    books_.erase(symbol);
    refused_.erase(symbol);
    resubscribing_.erase(symbol);
    return connection_->send(wire::Unsubscribe{.symbol = symbol});
}

bool Subscriber::replay_trades(std::int32_t symbol, std::int64_t from) {
    replayed_[symbol].clear();
    replay_done_.erase(symbol);
    return connection_->send(wire::ReplayTrades{.symbol = symbol, .from = from});
}

const std::vector<wire::TradeRecord>& Subscriber::replayed(std::int32_t symbol) const {
    static const std::vector<wire::TradeRecord> kNone;
    const auto found = replayed_.find(symbol);
    return found == replayed_.end() ? kNone : found->second;
}

std::optional<wire::ReplayDone> Subscriber::replay_done(std::int32_t symbol) const {
    const auto found = replay_done_.find(symbol);
    if (found == replay_done_.end()) {
        return std::nullopt;
    }
    return found->second;
}

const Book* Subscriber::book(std::int32_t symbol) const {
    const auto found = books_.find(symbol);
    return found == books_.end() ? nullptr : &found->second;
}

std::optional<Subscriber::Refusal> Subscriber::refused(std::int32_t symbol) const {
    const auto found = refused_.find(symbol);
    if (found == refused_.end()) {
        return std::nullopt;
    }
    return found->second;
}

std::size_t Subscriber::poll(std::chrono::milliseconds wait) {
    std::size_t applied = 0;
    auto frame = connection_->next(wait);
    while (frame) {
        apply(*frame);
        ++applied;
        frame = connection_->next(std::chrono::milliseconds{0});
    }
    return applied;
}

void Subscriber::apply(std::span<const std::byte> frame) {
    if (const auto snapshot = wire::as_snapshot(frame)) {
        const auto found = books_.find(snapshot->head.symbol);
        if (found == books_.end()) {
            return;
        }
        resubscribing_.erase(snapshot->head.symbol);
        Book& book = found->second;
        const Book was = book;
        book = Book{};
        book.trades = was.trades;
        book.last_trade_price = was.last_trade_price;
        book.status = was.status;
        book.seq = snapshot->head.seq;
        book.time = snapshot->head.time;
        for (std::size_t i = 0; i < snapshot->head.bids; ++i) {
            const wire::Level level = snapshot->level(i);
            book.bids[level.price] = level;
        }
        for (std::size_t i = 0; i < snapshot->head.asks; ++i) {
            const wire::Level level = snapshot->level(snapshot->head.bids + i);
            book.asks[level.price] = level;
        }
        book.whole = true;
        return;
    }
    if (const auto batch = wire::as_batch(frame)) {
        const std::uint16_t flags = wire::header_of(frame.data()).flags;
        if ((flags & wire::kRetransmitted) != 0) {
            retransmitted_[batch->head.symbol].push_back(batch->head);
            return;
        }
        const auto found = books_.find(batch->head.symbol);
        if (found == books_.end() || !found->second.whole) {
            return;
        }
        Book& book = found->second;
        if ((flags & wire::kOrderSnapshot) != 0) {
            if (batch->head.last_seq == book.seq) {
                for (std::size_t i = 0; i < batch->head.count; ++i) {
                    const wire::Item item = batch->item(i);
                    book.orders[item.orders] = item;
                }
            }
            return;
        }
        if ((flags & wire::kConflated) != 0 && (flags & wire::kMore) == 0) {
            ++conflated_;
        }
        if (batch->head.first_seq <= book.seq) {
            return; // before the snapshot
        }
        if (batch->head.first_seq != book.seq + 1) {
            ++gaps_;
            book.whole = false;
            const std::int32_t symbol = batch->head.symbol;
            const Wanted wanted = wanted_[symbol];
            subscribe(symbol, wanted.depth, wanted.trades, wanted.top, wanted.orders,
                      wanted.conflate, wanted.stats);
            // A refusal of it is told as the loss of this book, not dropped silently.
            resubscribing_.insert(symbol);
            return;
        }
        for (std::size_t i = 0; i < batch->head.count; ++i) {
            const wire::Item item = batch->item(i);
            switch (item.kind) {
            case wire::ItemKind::LEVEL: {
                const wire::Level level{
                    .price = item.price, .size = item.size, .orders = item.orders};
                if (item.side == wire::kBid) {
                    if (item.size == 0) {
                        book.bids.erase(item.price);
                    } else {
                        book.bids[item.price] = level;
                    }
                } else if (item.size == 0) {
                    book.asks.erase(item.price);
                } else {
                    book.asks[item.price] = level;
                }
                break;
            }
            case wire::ItemKind::TRADE:
                ++book.trades;
                book.last_trade_price = item.price;
                break;
            case wire::ItemKind::STATUS:
                book.status = item.size;
                break;
            case wire::ItemKind::TOP:
                break;
            case wire::ItemKind::ORDER_ADDED:
            case wire::ItemKind::ORDER_CHANGED:
                book.orders[item.orders] = item;
                break;
            case wire::ItemKind::ORDER_DELETED:
                book.orders.erase(item.orders);
                break;
            }
        }
        // A batch longer than a frame goes on in the next, with the same numbers.
        if ((wire::header_of(frame.data()).flags & wire::kMore) == 0) {
            book.seq = batch->head.last_seq;
        }
        book.time = batch->head.time;
        return;
    }
    if (const auto rejected = wire::as<wire::SubscribeRejected>(frame)) {
        ++rejected_;
        const std::int32_t symbol = rejected->symbol;
        const Refusal refusal{.result = rejected->result,
                              .after_gap = resubscribing_.erase(symbol) > 0};
        books_.erase(symbol);
        wanted_.erase(symbol);
        refused_[symbol] = refusal;
        if (on_refused_) {
            on_refused_(symbol, refusal);
        }
        return;
    }
    if (const auto hello = wire::as<wire::FeedHello>(frame)) {
        epoch_ = hello->epoch;
        return;
    }
    if (const auto replay = wire::as_trade_replay(frame)) {
        std::vector<wire::TradeRecord>& into = replayed_[replay->head.symbol];
        for (std::size_t i = 0; i < replay->head.count; ++i) {
            into.push_back(replay->trade(i));
        }
        return;
    }
    if (const auto done = wire::as<wire::ReplayDone>(frame)) {
        replay_done_[done->symbol] = *done;
        return;
    }
    if (const auto done = wire::as<wire::RetransmitDone>(frame)) {
        retransmit_done_[done->symbol] = *done;
        return;
    }
    if (const auto stats = wire::as<wire::Statistics>(frame)) {
        statistics_[stats->symbol] = *stats;
    }
}

} // namespace oeme::client
