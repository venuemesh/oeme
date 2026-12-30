// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/feed.hpp"

#include "oeme/gateway/out_buffer.hpp"
#include "oeme/gateway/proxy_header.hpp"

#include "oeme/core/model/matcher_event_pool.hpp"

#include "oeme/wire/feed.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <map>
#include <set>
#include <span>
#include <unordered_map>

namespace oeme::gateway {

namespace {

using core::MatcherTradeEvent;
using core::OrderCommand;
using core::OrderCommandType;

std::int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

constexpr std::int64_t kMs = 1'000'000;
constexpr std::int64_t kTimerNs = 50 * kMs;
constexpr std::size_t kApplyAtOnce = 4'096;
constexpr int kEventsBetweenDrains = 16;
/// Per connection per tick, so a subscribe loop costs a refusal each time, not a snapshot.
constexpr std::uint32_t kSubscribesPerTick = 64;
constexpr std::size_t kMostReplayTrades = 16 * wire::kMaxReplayTrades;
constexpr std::size_t kReplayMargin = 4'096;
/// All connections together. A deep book may overdraw; `orders` subscriptions wait until repaid.
constexpr std::size_t kOrderSnapshotItemsPerTick = 65'536;

/// Chains of independent removals, which may be split across records.
bool removes_only(OrderCommandType type) {
    return type == OrderCommandType::CANCEL_ALL_ORDERS
           || type == OrderCommandType::CANCEL_ACCOUNT_ORDERS
           || type == OrderCommandType::CANCEL_SYMBOL_ORDERS || type == OrderCommandType::TIME_TICK
           || type == OrderCommandType::END_OF_DAY;
}

void bump(std::atomic<std::uint64_t>& counter, std::uint64_t by) {
    counter.fetch_add(by, std::memory_order_relaxed);
}

std::int64_t saturated_add(std::int64_t a, std::int64_t b) {
    std::int64_t out = 0;
    if (__builtin_add_overflow(a, b, &out)) {
        return b > 0 ? std::numeric_limits<std::int64_t>::max()
                     : std::numeric_limits<std::int64_t>::min();
    }
    return out;
}
std::int64_t saturated_mul(std::int64_t a, std::int64_t b) {
    std::int64_t out = 0;
    if (__builtin_mul_overflow(a, b, &out)) {
        return (a < 0) != (b < 0) ? std::numeric_limits<std::int64_t>::min()
                                  : std::numeric_limits<std::int64_t>::max();
    }
    return out;
}

bool feeds(const OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::REDUCE_ORDER:
    case OrderCommandType::INCREASE_ORDER:
    case OrderCommandType::REPLACE_ORDER:
    case OrderCommandType::SET_SYMBOL_STATUS:
    case OrderCommandType::SETTLE_SYMBOL:
    case OrderCommandType::UNCROSS:
    case OrderCommandType::RESET:
        return cmd.result_code == core::CommandResultCode::SUCCESS;
    case OrderCommandType::LIQUIDATE:
    case OrderCommandType::CANCEL_ALL_ORDERS:
    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
    case OrderCommandType::CANCEL_ACCOUNT_ORDERS:
    case OrderCommandType::TIME_TICK:
    case OrderCommandType::END_OF_DAY:
    case OrderCommandType::SET_MARK_PRICE:
        return cmd.matcher_event != core::kNoEvent;
    default:
        return false;
    }
}

} // namespace

void seed(core::MarketDataEngine& engine, const core::OrderBook& book) {
    std::vector<core::SeedOrder> orders;
    for (const auto& side : {book.ask_orders(), book.bid_orders()}) {
        for (const core::Order& order : side) {
            core::SeedOrder seeded{.order_id = order.order_id,
                                   .price = order.price,
                                   .remaining = order.remaining(),
                                   .side = order.action};
            if (const auto slice = book.iceberg(order.order_id)) {
                seeded.display = slice->display_size;
                seeded.visible = slice->visible;
            }
            orders.push_back(seeded);
        }
    }
    std::vector<core::SeedStop> stops;
    for (const core::StopOrder& stop : book.stop_orders()) {
        stops.push_back(core::SeedStop{.order_id = stop.order_id,
                                       .price = stop.price,
                                       .size = stop.size,
                                       .side = stop.action,
                                       .type = stop.type});
    }
    engine.seed(book.symbol_spec(), orders, stops, book.status(), book.last_trade_price());
}

/// SPSC byte ring; a record never wraps: one that would leaves a skip and restarts at the start.
struct Feed::Queue {
    struct Head {
        std::uint32_t length = 0; ///< includes this head; a multiple of 8
        std::uint32_t events = 0; ///< kSkip: only a skip to the end
    };
    static constexpr std::uint32_t kSkip = 0xFFFF'FFFFU;
    /// The chain could not be carried: the feed's book of the symbol is wrong from here.
    static constexpr std::uint32_t kLost = 0xFFFF'FFFEU;
    /// A symbol added at run time: its spec in place of a chain.
    static constexpr std::uint32_t kAdded = 0xFFFF'FFFDU;
    static constexpr std::size_t kLine = 64;

    explicit Queue(std::size_t bytes)
        : ring(std::bit_ceil(std::max<std::size_t>(bytes, 4'096))),
          mask{ring.size() - 1},
          wake_fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)} {}
    ~Queue() {
        if (wake_fd >= 0) {
            ::close(wake_fd);
        }
    }
    Queue(const Queue&) = delete;
    Queue& operator=(const Queue&) = delete;

    static std::size_t size_of(std::size_t payload) {
        const std::size_t raw = sizeof(Head) + sizeof(OrderCommand) + payload;
        return (raw + 7) & ~std::size_t{7};
    }

    [[nodiscard]] std::size_t most_events() const {
        return (ring.size() / 2 - sizeof(Head) - sizeof(OrderCommand)) / sizeof(MatcherTradeEvent);
    }

    bool push(const OrderCommand& cmd,
              std::span<const MatcherTradeEvent> events,
              bool lost = false) {
        return put(cmd, std::as_bytes(events),
                   lost ? kLost : static_cast<std::uint32_t>(events.size()));
    }

    bool push_symbol(const core::CoreSymbolSpecification& spec) {
        return put(OrderCommand{}, std::as_bytes(std::span{&spec, 1}), kAdded);
    }

    bool put(const OrderCommand& cmd, std::span<const std::byte> payload, std::uint32_t kind) {
        const std::size_t need = size_of(payload.size());
        if (need > ring.size() / 2) {
            return false;
        }
        std::uint64_t at = tail.load(std::memory_order_relaxed);
        const std::size_t to_end = ring.size() - (at & mask);
        const std::size_t total = need + (to_end < need ? to_end : 0);
        bool waited = false;
        while (at + total - cached_head > ring.size()) {
            cached_head = head.load(std::memory_order_acquire);
            if (at + total - cached_head <= ring.size()) {
                break;
            }
            if (closed.load(std::memory_order_acquire)) {
                return false;
            }
            if (!waited) {
                waited = true;
                bump(waits, 1);
            }
            std::this_thread::yield();
        }
        if (to_end < need) {
            const Head skip{.length = static_cast<std::uint32_t>(to_end), .events = kSkip};
            std::memcpy(ring.data() + (at & mask), &skip, sizeof(skip));
            at += to_end;
        }
        std::byte* out = ring.data() + (at & mask);
        const Head h{.length = static_cast<std::uint32_t>(need), .events = kind};
        std::memcpy(out, &h, sizeof(h));
        std::memcpy(out + sizeof(Head), &cmd, sizeof(OrderCommand));
        if (!payload.empty()) {
            std::memcpy(out + sizeof(Head) + sizeof(OrderCommand), payload.data(), payload.size());
        }
        tail.store(at + need, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (sleeping.load(std::memory_order_relaxed) && sleeping.exchange(false) && wake_fd >= 0) {
            const std::uint64_t one = 1;
            [[maybe_unused]] const ssize_t written = ::write(wake_fd, &one, sizeof(one));
        }
        return true;
    }

    template <class Fn, class Added>
    std::size_t take(std::size_t most, Fn&& fn, Added&& added) {
        std::uint64_t at = head.load(std::memory_order_relaxed);
        const std::uint64_t end = tail.load(std::memory_order_acquire);
        std::size_t taken = 0;
        while (at != end && taken < most) {
            const std::byte* in = ring.data() + (at & mask);
            Head h;
            std::memcpy(&h, in, sizeof(h));
            if (h.events == kAdded) {
                core::CoreSymbolSpecification spec;
                std::memcpy(&spec, in + sizeof(Head) + sizeof(OrderCommand), sizeof(spec));
                added(spec);
                ++taken;
            } else if (h.events != kSkip) {
                OrderCommand cmd;
                std::memcpy(&cmd, in + sizeof(Head), sizeof(OrderCommand));
                const bool lost = h.events == kLost;
                const std::span<const MatcherTradeEvent> events{
                    reinterpret_cast<const MatcherTradeEvent*>(in + sizeof(Head)
                                                               + sizeof(OrderCommand)),
                    lost ? 0 : h.events};
                fn(cmd, events, lost);
                ++taken;
            }
            at += h.length;
        }
        head.store(at, std::memory_order_release);
        return taken;
    }

    [[nodiscard]] bool empty() const {
        return head.load(std::memory_order_acquire) == tail.load(std::memory_order_acquire);
    }

    bool sleep() {
        sleeping.store(true, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (!empty()) {
            sleeping.store(false, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    std::vector<std::byte> ring;
    std::size_t mask;
    alignas(kLine) std::atomic<std::uint64_t> head{0};
    alignas(kLine) std::atomic<std::uint64_t> tail{0};
    std::uint64_t cached_head = 0;
    std::vector<MatcherTradeEvent> scratch;
    alignas(kLine) std::atomic<bool> sleeping{false};
    std::atomic<bool> closed{false};
    std::atomic<std::uint64_t> waits{0};
    std::atomic<std::uint64_t> chains_split{0};
    std::atomic<std::uint64_t> chains_lost{0};
    int wake_fd = -1;
};

struct Feed::Loop {
    struct Subscription {
        std::uint16_t depth = 0;
        bool trades = true;
        bool top = false;
        bool orders = false;
        bool conflate = false;
        bool stats = false;
        /// Per subscription, so the snapshot path and the tick path never stand in for each other.
        std::int64_t stats_told = -1;
        bool held = false;
        std::int64_t held_from = 0;
        std::vector<wire::Level> told_bids{};
        std::vector<wire::Level> told_asks{};
        std::vector<wire::Item> held_items{};
    };
    struct Want {
        bool trades = true;
        bool top = false;
        bool orders = false;
    };
    struct Retained {
        std::int64_t first = 0;
        std::int64_t last = 0;
        std::int64_t time = 0;
        std::vector<wire::Item> items;
    };
    struct Stats {
        std::int64_t open = 0;
        std::int64_t high = 0;
        std::int64_t low = 0;
        std::int64_t last = 0;
        std::int64_t volume = 0;
        std::int64_t turnover = 0;
        /// The other fields move only with a trade, so this count tells whether they changed.
        std::int64_t trades = 0;
    };
    struct Connection {
        int fd = -1;
        std::vector<std::byte> in;
        std::size_t in_used = 0;
        OutBuffer out;
        std::map<std::int32_t, Subscription> subscriptions;
        PeerKey peer{};
        bool counted = false;
        bool awaiting_proxy = false;
        std::int64_t bare_since_ns = 0;
        std::int64_t sent_ns = 0;
        std::uint32_t subscribes = 0;
        bool hello_sent = false;
        std::uint32_t holding = 0;
        bool listed = false;
        bool writing = false;
        bool dirty = false;
        bool dead = false;
    };
    struct Symbol {
        std::vector<int> fds;
        std::uint16_t depth = 0;
        std::map<std::uint16_t, std::uint32_t> depths;
        bool lost = false;
        std::vector<wire::Level> bids;
        std::vector<wire::Level> asks;
        Stats stats;
        std::vector<Retained> ring;
        std::uint64_t ring_written = 0;
    };
    struct Counters {
        std::atomic<std::uint64_t> subscribers{0};
        std::atomic<std::uint64_t> subscriptions{0};
        std::atomic<std::uint64_t> commands{0};
        std::atomic<std::uint64_t> messages{0};
        std::atomic<std::uint64_t> batches{0};
        std::atomic<std::uint64_t> snapshots{0};
        std::atomic<std::uint64_t> replays{0};
        std::atomic<std::uint64_t> bytes{0};
        std::atomic<std::uint64_t> subscribes_rejected{0};
        std::atomic<std::uint64_t> dropped_slow{0};
        std::atomic<std::uint64_t> turned_away{0};
        std::atomic<std::uint64_t> proxy_refused{0};
        std::atomic<std::uint64_t> refused_full{0};
        std::atomic<std::uint64_t> refused_budget{0};
        std::atomic<std::uint64_t> buffered{0};
        std::atomic<std::uint64_t> retransmits{0};
        std::atomic<std::uint64_t> conflated{0};
        std::atomic<std::uint64_t> statistics{0};
    };

    Loop(Feed& owner, Queue& the_queue)
        : feed{&owner},
          queue{&the_queue},
          engine{[this](const core::MarketDataMessage& m) { said.push_back(m); }} {}

    ~Loop() {
        for (auto& [fd, c] : connections) {
            ::close(fd);
        }
        if (listen_fd >= 0) {
            ::close(listen_fd);
        }
        if (epoll_fd >= 0) {
            ::close(epoll_fd);
        }
    }
    Loop(const Loop&) = delete;
    Loop& operator=(const Loop&) = delete;

    bool listen(std::string& error) {
        epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
        listen_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (epoll_fd < 0 || listen_fd < 0) {
            error = std::string{"feed: "} + std::strerror(errno);
            return false;
        }
        const int one = 1;
        ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(feed->config_.port);
        if (::inet_pton(AF_INET, feed->config_.address.c_str(), &address.sin_addr) != 1) {
            error = "feed.address: not an IPv4 address: " + feed->config_.address;
            return false;
        }
        if (::bind(listen_fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0
            || ::listen(listen_fd, 128) != 0) {
            error = "feed: cannot listen on " + feed->config_.address + ":"
                    + std::to_string(feed->config_.port) + ": " + std::strerror(errno);
            return false;
        }
        socklen_t length = sizeof(address);
        ::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&address), &length);
        feed->port_.store(ntohs(address.sin_port));
        watch(listen_fd, EPOLLIN, EPOLL_CTL_ADD);
        if (queue->wake_fd >= 0) {
            watch(queue->wake_fd, EPOLLIN, EPOLL_CTL_ADD);
        }
        return true;
    }

    void watch(int fd, std::uint32_t events, int op) const {
        epoll_event event{};
        event.events = events;
        event.data.fd = fd;
        ::epoll_ctl(epoll_fd, op, fd, &event);
    }

    void run() {
        if (feed->config_.cpu >= 0) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(static_cast<unsigned>(feed->config_.cpu), &set);
            ::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set);
        }
        std::array<epoll_event, 64> events{};
        std::int64_t next_timers = now_ns() + kTimerNs;
        while (true) {
            const bool running = feed->running_.load();
            if (!running && queue->empty()) {
                break;
            }
            int timeout = 0;
            if (running && queue->sleep()) {
                timeout = static_cast<int>(kTimerNs / kMs);
            }
            const int n =
                ::epoll_wait(epoll_fd, events.data(), static_cast<int>(events.size()), timeout);
            queue->sleeping.store(false, std::memory_order_relaxed);
            now = now_ns();
            for (int i = 0; i < n; ++i) {
                if (i > 0 && i % kEventsBetweenDrains == 0) {
                    drain(); // the results stage waits on the queue, not on the subscribers
                }
                const int fd = events[static_cast<std::size_t>(i)].data.fd;
                const std::uint32_t what = events[static_cast<std::size_t>(i)].events;
                if (fd == listen_fd) {
                    accept_all();
                } else if (fd == queue->wake_fd) {
                    std::uint64_t count = 0;
                    [[maybe_unused]] const ssize_t got =
                        ::read(queue->wake_fd, &count, sizeof(count));
                } else if (const auto found = connections.find(fd); found != connections.end()) {
                    Connection& c = *found->second;
                    if (!c.dead && (what & (EPOLLIN | EPOLLHUP | EPOLLERR)) != 0) {
                        read_from(c);
                    }
                    if (!c.dead && (what & EPOLLOUT) != 0) {
                        mark(c);
                    }
                }
            }
            drain();
            flush_dirty();
            if (!holders.empty()) {
                release_ready();
                flush_dirty();
            }
            if (now >= next_timers) {
                timers();
                next_timers = now + kTimerNs;
            }
            bury();
        }
        for (auto& [fd, c] : connections) {
            end(*c);
        }
        bury();
    }

    void drain() {
        queue->take(
            kApplyAtOnce,
            [this](OrderCommand cmd, std::span<const MatcherTradeEvent> chain, bool lost) {
                if (lost) {
                    lose(cmd);
                } else {
                    apply(cmd, chain);
                }
            },
            [this](const core::CoreSymbolSpecification& spec) { add(spec); });
    }

    void add(const core::CoreSymbolSpecification& spec) {
        if (engine.follows(spec.symbol_id)) {
            return;
        }
        engine.add_symbol(spec);
        prime(spec.symbol_id);
    }

    void lose(const OrderCommand& cmd) {
        Symbol& s = symbols[cmd.symbol];
        s.lost = true;
        for (const int fd : s.fds) {
            end(*connections.at(fd));
        }
    }

    void apply(OrderCommand cmd, std::span<const MatcherTradeEvent> chain) {
        core::EventRef head = core::kNoEvent;
        core::EventRef last = core::kNoEvent;
        for (const MatcherTradeEvent& event : chain) {
            const core::EventRef ref = pool.acquire();
            pool[ref] = event;
            pool[ref].next = core::kNoEvent;
            if (last == core::kNoEvent) {
                head = ref;
            } else {
                pool[last].next = ref;
            }
            last = ref;
        }
        cmd.clear_carried_references();
        cmd.matcher_event = head;
        applied_time = cmd.timestamp;
        said.clear();
        engine.on_result(cmd, core::EventPoolView{pool});
        if (feed->config_.trades != nullptr) {
            feed->config_.trades->record(cmd, core::EventPoolView{pool});
        }
        if (head != core::kNoEvent) {
            pool.release_chain(head);
        }
        bump(counters.commands, 1);
        bump(counters.messages, said.size());
        const bool named = l3_subscriptions > 0;
        if (named) {
            name_orders();
        }

        // A symbol at a time: only an account-wide cancel spans books.
        std::size_t from = 0;
        while (from < said.size()) {
            std::size_t to = from + 1;
            while (to < said.size() && said[to].symbol == said[from].symbol) {
                ++to;
            }
            const std::int32_t symbol = said[from].symbol;
            const auto messages =
                std::span<const core::MarketDataMessage>{said}.subspan(from, to - from);
            Symbol& s = symbols[symbol];
            tally(s.stats, messages);
            publish(symbol, s, messages, named);
            from = to;
        }
    }

    std::int64_t feed_id(std::int64_t order_id) {
        const auto [at, fresh] = feed_ids.try_emplace(order_id, next_feed_id);
        if (fresh) {
            ++next_feed_id;
        }
        return at->second;
    }

    void name_orders() {
        for (core::MarketDataMessage& m : said) {
            switch (m.type) {
            case core::MarketDataType::ORDER_ADDED:
            case core::MarketDataType::ORDER_CHANGED:
                m.order_id = feed_id(m.order_id);
                break;
            case core::MarketDataType::ORDER_DELETED:
                if (const auto found = feed_ids.find(m.order_id); found != feed_ids.end()) {
                    m.order_id = found->second;
                    feed_ids.erase(found);
                } else {
                    m.order_id = next_feed_id++;
                }
                break;
            default:
                break;
            }
        }
    }

    void drop_orders() {
        if (l3_subscriptions > 0 && --l3_subscriptions == 0) {
            feed_ids.clear();
        }
    }

    static void tally(Stats& st, std::span<const core::MarketDataMessage> messages) {
        for (const core::MarketDataMessage& m : messages) {
            if (m.type != core::MarketDataType::TRADE) {
                continue;
            }
            if (st.trades == 0) {
                st.open = m.price;
                st.high = m.price;
                st.low = m.price;
            }
            st.high = std::max(st.high, m.price);
            st.low = std::min(st.low, m.price);
            st.last = m.price;
            st.volume = saturated_add(st.volume, m.size);
            st.turnover = saturated_add(st.turnover, saturated_mul(m.price, m.size));
            ++st.trades;
        }
    }

    void send_stats(Connection& c, std::int32_t symbol, const Stats& st) {
        std::array<std::byte, wire::kFrameLength<wire::Statistics>> frame{};
        wire::put(frame.data(), wire::Statistics{.symbol = symbol,
                                                 .seq = engine.sequence(symbol),
                                                 .time = applied_time,
                                                 .open = st.open,
                                                 .high = st.high,
                                                 .low = st.low,
                                                 .last = st.last,
                                                 .volume = st.volume,
                                                 .turnover = st.turnover,
                                                 .trades = st.trades});
        append(c, frame.data(), frame.size());
        bump(counters.statistics, 1);
    }

    [[nodiscard]] std::uint16_t view_depth(const Symbol& s) const {
        return feed->config_.retransmit_batches > 0 && !s.lost ? feed->config_.max_depth : s.depth;
    }

    void top_of(std::int32_t symbol,
                std::uint16_t depth,
                std::vector<wire::Level>& to_bids,
                std::vector<wire::Level>& to_asks) {
        engine.fill_l2(symbol, depth, l2);
        to_bids.clear();
        to_asks.clear();
        for (const core::L2Level& level : l2.bids()) {
            to_bids.push_back(
                wire::Level{.price = level.price, .size = level.volume, .orders = level.orders});
        }
        for (const core::L2Level& level : l2.asks()) {
            to_asks.push_back(
                wire::Level{.price = level.price, .size = level.volume, .orders = level.orders});
        }
    }

    /// A vanished level goes out with size 0. Both sides best first.
    static void diff(std::span<const wire::Level> was,
                     std::span<const wire::Level> now,
                     std::size_t depth,
                     std::uint8_t side,
                     std::vector<wire::Item>& items) {
        was = was.first(std::min(depth, was.size()));
        now = now.first(std::min(depth, now.size()));
        const auto better = [side](std::int64_t a, std::int64_t b) {
            return side == wire::kBid ? a > b : a < b;
        };
        std::size_t i = 0;
        std::size_t j = 0;
        while (i < was.size() || j < now.size()) {
            if (j == now.size() || (i < was.size() && better(was[i].price, now[j].price))) {
                items.push_back(
                    wire::Item{.kind = wire::ItemKind::LEVEL, .side = side, .price = was[i].price});
                ++i;
            } else if (i == was.size() || better(now[j].price, was[i].price)) {
                items.push_back(wire::Item{.kind = wire::ItemKind::LEVEL,
                                           .side = side,
                                           .price = now[j].price,
                                           .size = now[j].size,
                                           .orders = now[j].orders});
                ++j;
            } else {
                if (was[i].size != now[j].size || was[i].orders != now[j].orders) {
                    items.push_back(wire::Item{.kind = wire::ItemKind::LEVEL,
                                               .side = side,
                                               .price = now[j].price,
                                               .size = now[j].size,
                                               .orders = now[j].orders});
                }
                ++i;
                ++j;
            }
        }
    }

    static void add_items(const Want& want,
                          std::span<const core::MarketDataMessage> messages,
                          std::vector<wire::Item>& out) {
        for (const core::MarketDataMessage& m : messages) {
            const std::uint8_t side = m.side == core::OrderAction::BID ? wire::kBid : wire::kAsk;
            switch (m.type) {
            case core::MarketDataType::TRADE:
                if (want.trades) {
                    out.push_back(wire::Item{.kind = wire::ItemKind::TRADE,
                                             .side = side,
                                             .price = m.price,
                                             .size = m.size,
                                             .orders = m.trade_id});
                }
                break;
            case core::MarketDataType::TOP:
                if (want.top) {
                    out.push_back(wire::Item{.kind = wire::ItemKind::TOP,
                                             .price = m.price,
                                             .size = m.size,
                                             .ask_price = m.ask_price,
                                             .ask_size = m.ask_size});
                }
                break;
            case core::MarketDataType::STATUS:
                out.push_back(wire::Item{.kind = wire::ItemKind::STATUS, .size = m.size});
                break;
            case core::MarketDataType::ORDER_ADDED:
            case core::MarketDataType::ORDER_CHANGED:
            case core::MarketDataType::ORDER_DELETED:
                if (want.orders) {
                    const bool gone = m.type == core::MarketDataType::ORDER_DELETED;
                    out.push_back(wire::Item{
                        .kind = static_cast<wire::ItemKind>(static_cast<std::uint8_t>(m.type)),
                        .side = side,
                        .price = m.price,
                        .size = gone ? 0 : m.size,
                        .orders = m.order_id});
                }
                break;
            default:
                break;
            }
        }
    }

    [[nodiscard]] static bool wanted(const Want& want, wire::ItemKind kind) {
        switch (kind) {
        case wire::ItemKind::TRADE:
            return want.trades;
        case wire::ItemKind::TOP:
            return want.top;
        case wire::ItemKind::ORDER_ADDED:
        case wire::ItemKind::ORDER_CHANGED:
        case wire::ItemKind::ORDER_DELETED:
            return want.orders;
        default:
            return true;
        }
    }

    static wire::Item top_item(std::span<const wire::Level> bids,
                               std::span<const wire::Level> asks) {
        return wire::Item{.kind = wire::ItemKind::TOP,
                          .price = bids.empty() ? 0 : bids.front().price,
                          .size = bids.empty() ? 0 : bids.front().size,
                          .ask_price = asks.empty() ? 0 : asks.front().price,
                          .ask_size = asks.empty() ? 0 : asks.front().size};
    }

    void publish(std::int32_t symbol,
                 Symbol& s,
                 std::span<const core::MarketDataMessage> messages,
                 bool named) {
        const bool keep = feed->config_.retransmit_batches > 0 && !s.lost;
        if (s.fds.empty() && !keep) {
            return;
        }
        top_of(symbol, view_depth(s), bids, asks);
        const std::int64_t first = messages.front().seq;
        const std::int64_t last = messages.back().seq;
        if (keep) {
            retain(s, messages, first, last, named);
        }
        const std::size_t behind = feed->config_.conflate_bytes;
        for (const int fd : s.fds) {
            Connection& c = *connections.at(fd);
            if (c.dead) {
                continue;
            }
            Subscription& sub = c.subscriptions.at(symbol);
            if (sub.held) {
                if (c.out.unsent_bytes() > behind) {
                    hold_more(c, sub, messages);
                    continue;
                }
                items.clear();
                diff(sub.told_bids, bids, sub.depth, wire::kBid, items);
                diff(sub.told_asks, asks, sub.depth, wire::kAsk, items);
                items.insert(items.end(), sub.held_items.begin(), sub.held_items.end());
                add_items(Want{.trades = sub.trades}, messages, items);
                if (sub.top) {
                    items.push_back(top_item(bids, asks));
                }
                const std::int64_t from = sub.held_from;
                unhold(c, sub);
                bump(counters.conflated, 1);
                send_batch(c, symbol, from, last, wire::kConflated, applied_time);
                continue;
            }
            if (sub.conflate && c.out.unsent_bytes() > behind) {
                hold(c, sub, s, first);
                hold_more(c, sub, messages);
                continue;
            }
            items.clear();
            diff(s.bids, bids, sub.depth, wire::kBid, items);
            diff(s.asks, asks, sub.depth, wire::kAsk, items);
            add_items(Want{.trades = sub.trades, .top = sub.top, .orders = sub.orders}, messages,
                      items);
            send_batch(c, symbol, first, last, 0, applied_time);
        }
        s.bids.swap(bids);
        s.asks.swap(asks);
    }

    void retain(Symbol& s,
                std::span<const core::MarketDataMessage> messages,
                std::int64_t first,
                std::int64_t last,
                bool named) {
        const std::size_t n = feed->config_.retransmit_batches;
        if (s.ring.size() != n) {
            s.ring.resize(n);
        }
        Retained& r = s.ring[s.ring_written % n];
        r.first = first;
        r.last = last;
        r.time = applied_time;
        r.items.clear();
        const std::size_t depth = feed->config_.max_depth;
        diff(s.bids, bids, depth, wire::kBid, r.items);
        diff(s.asks, asks, depth, wire::kAsk, r.items);
        add_items(Want{.trades = true, .top = true, .orders = named}, messages, r.items);
        ++s.ring_written;
    }

    void hold(Connection& c, Subscription& sub, const Symbol& s, std::int64_t first) {
        sub.held = true;
        sub.held_from = first;
        const auto told = [&sub](const std::vector<wire::Level>& side) {
            return static_cast<std::ptrdiff_t>(std::min<std::size_t>(sub.depth, side.size()));
        };
        sub.told_bids.assign(s.bids.begin(), s.bids.begin() + told(s.bids));
        sub.told_asks.assign(s.asks.begin(), s.asks.begin() + told(s.asks));
        sub.held_items.clear();
        ++c.holding;
        if (!c.listed) {
            c.listed = true;
            holders.push_back(c.fd);
        }
    }

    /// Trades and statuses are never dropped; past the buffer limit the connection is dropped.
    void hold_more(Connection& c,
                   Subscription& sub,
                   std::span<const core::MarketDataMessage> messages) {
        add_items(Want{.trades = sub.trades}, messages, sub.held_items);
        if (c.out.unsent_bytes() + sub.held_items.size() * sizeof(wire::Item)
            > feed->config_.send_buffer_kb * 1024) {
            bump(counters.dropped_slow, 1);
            end(c);
        }
    }

    static void unhold(Connection& c, Subscription& sub) {
        if (!sub.held) {
            return;
        }
        sub.held = false;
        sub.told_bids.clear();
        sub.told_asks.clear();
        sub.held_items.clear();
        --c.holding;
    }

    void release_ready() {
        still_held.clear();
        for (const int fd : holders) {
            const auto found = connections.find(fd);
            if (found == connections.end()) {
                continue;
            }
            Connection& c = *found->second;
            c.listed = false;
            if (c.dead || c.holding == 0) {
                continue;
            }
            if (c.out.unsent_bytes() > feed->config_.conflate_bytes) {
                c.listed = true;
                still_held.push_back(fd);
                continue;
            }
            for (auto& [symbol, sub] : c.subscriptions) {
                if (!sub.held) {
                    continue;
                }
                top_of(symbol, sub.depth, held_bids, held_asks);
                items.clear();
                diff(sub.told_bids, held_bids, sub.depth, wire::kBid, items);
                diff(sub.told_asks, held_asks, sub.depth, wire::kAsk, items);
                items.insert(items.end(), sub.held_items.begin(), sub.held_items.end());
                if (sub.top) {
                    items.push_back(top_item(held_bids, held_asks));
                }
                const std::int64_t from = sub.held_from;
                unhold(c, sub);
                bump(counters.conflated, 1);
                send_batch(c, symbol, from, engine.sequence(symbol), wire::kConflated,
                           applied_time);
                if (c.dead) {
                    break;
                }
            }
        }
        holders.swap(still_held);
    }

    void send_batch(Connection& c,
                    std::int32_t symbol,
                    std::int64_t first,
                    std::int64_t last,
                    std::uint16_t flags,
                    std::int64_t time) {
        std::size_t at = 0;
        do {
            const std::size_t n = std::min(items.size() - at, wire::kMaxBatchItems);
            const bool more = at + n < items.size();
            const wire::Header header{
                .length = wire::batch_length(n),
                .type = static_cast<std::uint16_t>(wire::Type::BATCH),
                .flags = static_cast<std::uint16_t>((more ? wire::kMore : 0) | flags)};
            const wire::Batch head{.symbol = symbol,
                                   .count = static_cast<std::uint16_t>(n),
                                   .first_seq = first,
                                   .last_seq = last,
                                   .time = time};
            append(c, &header, sizeof(header));
            append(c, &head, sizeof(head));
            if (n > 0) {
                append(c, items.data() + at, n * sizeof(wire::Item));
            }
            bump(counters.batches, 1);
            at += n;
        } while (at < items.size() && !c.dead);
    }

    void accept_all() {
        while (true) {
            sockaddr_in from{};
            socklen_t size = sizeof(from);
            const int fd = ::accept4(listen_fd, reinterpret_cast<sockaddr*>(&from), &size,
                                     SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
                    // Out of descriptors: pause the listener, else it wakes the loop every time.
                    watch(listen_fd, 0, EPOLL_CTL_DEL);
                    accept_paused = true;
                }
                return;
            }
            const PeerKey peer = ipv4_peer(from.sin_addr.s_addr);
            // Behind a terminator, count the client once its PROXY header names it.
            const bool proxied = feed->config_.proxy_protocol;
            if (!proxied && from_peer(peer) >= feed->config_.connections_per_address) {
                bump(counters.turned_away, 1); // counted before the close the peer sees
                ::close(fd);
                continue;
            }
            if (feed->config_.max_subscribers > 0
                && connections.size() >= feed->config_.max_subscribers) {
                bump(counters.refused_full, 1);
                refuse_at_once(fd, wire::FeedResult::FULL);
                continue;
            }
            if (over_budget()) {
                bump(counters.refused_budget, 1);
                refuse_at_once(fd, wire::FeedResult::BUFFER_BUDGET);
                continue;
            }
            const int one = 1;
            ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            auto c = std::make_unique<Connection>();
            c->fd = fd;
            c->in.resize(4'096);
            c->peer = peer;
            c->awaiting_proxy = proxied;
            if (!proxied) {
                c->counted = true;
                ++by_peer[peer];
            }
            c->bare_since_ns = now;
            c->sent_ns = now;
            connections.emplace(fd, std::move(c));
            watch(fd, EPOLLIN, EPOLL_CTL_ADD);
            counters.subscribers.store(connections.size(), std::memory_order_relaxed);
        }
    }

    /// A lookup, so a turned-away peer leaves no entry.
    [[nodiscard]] std::size_t from_peer(const PeerKey& peer) const {
        const auto found = by_peer.find(peer);
        return found != by_peer.end() ? found->second : 0;
    }

    [[nodiscard]] bool over_budget() const {
        return feed->config_.buffer_budget_bytes > 0
               && buffered >= feed->config_.buffer_budget_bytes;
    }

    static void refuse_at_once(int fd, wire::FeedResult why) {
        std::array<std::byte, wire::kFrameLength<wire::SubscribeRejected>> frame{};
        wire::put(frame.data(),
                  wire::SubscribeRejected{.symbol = 0, .result = static_cast<std::int32_t>(why)});
        [[maybe_unused]] const ssize_t sent =
            ::send(fd, frame.data(), frame.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
        ::close(fd);
    }

    void read_from(Connection& c) {
        const ssize_t got = ::recv(c.fd, c.in.data() + c.in_used, c.in.size() - c.in_used, 0);
        if (got == 0 || (got < 0 && errno != EAGAIN && errno != EINTR)) {
            end(c);
            return;
        }
        if (got < 0) {
            return;
        }
        c.in_used += static_cast<std::size_t>(got);
        if (c.awaiting_proxy && !take_proxy_header(c)) {
            return;
        }
        std::size_t at = 0;
        while (!c.dead) {
            const std::span<const std::byte> rest{c.in.data() + at, c.in_used - at};
            const wire::Next next = wire::next_frame(rest);
            if (next.kind == wire::Next::Kind::MORE && next.length <= c.in.size()) {
                break;
            }
            if (next.kind != wire::Next::Kind::FRAME) {
                end(c); // nothing a subscriber sends is that long
                return;
            }
            handle(c, rest.first(next.length));
            at += next.length;
        }
        if (!c.dead && at > 0) {
            std::memmove(c.in.data(), c.in.data() + at, c.in_used - at);
            c.in_used -= at;
        }
    }

    bool take_proxy_header(Connection& c) {
        const ProxyHeader header = read_proxy_header({c.in.data(), c.in_used});
        if (header.kind == ProxyHeader::Kind::MORE && header.length <= c.in.size()) {
            return false;
        }
        if (header.kind != ProxyHeader::Kind::CLIENT && header.kind != ProxyHeader::Kind::LOCAL) {
            bump(counters.proxy_refused, 1);
            end(c);
            return false;
        }
        if (header.kind == ProxyHeader::Kind::CLIENT) {
            c.peer = header.peer;
        }
        c.awaiting_proxy = false;
        std::memmove(c.in.data(), c.in.data() + header.length, c.in_used - header.length);
        c.in_used -= header.length;
        if (from_peer(c.peer) >= feed->config_.connections_per_address) {
            bump(counters.turned_away, 1);
            end(c);
            return false;
        }
        c.counted = true;
        ++by_peer[c.peer];
        return true;
    }

    void handle(Connection& c, std::span<const std::byte> frame) {
        if (const auto sub = wire::as<wire::Subscribe>(frame)) {
            subscribe(c, *sub);
        } else if (const auto unsub = wire::as<wire::Unsubscribe>(frame)) {
            unsubscribe(c, unsub->symbol);
        } else if (const auto replay = wire::as<wire::ReplayTrades>(frame)) {
            replay_trades(c, *replay);
        } else if (const auto again = wire::as<wire::Retransmit>(frame)) {
            retransmit(c, *again);
        } else if (!wire::as<wire::Heartbeat>(frame)) {
            end(c);
        }
    }

    void subscribe(Connection& c, const wire::Subscribe& m) {
        const auto refuse = [&](std::int32_t result) {
            bump(counters.subscribes_rejected, 1);
            std::array<std::byte, wire::kFrameLength<wire::SubscribeRejected>> frame{};
            wire::put(frame.data(), wire::SubscribeRejected{.symbol = m.symbol, .result = result});
            append(c, frame.data(), frame.size());
        };
        if (m.version < wire::kOldestFeedVersion || m.version > wire::kFeedVersion) {
            refuse(static_cast<std::int32_t>(wire::GatewayResult::VERSION));
            return;
        }
        if (!c.hello_sent) {
            c.hello_sent = true;
            std::array<std::byte, wire::kFrameLength<wire::FeedHello>> hello{};
            wire::put(hello.data(), wire::FeedHello{.epoch = feed->config_.epoch,
                                                    .started = feed->config_.started});
            append(c, hello.data(), hello.size());
        }
        if (m.depth == 0 || m.depth > feed->config_.max_depth) {
            refuse(static_cast<std::int32_t>(wire::GatewayResult::FIELD));
            return;
        }
        const bool orders = m.orders != 0;
        const bool conflate = m.conflate != 0;
        const bool stats = m.stats != 0;
        if (orders && conflate) {
            refuse(
                static_cast<std::int32_t>(wire::GatewayResult::FIELD)); // orders are not summed up
            return;
        }
        if (++c.subscribes > kSubscribesPerTick) {
            refuse(static_cast<std::int32_t>(wire::GatewayResult::THROTTLED));
            return;
        }
        if (over_budget()) {
            refuse(static_cast<std::int32_t>(wire::FeedResult::BUFFER_BUDGET));
            bump(counters.refused_budget, 1);
            return;
        }
        if (!engine.follows(m.symbol)) {
            refuse(static_cast<std::int32_t>(core::CommandResultCode::INVALID_SYMBOL));
            return;
        }
        if (orders && order_items_owed >= kOrderSnapshotItemsPerTick) {
            refuse(static_cast<std::int32_t>(wire::GatewayResult::THROTTLED));
            return;
        }
        Symbol& s = symbols[m.symbol];
        if (s.lost) {
            refuse(static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING));
            return;
        }
        if (orders) {
            ++l3_subscriptions; // before the one it replaces lets go of the feed ids
        }
        const auto held = c.subscriptions.find(m.symbol);
        if (held == c.subscriptions.end()) {
            s.fds.push_back(c.fd);
            bump(counters.subscriptions, 1);
        } else {
            forget_depth(s, held->second.depth);
            unhold(c, held->second);
            if (held->second.orders) {
                drop_orders();
            }
        }
        c.subscriptions[m.symbol] = Subscription{.depth = m.depth,
                                                 .trades = m.trades != 0,
                                                 .top = m.top != 0,
                                                 .orders = orders,
                                                 .conflate = conflate,
                                                 .stats = stats};
        c.bare_since_ns = -1;
        ++s.depths[m.depth];
        if (deepest(s) != s.depth) {
            refresh(m.symbol, s);
        }
        // The book as of its last message: the next batch begins one after.
        top_of(m.symbol, m.depth, bids, asks);
        std::vector<std::byte> frame(wire::snapshot_length(bids.size() + asks.size()));
        wire::put_snapshot(frame.data(),
                           wire::BookSnapshot{.symbol = m.symbol,
                                              .seq = engine.sequence(m.symbol),
                                              .time = applied_time},
                           bids, asks);
        append(c, frame.data(), frame.size());
        bump(counters.snapshots, 1);
        if (orders) {
            // Best price first, oldest first within it: each order joined the back of its level.
            items.clear();
            for (const core::OrderAction side : {core::OrderAction::BID, core::OrderAction::ASK}) {
                const std::uint8_t on = side == core::OrderAction::BID ? wire::kBid : wire::kAsk;
                for (const core::ShownOrder& order : engine.orders(m.symbol, side)) {
                    items.push_back(wire::Item{.kind = wire::ItemKind::ORDER_ADDED,
                                               .side = on,
                                               .price = order.price,
                                               .size = order.shown,
                                               .orders = feed_id(order.order_id)});
                }
            }
            order_items_owed += items.size();
            const std::int64_t seq = engine.sequence(m.symbol);
            send_batch(c, m.symbol, seq, seq, wire::kOrderSnapshot, applied_time);
        }
        if (stats) {
            send_stats(c, m.symbol, s.stats);
            c.subscriptions.at(m.symbol).stats_told = s.stats.trades;
        }
    }

    void retransmit(Connection& c, const wire::Retransmit& m) {
        wire::RetransmitDone done{
            .symbol = m.symbol, .result = 0, .first = m.from, .last = m.from - 1};
        Symbol* s = nullptr;
        if (c.subscribes++ >= kSubscribesPerTick) { // a retransmission counts as a subscription
            done.result = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
        } else if (feed->config_.retransmit_batches == 0) {
            done.result = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
        } else if (!engine.follows(m.symbol)) {
            done.result = static_cast<std::int32_t>(core::CommandResultCode::INVALID_SYMBOL);
        } else {
            s = &symbols[m.symbol];
            if (s->lost) {
                done.result = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
                s = nullptr;
            }
        }
        if (s != nullptr) {
            send_retained(c, m, *s, done);
        }
        std::array<std::byte, wire::kFrameLength<wire::RetransmitDone>> frame{};
        wire::put(frame.data(), done);
        append(c, frame.data(), frame.size());
        bump(counters.retransmits, 1);
    }

    void send_retained(Connection& c,
                       const wire::Retransmit& m,
                       const Symbol& s,
                       wire::RetransmitDone& done) {
        const std::size_t n = s.ring.size();
        const std::uint64_t written = s.ring_written;
        const std::uint64_t kept = std::min<std::uint64_t>(written, n);
        if (kept == 0) {
            const std::int64_t next = engine.sequence(m.symbol) + 1;
            if (m.from < next) {
                done.result = static_cast<std::int32_t>(wire::FeedResult::TOO_OLD);
                done.first = next;
                done.last = next - 1;
            }
            return;
        }
        const Retained& oldest = s.ring[(written - kept) % n];
        const Retained& latest = s.ring[(written - 1) % n];
        if (m.from < oldest.first) {
            done.result = static_cast<std::int32_t>(wire::FeedResult::TOO_OLD);
            done.first = oldest.first;
            done.last = oldest.first - 1;
            return;
        }
        if (m.from > latest.last) {
            return;
        }
        const std::int64_t to = m.to <= 0 || m.to > latest.last ? latest.last : m.to;
        Want want{.trades = true, .top = true, .orders = true};
        if (const auto sub = c.subscriptions.find(m.symbol); sub != c.subscriptions.end()) {
            want = Want{
                .trades = sub->second.trades, .top = sub->second.top, .orders = sub->second.orders};
        }
        std::uint64_t lo = written - kept;
        std::uint64_t hi = written;
        while (lo < hi) {
            const std::uint64_t mid = lo + (hi - lo) / 2;
            if (s.ring[mid % n].last < m.from) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        bool any = false;
        for (std::uint64_t k = lo; k < written && !c.dead; ++k) {
            const Retained& r = s.ring[k % n];
            if (r.first > to) {
                break;
            }
            items.clear();
            for (const wire::Item& item : r.items) {
                if (wanted(want, item.kind)) {
                    items.push_back(item);
                }
            }
            send_batch(c, m.symbol, r.first, r.last, wire::kRetransmitted, r.time);
            if (!any) {
                any = true;
                done.first = r.first;
            }
            done.last = r.last;
        }
    }

    void replay_trades(Connection& c, const wire::ReplayTrades& m) {
        wire::ReplayDone done{.symbol = m.symbol, .result = 0, .first = m.from, .next = m.from};
        // Capped by the buffer's room, past which the subscriber would be dropped as slow.
        const std::size_t limit = feed->config_.send_buffer_kb * 1024;
        const std::size_t taken = c.out.unsent_bytes() + kReplayMargin;
        const std::size_t room = limit > taken ? limit - taken : 0;
        const std::size_t most = std::min(room / sizeof(wire::TradeRecord), kMostReplayTrades);
        if (c.subscribes++ >= kSubscribesPerTick) { // a replay counts as a subscription
            done.result = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
        } else if (feed->config_.trades == nullptr) {
            done.result = static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING);
        } else if (!engine.follows(m.symbol)) {
            done.result = static_cast<std::int32_t>(core::CommandResultCode::INVALID_SYMBOL);
        } else if (most == 0) {
            done.result = static_cast<std::int32_t>(wire::GatewayResult::THROTTLED);
        } else {
            // Sending nothing tells the subscriber nothing from `from` is held.
            const TradeHistory::Replay replay = feed->config_.trades->from(m.symbol, m.from, most);
            const std::span<const wire::TradeRecord> trades{replay.trades};
            std::vector<std::byte> frame;
            for (std::size_t at = 0; at < trades.size(); at += wire::kMaxReplayTrades) {
                const auto part =
                    trades.subspan(at, std::min(wire::kMaxReplayTrades, trades.size() - at));
                frame.resize(wire::trade_replay_length(part.size()));
                wire::put_trade_replay(frame.data(), m.symbol, part);
                append(c, frame.data(), frame.size());
            }
            done.first = replay.first;
            done.next = replay.next;
        }
        std::array<std::byte, wire::kFrameLength<wire::ReplayDone>> end{};
        wire::put(end.data(), done);
        append(c, end.data(), end.size());
        bump(counters.replays, 1);
    }

    void unsubscribe(Connection& c, std::int32_t symbol) {
        const auto held = c.subscriptions.find(symbol);
        if (held == c.subscriptions.end()) {
            return;
        }
        const std::uint16_t depth = held->second.depth;
        unhold(c, held->second);
        if (held->second.orders) {
            drop_orders();
        }
        c.subscriptions.erase(held);
        if (c.subscriptions.empty()) {
            c.bare_since_ns = now;
        }
        counters.subscriptions.fetch_sub(1, std::memory_order_relaxed);
        if (const auto found = symbols.find(symbol); found != symbols.end()) {
            Symbol& s = found->second;
            std::erase(s.fds, c.fd);
            forget_depth(s, depth);
            if (deepest(s) != s.depth) {
                refresh(symbol, s);
            }
        }
    }

    static std::uint16_t deepest(const Symbol& s) {
        return s.depths.empty() ? std::uint16_t{0} : s.depths.rbegin()->first;
    }

    static void forget_depth(Symbol& s, std::uint16_t depth) {
        const auto found = s.depths.find(depth);
        if (found != s.depths.end() && --found->second == 0) {
            s.depths.erase(found);
        }
    }

    void refresh(std::int32_t symbol, Symbol& s) {
        s.depth = deepest(s);
        if (const std::uint16_t depth = view_depth(s); depth > 0) {
            top_of(symbol, depth, s.bids, s.asks);
        }
    }

    void prime(std::int32_t symbol) {
        if (feed->config_.retransmit_batches == 0) {
            return;
        }
        Symbol& s = symbols[symbol];
        top_of(symbol, view_depth(s), s.bids, s.asks);
    }

    void append(Connection& c, const void* bytes, std::size_t n) {
        if (c.dead) {
            return;
        }
        c.out.append(bytes, n);
        buffered += n;
        if (c.out.unsent_bytes() > feed->config_.send_buffer_kb * 1024) {
            bump(counters.dropped_slow, 1);
            end(c);
            return;
        }
        mark(c);
    }

    void mark(Connection& c) {
        if (!c.dirty) {
            c.dirty = true;
            dirty.push_back(c.fd);
        }
    }

    void flush_dirty() {
        for (const int fd : dirty) {
            const auto found = connections.find(fd);
            if (found == connections.end() || found->second->dead) {
                continue;
            }
            Connection& c = *found->second;
            c.dirty = false;
            while (!c.out.empty()) {
                const std::span<const std::byte> unsent = c.out.unsent();
                const ssize_t sent =
                    ::send(c.fd, unsent.data(), unsent.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
                if (sent < 0) {
                    if (errno == EINTR) {
                        continue;
                    }
                    if (errno != EAGAIN) {
                        end(c);
                    }
                    break;
                }
                c.out.sent(static_cast<std::size_t>(sent));
                buffered -= static_cast<std::size_t>(sent);
                bump(counters.bytes, static_cast<std::uint64_t>(sent));
                c.sent_ns = now;
            }
            if (c.dead) {
                continue;
            }
            if (c.out.empty()) {
                if (c.writing) {
                    watch(c.fd, EPOLLIN, EPOLL_CTL_MOD);
                    c.writing = false;
                }
            } else if (!c.writing) {
                watch(c.fd, EPOLLIN | EPOLLOUT, EPOLL_CTL_MOD);
                c.writing = true;
            }
        }
        dirty.clear();
        counters.buffered.store(buffered, std::memory_order_relaxed);
    }

    void timers() {
        if (accept_paused && listen_fd >= 0) {
            watch(listen_fd, EPOLLIN, EPOLL_CTL_ADD);
            accept_paused = false;
        }
        order_items_owed -= std::min(order_items_owed, kOrderSnapshotItemsPerTick);
        const std::int64_t bare_for = feed->config_.subscribe_timeout_ms * kMs;
        const std::int64_t every = feed->config_.heartbeat_ms * kMs;
        for (auto& [fd, c] : connections) {
            c->subscribes = 0;
            if (!c->dead && c->bare_since_ns >= 0 && now - c->bare_since_ns >= bare_for) {
                end(*c);
                continue;
            }
            if (!c->dead && every > 0 && now - c->sent_ns >= every) {
                std::array<std::byte, wire::kFrameLength<wire::Heartbeat>> frame{};
                wire::put(frame.data(), wire::Heartbeat{});
                append(*c, frame.data(), frame.size());
                c->sent_ns = now;
            }
        }
        const std::int64_t stats_every = feed->config_.stats_ms * kMs;
        if (stats_every > 0 && now >= next_stats_ns) {
            next_stats_ns = now + stats_every;
            for (auto& [symbol, s] : symbols) {
                if (s.stats.trades == 0) {
                    continue;
                }
                for (const int fd : s.fds) {
                    Connection& c = *connections.at(fd);
                    Subscription& sub = c.subscriptions.at(symbol);
                    if (!c.dead && sub.stats && sub.stats_told != s.stats.trades) {
                        send_stats(c, symbol, s.stats);
                        sub.stats_told = s.stats.trades;
                    }
                }
            }
        }
        flush_dirty();
    }

    void end(Connection& c) {
        if (c.dead) {
            return;
        }
        c.dead = true;
        graves.push_back(c.fd);
        if (c.counted) {
            c.counted = false;
            if (const auto found = by_peer.find(c.peer); found != by_peer.end()) {
                if (--found->second == 0) {
                    by_peer.erase(found);
                }
            }
        }
    }

    void bury() {
        for (const int fd : graves) {
            const auto found = connections.find(fd);
            if (found == connections.end()) {
                continue;
            }
            Connection& c = *found->second;
            buffered -= c.out.unsent_bytes();
            for (const auto& [symbol, sub] : c.subscriptions) {
                counters.subscriptions.fetch_sub(1, std::memory_order_relaxed);
                if (sub.orders) {
                    drop_orders();
                }
                if (const auto s = symbols.find(symbol); s != symbols.end()) {
                    std::erase(s->second.fds, fd);
                    forget_depth(s->second, sub.depth);
                    if (deepest(s->second) != s->second.depth) {
                        refresh(symbol, s->second);
                    }
                }
            }
            c.subscriptions.clear();
            ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
            ::close(fd);
            connections.erase(found);
        }
        if (!graves.empty()) {
            counters.subscribers.store(connections.size(), std::memory_order_relaxed);
            counters.buffered.store(buffered, std::memory_order_relaxed);
        }
        graves.clear();
    }

    Feed* feed;
    Queue* queue;
    std::vector<core::MarketDataMessage> said;
    std::int64_t applied_time = 0;
    core::MarketDataEngine engine;
    core::MatcherEventPool pool{1'024};
    core::L2MarketData l2{0};
    std::vector<wire::Level> bids;
    std::vector<wire::Level> asks;
    std::vector<wire::Item> items;
    std::vector<wire::Level> held_bids;
    std::vector<wire::Level> held_asks;
    std::vector<int> holders;
    std::vector<int> still_held;
    std::unordered_map<std::int64_t, std::int64_t> feed_ids;
    std::int64_t next_feed_id = 1;
    std::size_t l3_subscriptions = 0;
    std::size_t order_items_owed = 0;
    std::size_t buffered = 0;
    std::int64_t next_stats_ns = 0;
    int epoll_fd = -1;
    int listen_fd = -1;
    std::int64_t now = now_ns();
    std::unordered_map<int, std::unique_ptr<Connection>> connections;
    std::unordered_map<std::int32_t, Symbol> symbols;
    std::unordered_map<PeerKey, std::size_t, PeerKeyHash> by_peer;
    bool accept_paused = false;
    std::vector<int> dirty;
    std::vector<int> graves;
    Counters counters;
};

Feed::Feed(FeedConfig config)
    : config_{std::move(config)}, queue_{std::make_unique<Queue>(config_.queue_bytes)} {
    loop_ = std::make_unique<Loop>(*this, *queue_);
}

Feed::~Feed() {
    stop();
}

void Feed::follow(const std::vector<const core::OrderBook*>& books) {
    for (const core::OrderBook* book : books) {
        seed(loop_->engine, *book);
        loop_->prime(book->symbol_spec().symbol_id);
    }
}

void Feed::on_result(const core::OrderCommand& cmd, const core::EventPoolView& events) {
    if (!feeds(cmd)) {
        return;
    }
    std::vector<MatcherTradeEvent>& chain = queue_->scratch;
    chain.clear();
    for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent; ref = events[ref].next) {
        chain.push_back(events[ref]);
    }
    const std::size_t most = queue_->most_events();
    if (chain.size() <= most) {
        static_cast<void>(queue_->push(cmd, chain));
        return;
    }
    // An auction-ending tick also trades: a fill must not be cut from its taker, so no split.
    const bool trades = std::ranges::any_of(
        chain, [](const MatcherTradeEvent& event) { return core::ends_stretch(event.event_type); });
    if (removes_only(cmd.command) && !trades) {
        bump(queue_->chains_split, 1);
        for (std::size_t at = 0; at < chain.size(); at += most) {
            const std::span<const MatcherTradeEvent> part =
                std::span<const MatcherTradeEvent>{chain}.subspan(
                    at, std::min(most, chain.size() - at));
            if (!queue_->push(cmd, part)) {
                return;
            }
        }
        return;
    }
    // Rather than let the feed's book go silently wrong, stop serving the symbol.
    bump(queue_->chains_lost, 1);
    static_cast<void>(queue_->push(cmd, {}, true));
}

void Feed::add_symbol(const core::CoreSymbolSpecification& spec) {
    // Through the queue: only the feed thread touches the engine, and it sees the symbol first.
    static_cast<void>(queue_->push_symbol(spec));
}

bool Feed::start(std::string& error) {
    if (thread_.joinable()) {
        error = "the feed runs already";
        return false;
    }
    if (!loop_->listen(error)) {
        return false;
    }
    running_.store(true);
    thread_ = std::thread{[this] { loop_->run(); }};
    return true;
}

void Feed::stop() {
    if (!thread_.joinable()) {
        queue_->closed.store(true);
        return;
    }
    running_.store(false);
    thread_.join();
    queue_->closed.store(true);
}

FeedCounters Feed::counters() const noexcept {
    const Loop::Counters& c = loop_->counters;
    const auto get = [](const std::atomic<std::uint64_t>& value) {
        return value.load(std::memory_order_relaxed);
    };
    return FeedCounters{.subscribers = get(c.subscribers),
                        .subscriptions = get(c.subscriptions),
                        .commands = get(c.commands),
                        .messages = get(c.messages),
                        .batches = get(c.batches),
                        .snapshots = get(c.snapshots),
                        .bytes = get(c.bytes),
                        .subscribes_rejected = get(c.subscribes_rejected),
                        .dropped_slow = get(c.dropped_slow),
                        .turned_away = get(c.turned_away),
                        .proxy_refused = get(c.proxy_refused),
                        .queue_waits = queue_->waits.load(std::memory_order_relaxed),
                        .chains_split = queue_->chains_split.load(std::memory_order_relaxed),
                        .chains_lost = queue_->chains_lost.load(std::memory_order_relaxed),
                        .replays = get(c.replays),
                        .refused_full = get(c.refused_full),
                        .refused_budget = get(c.refused_budget),
                        .buffered_bytes = get(c.buffered),
                        .retransmits = get(c.retransmits),
                        .conflated = get(c.conflated),
                        .statistics = get(c.statistics)};
}

std::string Feed::metrics_text() const {
    const FeedCounters c = counters();
    std::string text;
    const auto add = [&text](std::string_view name, std::string_view type, std::uint64_t value) {
        text += "# TYPE oeme_feed_";
        text += name;
        text += ' ';
        text += type;
        text += "\noeme_feed_";
        text += name;
        text += ' ';
        text += std::to_string(value);
        text += '\n';
    };
    add("subscribers", "gauge", c.subscribers);
    add("subscriptions", "gauge", c.subscriptions);
    add("commands_total", "counter", c.commands);
    add("engine_messages_total", "counter", c.messages);
    add("batches_total", "counter", c.batches);
    add("snapshots_total", "counter", c.snapshots);
    add("replays_total", "counter", c.replays);
    add("bytes_total", "counter", c.bytes);
    add("subscribes_rejected_total", "counter", c.subscribes_rejected);
    add("dropped_slow_total", "counter", c.dropped_slow);
    add("connections_turned_away_total", "counter", c.turned_away);
    add("connections_proxy_refused_total", "counter", c.proxy_refused);
    add("queue_waits_total", "counter", c.queue_waits);
    add("chains_split_total", "counter", c.chains_split);
    add("chains_lost_total", "counter", c.chains_lost);
    add("connections_refused_full_total", "counter", c.refused_full);
    add("connections_refused_budget_total", "counter", c.refused_budget);
    add("buffered_bytes", "gauge", c.buffered_bytes);
    add("retransmits_total", "counter", c.retransmits);
    add("conflated_batches_total", "counter", c.conflated);
    add("statistics_total", "counter", c.statistics);
    return text;
}

} // namespace oeme::gateway
