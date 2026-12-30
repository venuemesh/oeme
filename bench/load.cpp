// SPDX-License-Identifier: Apache-2.0

// Latency runs from a command's planned send to its ACK; a dropped session resends unanswered
// commands under their original numbers, so none runs twice.

#include "load.hpp"

#include "scenario.hpp"
#include "workload.hpp"

#include "oeme/client/client.hpp"
#include "oeme/config/config_file.hpp"
#include "oeme/config/reference.hpp"
#include "oeme/core/common/latency_histogram.hpp"
#include "oeme/gateway/sessions.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace oeme::bench::load {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using oeme::core::OrderAction;
using oeme::core::OrderCommand;
using oeme::core::OrderCommandType;
namespace wire = oeme::wire;
namespace core = oeme::core;

int usage() {
    std::cerr << "usage: oeme-load prepare --scenario FILE [--set ...] --folder DIR "
                 "[--node-dir PATH] "
                 "[--gateway-port N]\n"
                 "       oeme-load run --scenario FILE [--set ...] --gateway HOST:PORT "
                 "--sessions FILE "
                 "[--warmup-s N] [--json FILE] [--reconnect-s N]\n";
    return 2;
}

template <class T>
bool number(std::string_view text, T& out) {
    const auto [end, failed] = std::from_chars(text.data(), text.data() + text.size(), out);
    return failed == std::errc{} && end == text.data() + text.size();
}

bool read_args(int argc, char** argv, LoadArgs& args) {
    args.mode = argv[1];
    for (int i = 2; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        const bool has_value = i + 1 < argc;
        const std::string_view value = has_value ? argv[i + 1] : "";
        if (arg == "--folder" && has_value) {
            args.folder = value;
        } else if (arg == "--node-dir" && has_value) {
            args.node_dir = value;
        } else if (arg == "--gateway-port" && has_value) {
            if (!number(value, args.gateway_port)) {
                return false;
            }
        } else if (arg == "--gateway" && has_value) {
            args.more.clear();
            std::string_view rest = value;
            bool first = true;
            while (!rest.empty() || first) {
                const std::size_t comma = rest.find(',');
                const std::string_view one = rest.substr(0, comma);
                rest =
                    comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
                const std::size_t colon = one.rfind(':');
                std::uint16_t port = 0;
                if (colon == std::string_view::npos || colon == 0
                    || !number(one.substr(colon + 1), port)) {
                    return false;
                }
                if (first) {
                    args.host = one.substr(0, colon);
                    args.port = port;
                } else {
                    args.more.emplace_back(std::string{one.substr(0, colon)}, port);
                }
                first = false;
            }
        } else if (arg == "--reconnect-s" && has_value) {
            if (!number(value, args.reconnect_s) || args.reconnect_s < 0) {
                return false;
            }
        } else if (arg == "--sessions" && has_value) {
            args.sessions = value;
        } else if (arg == "--warmup-s" && has_value) {
            if (!number(value, args.warmup_s) || args.warmup_s < 0) {
                return false;
            }
        } else if (arg == "--json" && has_value) {
            args.json = value;
        } else {
            args.bench.emplace_back(arg);
            continue;
        }
        ++i;
    }
    return true;
}

std::string hex(const wire::Key& key) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (const std::uint8_t b : key) {
        out += kDigits[b >> 4];
        out += kDigits[b & 15];
    }
    return out;
}

bool read_client_keys(const std::string& path,
                      std::unordered_map<std::uint32_t, wire::Key>& keys,
                      std::string& error) {
    std::ifstream in{path};
    if (!in) {
        error = path + ": cannot be read";
        return false;
    }
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty() || line[0] == '#') {
            continue;
        }
        std::istringstream words{line};
        std::uint32_t id = 0;
        std::string text;
        wire::Key key{};
        bool ok = static_cast<bool>(words >> id >> text) && text.size() == key.size() * 2;
        for (std::size_t i = 0; ok && i < key.size(); ++i) {
            unsigned value = 0;
            const char* first = text.data() + 2 * i;
            const auto [end, failed] = std::from_chars(first, first + 2, value, 16);
            ok = failed == std::errc{} && end == first + 2;
            key[i] = static_cast<std::uint8_t>(value);
        }
        if (!ok) {
            error = path + ": not `id key`: " + line;
            return false;
        }
        keys[id] = key;
    }
    return true;
}

std::string reference_of(const Options& options, const WorkloadConfig& workload) {
    std::map<std::int32_t, std::int64_t> shard;
    if (options.balance) {
        for (const OrderCommand& move :
             oeme::bench::shard_moves(workload, options.node.pipeline.matching_shards)) {
            shard[move.symbol] = move.size;
        }
    }
    std::ostringstream out;
    out << "# oeme-load prepare: " << options.scenario_name << "'s workload\n";
    for (const core::CoreSymbolSpecification& spec : oeme::bench::symbols_of(workload)) {
        out << "\n[[symbol]]\nid = " << spec.symbol_id << "\ntype = \"" << core::name(spec.type)
            << "\"\nbase_currency = " << spec.base_currency
            << "\nquote_currency = " << spec.quote_currency
            << "\nbase_scale = " << spec.base_scale_k << "\nquote_scale = " << spec.quote_scale_k
            << "\ntaker_fee = " << spec.taker_fee << "\nmaker_fee = " << spec.maker_fee << '\n';
        if (spec.margin_buy != 0 || spec.margin_sell != 0) {
            out << "margin_buy = " << spec.margin_buy << "\nmargin_sell = " << spec.margin_sell
                << '\n';
        }
        if (const auto found = shard.find(spec.symbol_id); found != shard.end()) {
            out << "shard = " << found->second << '\n';
        }
    }
    out << "\n[[account]]\nuid = " << workload.first_uid << "\ncount = " << workload.users << '\n';
    for (const OrderCommand& cmd : oeme::bench::accounts(workload)) {
        if (cmd.command == OrderCommandType::BALANCE_ADJUSTMENT && cmd.uid == workload.first_uid) {
            out << "\n[[deposit]]\nuid = " << workload.first_uid << "\ncount = " << workload.users
                << "\ncurrency = " << cmd.symbol << "\namount = " << cmd.price << '\n';
        }
    }
    return out.str();
}

int prepare(Options options, const LoadArgs& args) {
    if (args.folder.empty()) {
        return usage();
    }
    WorkloadConfig workload = oeme::bench::workload_of(options);
    // Fewer accounts carry the same orders here, and the model assumes every order is placed.
    workload.funding_scale *= 1'000;
    const std::filesystem::path folder{args.folder};
    const std::filesystem::path there{args.node_dir.empty() ? args.folder : args.node_dir};
    std::error_code error;
    std::filesystem::create_directories(folder, error);
    if (error) {
        std::cerr << folder.string() << ": " << error.message() << '\n';
        return 1;
    }

    const std::string reference = reference_of(options, workload);
    std::ofstream{folder / "reference.toml"} << reference;
    if (const auto loaded = oeme::config::parse_reference(reference, "reference.toml");
        !loaded.ok()) {
        for (const std::string& e : loaded.errors) {
            std::cerr << e << '\n';
        }
        return 1;
    }

    // The node's file holds each key's hash; the clients' keys go beside it, for `run`.
    const std::filesystem::path sessions = folder / "sessions";
    const std::filesystem::path client_keys = folder / "sessions.keys";
    {
        for (const std::filesystem::path& path : {sessions, client_keys}) {
            std::ofstream{path}.close();
            std::filesystem::permissions(path, std::filesystem::perms::owner_read
                                                   | std::filesystem::perms::owner_write);
        }
        std::ofstream out{sessions};
        std::ofstream keys_out{client_keys};
        out << "# id account key rate burst cancel_on_disconnect\n";
        keys_out << "# id key: the clients' keys of " << sessions.filename().string() << '\n';
        std::random_device device;
        for (std::int64_t i = 0; i < workload.users; ++i) {
            wire::Key key{};
            for (std::uint8_t& b : key) {
                b = static_cast<std::uint8_t>(device());
            }
            out << i + 1 << ' ' << workload.first_uid + i << ' '
                << oeme::gateway::stored_key_text(wire::stored_key(key)) << " 0 0 no\n";
            keys_out << i + 1 << ' ' << hex(key) << '\n';
        }
    }

    oeme::config::NodeConfig node = options.node;
    node.core = oeme::bench::core_config_for(workload, node.core);
    node.gateway_address = "0.0.0.0";
    node.gateway_port = args.gateway_port;
    node.gateway_sessions = (there / "sessions").string();
    node.reference = (there / "reference.toml").string();
    std::ofstream{folder / "node.toml"} << "# oeme-load prepare: the node for "
                                        << options.scenario_name << "\n"
                                        << oeme::config::print_config(node);
    // It holds core.order_id_hash_key: readable by its owner only, as the node requires.
    std::filesystem::permissions(folder / "node.toml",
                                 std::filesystem::perms::owner_read
                                     | std::filesystem::perms::owner_write,
                                 std::filesystem::perm_options::replace);
    const oeme::config::LoadedConfig check = oeme::config::load_config(folder / "node.toml");
    for (const std::string& e : check.errors) {
        std::cerr << "node.toml: " << e << '\n';
    }
    std::cout << "prepared " << folder.string() << ": " << workload.symbol_count << " symbols, "
              << workload.users << " accounts and sessions; run the node: oeme-node "
              << (there / "node.toml").string() << '\n';
    return check.ok() ? 0 : 1;
}

struct Planned {
    std::uint32_t link = 0;
    std::uint8_t kind = 0;
    std::uint8_t length = 0;
    std::array<std::byte, wire::kMaxOrderEntryFrame> frame{};
};

constexpr std::size_t kChunk = 4'096;
constexpr std::size_t kRing = 4'096; ///< a session's commands in flight at most

class Chunks {
public:
    void push(std::vector<Planned> chunk) {
        std::unique_lock lock{mutex_};
        room_.wait(lock, [&] { return chunks_.size() < 32 || stop_; });
        chunks_.push_back(std::move(chunk));
        ready_.notify_one();
    }
    std::vector<Planned> pop() {
        std::unique_lock lock{mutex_};
        ready_.wait(lock, [&] { return !chunks_.empty() || stop_; });
        if (chunks_.empty()) {
            return {};
        }
        std::vector<Planned> out = std::move(chunks_.front());
        chunks_.pop_front();
        room_.notify_one();
        return out;
    }
    void stop() {
        const std::lock_guard lock{mutex_};
        stop_ = true;
        room_.notify_all();
        ready_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable room_;
    std::condition_variable ready_;
    std::deque<std::vector<Planned>> chunks_;
    bool stop_ = false;
};

// The sender writes to the socket; the receiver reads it and, on a drop, reconnects and resends.
struct Link {
    std::unique_ptr<oeme::client::Session> session;
    int fd = -1;
    std::uint32_t id = 0;
    wire::Key key{};
    // The sender's.
    std::uint64_t base = 0;
    std::uint64_t sent = 0;
    std::vector<std::byte> out;
    Clock::time_point last_sent{};
    // Shared, indexed by client_seq in the ring.
    std::unique_ptr<std::atomic<std::int64_t>[]> planned{new std::atomic<std::int64_t>[kRing]};
    std::unique_ptr<std::atomic<std::uint8_t>[]> kind{new std::atomic<std::uint8_t>[kRing]};
    std::unique_ptr<std::array<std::byte, wire::kMaxOrderEntryFrame>[]> frame{
        new std::array<std::byte, wire::kMaxOrderEntryFrame>[kRing]};
    std::unique_ptr<std::uint8_t[]> length{new std::uint8_t[kRing]};
    std::atomic<std::uint64_t> acked{0};
    std::atomic<bool> closed{false}; ///< set by the receiver: no connection now
    std::atomic<bool> dead{false};
    // Guards the socket and `flushed`, the last command handed to it.
    std::mutex write;
    std::uint64_t flushed = 0;
    // The receiver's.
    Clock::time_point dropped_at{};
    Clock::time_point next_try{};
    std::chrono::milliseconds backoff{10};
    bool answered_since = true;
    std::size_t gateway = 0;
};

std::int64_t ns(Clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

struct Received {
    oeme::core::LatencyHistogram latency;
    std::map<std::pair<std::uint8_t, std::int32_t>, std::uint64_t> answers;
    std::uint64_t acks = 0;
    std::uint64_t fills = 0;
    std::uint64_t done = 0;
    std::uint64_t disconnects = 0;
    std::uint64_t reconnects = 0;
    std::uint64_t resent = 0;
    std::uint64_t duplicates = 0;
    std::uint64_t stray = 0;
    std::uint64_t skipped = 0;
    std::uint64_t given_up = 0;
    std::uint64_t not_serving = 0;
    std::int64_t outage_ns = 0;
};

template <class M>
Planned planned(std::uint32_t link, OrderCommandType type, const M& message) {
    static_assert(wire::kFrameLength<M> <= sizeof(Planned::frame));
    Planned p{.link = link,
              .kind = static_cast<std::uint8_t>(core::to_code(type)),
              .length = 0,
              .frame = {}};
    p.length = static_cast<std::uint8_t>(wire::put(p.frame.data(), message));
    return p;
}

std::optional<Planned> encode(const OrderCommand& cmd,
                              const std::unordered_map<std::int64_t, std::uint32_t>& links,
                              const std::vector<Link>& all) {
    const auto found = links.find(cmd.uid);
    if (found == links.end()) {
        return std::nullopt;
    }
    const std::uint32_t link = found->second;
    const std::int64_t order_id = wire::order_id_of(all[link].id, cmd.order_id);
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        return planned(
            link, cmd.command,
            wire::NewOrder{.cl_ord_id = cmd.order_id,
                           .symbol = cmd.symbol,
                           .side = cmd.action == OrderAction::BID ? wire::kBid : wire::kAsk,
                           .type = static_cast<std::uint8_t>(core::to_code(cmd.order_type)),
                           .post_only = static_cast<std::uint8_t>(cmd.post_only ? 1 : 0),
                           .stp = static_cast<std::uint8_t>(core::to_code(cmd.stp)),
                           .price = cmd.price,
                           .size = cmd.size,
                           .reserve_price = cmd.reserve_bid_price});
    case OrderCommandType::CANCEL_ORDER:
        return planned(link, cmd.command, wire::Cancel{.order_id = order_id, .symbol = cmd.symbol});
    case OrderCommandType::MOVE_ORDER:
        return planned(link, cmd.command,
                       wire::Move{.order_id = order_id, .symbol = cmd.symbol, .price = cmd.price});
    case OrderCommandType::REDUCE_ORDER:
        return planned(link, cmd.command,
                       wire::Reduce{.order_id = order_id, .symbol = cmd.symbol, .size = cmd.size});
    default:
        return std::nullopt;
    }
}

bool send_all(int fd, std::span<const std::byte> bytes) {
    std::size_t at = 0;
    while (at < bytes.size()) {
        const ssize_t n = ::send(fd, bytes.data() + at, bytes.size() - at, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        at += static_cast<std::size_t>(n);
    }
    return true;
}

std::vector<std::pair<std::string, std::uint16_t>> gateways_of(const LoadArgs& args) {
    std::vector<std::pair<std::string, std::uint16_t>> out{{args.host, args.port}};
    out.insert(out.end(), args.more.begin(), args.more.end());
    return out;
}

// The resend runs under the session's write lock, so the sender adds nothing meanwhile.
bool reconnect(Link& link,
               const std::vector<std::pair<std::string, std::uint16_t>>& gateways,
               Received& got) {
    const auto& [host, port] = gateways[link.gateway++ % gateways.size()];
    std::string error;
    auto connection = oeme::client::Connection::open(host, port, error);
    if (connection == nullptr) {
        return false;
    }
    const std::uint64_t last_seen = link.session->last_seen();
    auto session =
        std::make_unique<oeme::client::Session>(std::move(connection), link.id, link.key);
    const oeme::client::LoginOutcome login = session->login(2s, last_seen);
    if (!login.accepted) {
        return false;
    }
    const std::lock_guard lock{link.write};
    std::vector<std::byte> again;
    const std::uint64_t acked = link.acked.load(std::memory_order_acquire);
    for (std::uint64_t k = acked + 1; k <= link.flushed; ++k) {
        const std::size_t slot = k & (kRing - 1);
        again.insert(again.end(), link.frame[slot].begin(),
                     link.frame[slot].begin() + link.length[slot]);
    }
    if (!send_all(session->connection().fd(), again)) {
        return false;
    }
    got.resent += link.flushed - acked;
    link.session = std::move(session);
    link.fd = link.session->connection().fd();
    link.closed.store(false, std::memory_order_release);
    return true;
}

void receive(std::vector<Link>& links,
             const LoadArgs& args,
             const std::atomic<bool>& running,
             Clock::time_point start,
             std::int64_t measure_from,
             Received& got) {
    const auto gateways = gateways_of(args);
    const int poller = ::epoll_create1(EPOLL_CLOEXEC);
    for (std::uint32_t i = 0; i < links.size(); ++i) {
        epoll_event event{.events = EPOLLIN, .data = {.u32 = i}};
        ::epoll_ctl(poller, EPOLL_CTL_ADD, links[i].fd, &event);
    }
    std::array<epoll_event, 256> ready{};
    std::int64_t last_answer = 0;
    oeme::core::LatencyHistogram minute_latency;
    std::uint64_t minute_acks = 0;
    std::uint64_t minute = 1;
    std::uint64_t reconnecting = 0;
    while (running.load(std::memory_order_relaxed)) {
        const int n = ::epoll_wait(poller, ready.data(), static_cast<int>(ready.size()), 20);
        for (int r = 0; r < n; ++r) {
            Link& link = links[ready[static_cast<std::size_t>(r)].data.u32];
            while (const auto frame = link.session->next(0ms)) {
                if (const auto ack = wire::as<wire::Ack>(*frame)) {
                    const std::uint64_t k = ack->client_seq - link.base;
                    const std::uint64_t acked = link.acked.load(std::memory_order_relaxed);
                    if (ack->client_seq <= link.base || k > acked + kRing) {
                        ++got.stray;
                        continue;
                    }
                    if (k <= acked) {
                        // Replayed after a login, or the answer to a resent command.
                        ++got.duplicates;
                        continue;
                    }
                    if (ack->result == core::to_code(wire::GatewayResult::NOT_SERVING)) {
                        // It never reached a core: resend it and all after it elsewhere.
                        ++got.not_serving;
                        // Not closed: the sender may still write to it, and a closed fd is reused.
                        // The reconnect closes it under link.write.
                        ::shutdown(link.fd, SHUT_RDWR);
                        break;
                    }
                    got.skipped += k - acked - 1;
                    const std::size_t slot = k & (kRing - 1);
                    const std::int64_t planned = link.planned[slot].load(std::memory_order_acquire);
                    const std::uint8_t kind = link.kind[slot].load(std::memory_order_relaxed);
                    const std::int64_t now = ns(Clock::now());
                    if (planned >= measure_from) {
                        got.latency.record(now - planned);
                        minute_latency.record(now - planned);
                        if (last_answer >= measure_from) {
                            got.outage_ns = std::max(got.outage_ns, now - last_answer);
                        }
                    }
                    last_answer = now;
                    link.answered_since = true;
                    link.backoff = 10ms;
                    ++got.answers[{kind, ack->result}];
                    ++got.acks;
                    ++minute_acks;
                    link.acked.store(k, std::memory_order_release);
                } else if (wire::as<wire::Fill>(*frame)) {
                    ++got.fills;
                } else if (wire::as<wire::OrderDone>(*frame)) {
                    ++got.done;
                }
            }
            if ((link.session->connection().closed() || link.session->connection().malformed())
                && !link.closed.exchange(true)) {
                ++got.disconnects;
                ::epoll_ctl(poller, EPOLL_CTL_DEL, link.fd, nullptr);
                // Back off, or a gateway that logs in but no longer serves is retried in a spin.
                const Clock::time_point now = Clock::now();
                if (link.answered_since) {
                    link.dropped_at = now;
                    link.answered_since = false;
                }
                link.next_try = now + link.backoff;
                link.backoff = std::min<std::chrono::milliseconds>(2 * link.backoff, 1s);
            }
        }
        const Clock::time_point now = Clock::now();
        reconnecting = 0;
        for (std::uint32_t i = 0; i < links.size(); ++i) {
            Link& link = links[i];
            if (!link.closed.load(std::memory_order_acquire) || link.dead.load()) {
                continue;
            }
            ++reconnecting;
            if (now < link.next_try) {
                continue;
            }
            if (reconnect(link, gateways, got)) {
                ++got.reconnects;
                --reconnecting;
                epoll_event event{.events = EPOLLIN, .data = {.u32 = i}};
                ::epoll_ctl(poller, EPOLL_CTL_ADD, link.fd, &event);
            } else if (now - link.dropped_at > std::chrono::seconds{args.reconnect_s}) {
                link.dead.store(true);
                ++got.given_up;
                --reconnecting;
                std::cerr << "  session " << link.id << ": no gateway took it back in "
                          << args.reconnect_s << " s; given up\n";
            } else {
                link.next_try = now + link.backoff;
                link.backoff = std::min<std::chrono::milliseconds>(2 * link.backoff, 1s);
            }
        }
        if (now - start >= std::chrono::minutes{minute}) {
            const auto us = [](std::int64_t v) { return static_cast<double>(v) / 1'000.0; };
            std::cout << "  minute " << minute << ": answered " << minute_acks << ", p50 "
                      << us(minute_latency.percentile(0.5)) << " us, p99 "
                      << us(minute_latency.percentile(0.99)) << " us, p99.9 "
                      << us(minute_latency.percentile(0.999)) << " us, worst "
                      << us(minute_latency.max()) << " us; reconnects " << got.reconnects
                      << ", sent again " << got.resent << ", dropped now " << reconnecting
                      << std::endl;
            minute_latency.reset();
            minute_acks = 0;
            ++minute;
        }
    }
    ::close(poller);
}

std::string answer_name(std::uint8_t kind, std::int32_t result) {
    const auto type = core::from_code<OrderCommandType>(
        static_cast<std::underlying_type_t<OrderCommandType>>(kind));
    return "answers." + std::string{type ? core::name(*type) : "?"} + "."
           + std::string{wire::result_name(result)};
}

int run(const Options& options, const LoadArgs& args, LoadReport* report) {
    if (args.host.empty() || args.sessions.empty()) {
        return usage();
    }
    if (options.rate <= 0 || options.duration <= 0) {
        std::cerr << "a run wants run.rate and run.duration above zero\n";
        return 2;
    }
    const WorkloadConfig workload = oeme::bench::workload_of(options);
    const oeme::gateway::SessionsFile file = oeme::gateway::read_sessions(args.sessions);
    for (const std::string& e : file.errors) {
        std::cerr << args.sessions << ": " << e << '\n';
    }
    if (!file.errors.empty()) {
        return 1;
    }
    std::unordered_map<std::uint32_t, wire::Key> client_keys;
    if (std::string error; !read_client_keys(args.sessions + ".keys", client_keys, error)) {
        std::cerr << error << '\n';
        return 1;
    }

    // client_seq starts from the clock, so it keeps rising across runs as the node requires.
    std::vector<Link> links(file.sessions.size());
    std::unordered_map<std::int64_t, std::uint32_t> by_account;
    const auto base =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count());
    for (std::uint32_t i = 0; i < links.size(); ++i) {
        const oeme::gateway::SessionConfig& s = file.sessions[i];
        std::string error;
        auto connection = oeme::client::Connection::open(args.host, args.port, error);
        if (connection == nullptr) {
            std::cerr << error << '\n';
            return 1;
        }
        const auto key = client_keys.find(s.id);
        if (key == client_keys.end()) {
            std::cerr << "session " << s.id << ": no key in " << args.sessions << ".keys\n";
            return 1;
        }
        links[i].fd = connection->fd();
        links[i].id = s.id;
        links[i].key = key->second;
        links[i].session =
            std::make_unique<oeme::client::Session>(std::move(connection), s.id, key->second);
        const oeme::client::LoginOutcome login = links[i].session->login(10s);
        if (!login.accepted) {
            std::cerr << "session " << s.id
                      << ": login refused: " << wire::result_name(login.result) << '\n';
            return 1;
        }
        links[i].base = base;
        by_account[s.account] = i;
    }
    for (std::int64_t uid = workload.first_uid; uid < workload.first_uid + workload.users; ++uid) {
        if (!by_account.contains(uid)) {
            std::cerr << "no session for account " << uid << " in " << args.sessions << '\n';
            return 1;
        }
    }
    std::cout << "logged in " << links.size() << " sessions to " << args.host << ':' << args.port
              << std::endl;

    const auto total =
        static_cast<std::uint64_t>((args.warmup_s + options.duration) * options.rate);
    Chunks chunks;
    std::atomic<bool> generating{true};
    std::thread generator{[&] {
        oeme::bench::StreamSource source{workload};
        std::uint64_t made = 0;
        std::uint64_t seed = 1;
        while (made < total && generating.load()) {
            std::vector<Planned> chunk;
            chunk.reserve(kChunk);
            for (const OrderCommand& cmd : source.take(seed++, kChunk, 1)) {
                if (auto p = encode(cmd, by_account, links)) {
                    chunk.push_back(*p);
                }
            }
            made += chunk.size();
            chunks.push(std::move(chunk));
        }
    }};

    const Clock::time_point start = Clock::now() + 200ms;
    const std::int64_t measure_from = ns(start + std::chrono::seconds{args.warmup_s});
    const double interval_ns = 1e9 / static_cast<double>(options.rate);
    Received got;
    std::atomic<bool> receiving{true};
    std::thread receiver{[&] { receive(links, args, receiving, start, measure_from, got); }};

    std::vector<Planned> chunk;
    std::size_t at = 0;
    std::uint64_t sent = 0;
    std::int64_t behind_worst = 0;
    std::uint64_t waits = 0;
    std::uint64_t dropped = 0;
    // A dropped connection loses nothing: the ring keeps the commands for the receiver to resend.
    const auto flush = [](Link& link, Clock::time_point when) {
        const std::lock_guard lock{link.write};
        if (!link.closed.load(std::memory_order_acquire) && !send_all(link.fd, link.out)) {
            ::shutdown(link.fd, SHUT_RDWR);
        }
        link.flushed = link.sent;
        link.out.clear();
        link.last_sent = when;
    };
    std::vector<std::uint32_t> dirty;
    Clock::time_point last_heartbeats = start;
    Clock::time_point last_measured_send = start;
    std::uint64_t measured = 0;
    while (sent < total) {
        const Clock::time_point now = Clock::now();
        const auto due = static_cast<std::uint64_t>(
            std::max<double>(0.0, static_cast<double>(ns(now) - ns(start)) / interval_ns));
        while (sent < std::min(due, total)) {
            if (at == chunk.size()) {
                chunk = chunks.pop();
                at = 0;
                if (chunk.empty()) {
                    break;
                }
            }
            Planned& p = chunk[at++];
            Link& link = links[p.link];
            const std::int64_t planned =
                ns(start) + static_cast<std::int64_t>(static_cast<double>(sent) * interval_ns);
            if (link.dead.load(std::memory_order_relaxed)) {
                ++dropped;
                ++sent;
                continue;
            }
            if (link.sent - link.acked.load(std::memory_order_acquire) >= kRing) {
                ++waits;
                flush(link, now);
                while (link.sent - link.acked.load(std::memory_order_acquire) >= kRing
                       && !link.dead.load()) {
                    std::this_thread::yield();
                }
            }
            const std::uint64_t seq = link.base + ++link.sent;
            const std::size_t slot = (seq - link.base) & (kRing - 1);
            link.kind[slot].store(p.kind, std::memory_order_relaxed);
            link.planned[slot].store(planned, std::memory_order_release);
            std::memcpy(p.frame.data() + sizeof(wire::Header), &seq, sizeof(seq));
            std::memcpy(link.frame[slot].data(), p.frame.data(), p.length);
            link.length[slot] = p.length;
            if (link.out.empty()) {
                dirty.push_back(p.link);
            }
            link.out.insert(link.out.end(), p.frame.begin(), p.frame.begin() + p.length);
            behind_worst = std::max(behind_worst, ns(now) - planned);
            if (planned >= measure_from) {
                ++measured;
                last_measured_send = now;
            }
            ++sent;
        }
        for (const std::uint32_t i : dirty) {
            flush(links[i], now);
        }
        dirty.clear();
        if (now - last_heartbeats > 1s) {
            last_heartbeats = now;
            std::uint64_t acked = 0;
            for (const Link& link : links) {
                acked += link.acked.load(std::memory_order_relaxed);
            }
            std::cerr << "  "
                      << std::chrono::duration_cast<std::chrono::seconds>(now - start).count()
                      << " s: sent " << sent << ", answered " << acked << ", behind at worst "
                      << behind_worst / 1'000 << " us\n";
            std::array<std::byte, wire::kFrameLength<wire::Heartbeat>> beat{};
            wire::put(beat.data(), wire::Heartbeat{});
            for (Link& link : links) {
                if (now - link.last_sent > 1s) {
                    const std::lock_guard lock{link.write};
                    if (!link.closed.load()) {
                        static_cast<void>(send_all(link.fd, beat));
                    }
                    link.last_sent = now;
                }
            }
        }
        if (chunk.empty() && at == 0 && sent < total && due > sent) {
            break;
        }
    }
    generating.store(false);
    chunks.stop();
    generator.join();

    const Clock::time_point drain = Clock::now() + 10s + std::chrono::seconds{args.reconnect_s};
    const auto answered = [&] {
        std::uint64_t n = 0;
        for (const Link& link : links) {
            n += link.acked.load();
        }
        return n;
    };
    const auto any_dropped = [&] {
        return std::ranges::any_of(
            links, [](const Link& link) { return link.closed.load() && !link.dead.load(); });
    };
    while ((answered() + dropped < sent || any_dropped()) && Clock::now() < drain) {
        std::this_thread::sleep_for(10ms);
    }
    receiving.store(false);
    receiver.join();
    for (Link& link : links) {
        if (!link.closed.load()) {
            link.session->logout();
        }
    }

    const double measured_s =
        std::chrono::duration<double>(last_measured_send
                                      - (start + std::chrono::seconds{args.warmup_s}))
            .count();
    const auto us = [](std::int64_t v) { return static_cast<double>(v) / 1'000.0; };
    std::map<std::string, double> values{
        {"commands", static_cast<double>(measured)},
        {"achieved_per_s", measured_s > 0 ? static_cast<double>(measured) / measured_s : 0.0},
        {"latency_p50_us", us(got.latency.percentile(0.5))},
        {"latency_p99_us", us(got.latency.percentile(0.99))},
        {"latency_p999_us", us(got.latency.percentile(0.999))},
        {"latency_p9999_us", us(got.latency.percentile(0.9999))},
        {"latency_worst_us", us(got.latency.max())},
        {"behind_worst_us", us(behind_worst)},
        {"unanswered", static_cast<double>(sent - answered() + got.skipped)},
        {"disconnects", static_cast<double>(got.disconnects)},
        {"reconnects", static_cast<double>(got.reconnects)},
        {"sent_again", static_cast<double>(got.resent)},
        {"answered_twice", static_cast<double>(got.duplicates)},
        {"stray_answers", static_cast<double>(got.stray)},
        {"not_serving", static_cast<double>(got.not_serving)},
        {"skipped", static_cast<double>(got.skipped)},
        {"sessions_given_up", static_cast<double>(got.given_up)},
        {"outage_ms", static_cast<double>(got.outage_ns) / 1e6},
    };
    double refused = 0;
    for (const auto& [key, count] : got.answers) {
        values[answer_name(key.first, key.second)] += static_cast<double>(count);
        if (key.second <= -7'001 && key.second >= -7'999) {
            refused += static_cast<double>(count);
        }
    }
    values["gateway_refused"] = refused;

    std::cout << "S-e2e through " << args.host << ':' << args.port << ": " << sent
              << " commands sent (" << args.warmup_s << " s warm-up, then " << options.duration
              << " s at " << options.rate << "/s), " << answered() << " answered; " << got.fills
              << " fills, " << got.done << " orders done; " << waits
              << " commands waited for their session's answers\n";
    for (const auto& [name, value] : values) {
        std::cout << "  " << name << " " << value << '\n';
    }
    bool ok = sent == answered() && got.skipped == 0;
    const std::vector<oeme::bench::Verdict> verdicts = oeme::bench::judge(options.criteria, values);
    for (const oeme::bench::Verdict& verdict : verdicts) {
        std::cout << oeme::bench::describe(verdict) << '\n';
        ok = ok && verdict.passed;
    }
    if (!args.json.empty()) {
        std::ofstream out{args.json};
        out << "{\"scenario\":" << oeme::bench::json_string(options.scenario_name)
            << ",\"measured\":{";
        bool first = true;
        for (const auto& [name, value] : values) {
            out << (first ? "" : ",") << oeme::bench::json_string(name) << ':'
                << oeme::bench::json_number(value);
            first = false;
        }
        out << "},\"criteria\":[";
        first = true;
        for (const oeme::bench::Verdict& verdict : verdicts) {
            out << (first ? "" : ",")
                << "{\"text\":" << oeme::bench::json_string(oeme::bench::describe(verdict))
                << ",\"passed\":" << (verdict.passed ? "true" : "false") << '}';
            first = false;
        }
        out << "],\"passed\":" << (ok ? "true" : "false") << "}\n";
    }
    std::cout << (ok ? "PASS" : "FAIL") << '\n';
    if (report != nullptr) {
        report->values = values;
        report->passed = ok;
    }
    return ok ? 0 : 1;
}

} // namespace oeme::bench::load
