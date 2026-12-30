// SPDX-License-Identifier: Apache-2.0

// A kill -9 of the primary under load must lose no acknowledged command and run none twice. The
// wire to the gateways is the bed's own fixed-size records, not the product's order entry.

#include "options.hpp"
#include "scenario.hpp"

#include "oeme/app/lifecycle_log.hpp"
#include "oeme/app/node.hpp"
#include "oeme/config/settings.hpp"

#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>

#include <fcntl.h>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

using namespace oeme::core;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbolCount = 2;
constexpr std::int32_t kFirstSymbol = 240;
constexpr std::int64_t kFirstUid = 100;
constexpr std::int64_t kUsers = 64;

constexpr std::uint32_t kCommandMagic = 0x31435747; // "GWC1"
constexpr std::uint32_t kReplyMagic = 0x31525747; // "GWR1"
constexpr std::uint32_t kWelcomeMagic = 0x31575747; // "GWW1"
constexpr std::size_t kCommandBytes = 72;
constexpr std::size_t kReplyBytes = 32;
constexpr std::size_t kWelcomeBytes = 16;

template <typename T>
void put(std::byte* at, T value) {
    std::memcpy(at, &value, sizeof(T));
}
template <typename T>
T get(const std::byte* at) {
    T value;
    std::memcpy(&value, at, sizeof(T));
    return value;
}

void encode_command(const OrderCommand& cmd, std::byte* out) {
    put(out, kCommandMagic);
    put(out + 4, cmd.session_id);
    put(out + 8, cmd.client_seq);
    put(out + 16, cmd.uid);
    put(out + 24, cmd.order_id);
    put(out + 32, cmd.price);
    put(out + 40, cmd.reserve_bid_price);
    put(out + 48, cmd.size);
    put(out + 56, cmd.timestamp);
    put(out + 64, cmd.symbol);
    put(out + 68, static_cast<std::uint8_t>(cmd.command));
    put(out + 69, static_cast<std::uint8_t>(cmd.action));
    put(out + 70, static_cast<std::uint8_t>(cmd.order_type));
    put(out + 71, std::uint8_t{0});
}

OrderCommand decode_command(const std::byte* in) {
    OrderCommand cmd{};
    cmd.session_id = get<std::int32_t>(in + 4);
    cmd.client_seq = get<std::int64_t>(in + 8);
    cmd.uid = get<std::int64_t>(in + 16);
    cmd.order_id = get<std::int64_t>(in + 24);
    cmd.price = get<std::int64_t>(in + 32);
    cmd.reserve_bid_price = get<std::int64_t>(in + 40);
    cmd.size = get<std::int64_t>(in + 48);
    cmd.timestamp = get<std::int64_t>(in + 56);
    cmd.symbol = get<std::int32_t>(in + 64);
    cmd.command = static_cast<OrderCommandType>(get<std::uint8_t>(in + 68));
    cmd.action = static_cast<OrderAction>(get<std::uint8_t>(in + 69));
    cmd.order_type = static_cast<OrderType>(get<std::uint8_t>(in + 70));
    return cmd;
}

struct Reply {
    std::int32_t session = 0;
    std::int64_t client_seq = 0;
    std::int32_t result = 0;
    std::uint32_t epoch = 0;
};

void encode_reply(const Reply& reply, std::byte* out) {
    put(out, kReplyMagic);
    put(out + 4, reply.session);
    put(out + 8, reply.client_seq);
    put(out + 16, reply.result);
    put(out + 20, reply.epoch);
    put(out + 24, std::uint64_t{0});
}

Reply decode_reply(const std::byte* in) {
    return Reply{.session = get<std::int32_t>(in + 4),
                 .client_seq = get<std::int64_t>(in + 8),
                 .result = get<std::int32_t>(in + 16),
                 .epoch = get<std::uint32_t>(in + 20)};
}

std::optional<std::pair<std::string, std::uint16_t>> host_port(const std::string& text) {
    const std::size_t colon = text.rfind(':');
    if (colon == std::string::npos) {
        return std::nullopt;
    }
    return std::pair{text.substr(0, colon),
                     static_cast<std::uint16_t>(std::stoi(text.substr(colon + 1)))};
}

std::vector<std::string> split(const std::string& text);

std::int64_t wall_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

struct Options {
    std::string mode;
    std::uint16_t repl_port = 9100;
    std::uint16_t order_port = 9200;
    std::string folder;
    std::string of;
    std::vector<std::string> to;
    std::uint32_t epoch = 1;
    std::int32_t risk = 1;
    std::int32_t matching = 1;
    std::string on_loss = "wait";
    std::int64_t loss_ms = 1'000;
    std::int32_t sessions = 16;
    std::int64_t rate = 50'000;
    double seconds = 10.0;
    std::int64_t window = 32;
    std::string out;
    std::vector<std::string> journals;
    std::string acks;
    std::uint64_t seed = 1;
    std::string witness;
    std::uint16_t witness_port = 9300;
    std::uint32_t node = 1;
    std::int64_t lease_ms = 300;
    std::int64_t detect_ms = 100;
    std::uint16_t metrics_port = 0;
    std::string scenario;
    std::vector<oeme::bench::Criterion> criteria;
};

CoreSymbolSpecification symbol_at(std::int32_t index) {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kFirstSymbol + index,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

std::atomic<bool> g_stop{false};
oeme::app::NodeSignals g_node;

extern "C" void on_signal(int signal) {
    if (signal == SIGUSR1) {
        g_node.promote.store(true);
    } else {
        g_stop.store(true);
        g_node.stop.store(true);
    }
}

// A session's answers go to the link its last command came on.
class Ingress {
public:
    Ingress(PipelinedExchangeCore& core, std::uint16_t port, std::uint32_t epoch)
        : core_{&core}, endpoint_{port}, epoch_{epoch} {}

    // Called on the results stage's thread only once the standby holds the command, so an answer
    // sent is never lost by a failover.
    void answer(const OrderCommand& cmd) {
        if (cmd.session_id <= 0 || cmd.client_seq <= 0) {
            return;
        }
        const std::lock_guard lock{mutex_};
        replies_.push_back(Reply{.session = cmd.session_id,
                                 .client_seq = cmd.client_seq,
                                 .result = static_cast<std::int32_t>(cmd.result_code),
                                 .epoch = epoch_});
    }

    void start() {
        thread_ = std::thread{[this] { run(); }};
    }
    void stop() {
        stop_.store(true);
        if (thread_.joinable()) {
            thread_.join();
        }
    }
    ~Ingress() { stop(); }

    std::uint64_t commands() const { return commands_.load(); }
    std::uint64_t answers() const { return answers_.load(); }

private:
    struct Link {
        std::unique_ptr<ReplicationLink> link;
        std::vector<std::byte> pending;
    };

    void run() {
        std::vector<std::byte> buffer(1 << 16);
        std::vector<Reply> out;
        std::vector<std::byte> wire;
        auto last_accept = Clock::now() - 1s;
        while (!stop_.load()) {
            bool busy = false;
            if (Clock::now() - last_accept > 5ms) {
                last_accept = Clock::now();
                if (std::unique_ptr<ReplicationLink> link = endpoint_.accept(0ms)) {
                    std::array<std::byte, kWelcomeBytes> welcome{};
                    put(welcome.data(), kWelcomeMagic);
                    put(welcome.data() + 8, static_cast<std::uint64_t>(epoch_));
                    if (link->send(welcome)) {
                        links_.push_back(Link{std::move(link), {}});
                    }
                }
            }
            for (std::size_t i = 0; i < links_.size(); ++i) {
                Link& link = links_[i];
                if (link.link == nullptr) {
                    continue;
                }
                const std::ptrdiff_t got = link.link->receive(buffer);
                if (got < 0) {
                    link.link->close();
                    link.link.reset();
                    continue;
                }
                if (got == 0) {
                    continue;
                }
                busy = true;
                link.pending.insert(link.pending.end(), buffer.begin(), buffer.begin() + got);
                std::size_t at = 0;
                while (link.pending.size() - at >= kCommandBytes) {
                    if (get<std::uint32_t>(link.pending.data() + at) != kCommandMagic) {
                        link.link->close();
                        link.link.reset();
                        break;
                    }
                    const OrderCommand cmd = decode_command(link.pending.data() + at);
                    at += kCommandBytes;
                    {
                        const std::lock_guard lock{mutex_};
                        route_[cmd.session_id] = i;
                    }
                    if (core_->submit_client(cmd) == PipelinedExchangeCore::kRefused) {
                        stop_.store(true);
                        break;
                    }
                    commands_.fetch_add(1, std::memory_order_relaxed);
                }
                link.pending.erase(link.pending.begin(),
                                   link.pending.begin() + static_cast<std::ptrdiff_t>(at));
            }
            {
                const std::lock_guard lock{mutex_};
                out.swap(replies_);
            }
            if (!out.empty()) {
                busy = true;
                std::map<std::size_t, std::vector<std::byte>> by_link;
                for (const Reply& reply : out) {
                    std::size_t index = 0;
                    {
                        const std::lock_guard lock{mutex_};
                        const auto found = route_.find(reply.session);
                        if (found == route_.end()) {
                            continue;
                        }
                        index = found->second;
                    }
                    std::vector<std::byte>& bytes = by_link[index];
                    const std::size_t at = bytes.size();
                    bytes.resize(at + kReplyBytes);
                    encode_reply(reply, bytes.data() + at);
                }
                for (auto& [index, bytes] : by_link) {
                    Link& link = links_[index];
                    if (link.link != nullptr && !link.link->send(bytes)) {
                        link.link->close();
                        link.link.reset();
                    }
                }
                answers_.fetch_add(out.size(), std::memory_order_relaxed);
                out.clear();
            }
            if (!busy) {
                std::this_thread::sleep_for(20us);
            }
        }
        for (Link& link : links_) {
            if (link.link != nullptr) {
                link.link->close();
            }
        }
    }

    PipelinedExchangeCore* core_;
    TcpEndpoint endpoint_;
    std::uint32_t epoch_;
    std::vector<Link> links_;
    std::mutex mutex_;
    std::vector<Reply> replies_;
    std::unordered_map<std::int32_t, std::size_t> route_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
    std::atomic<std::uint64_t> commands_{0};
    std::atomic<std::uint64_t> answers_{0};
};

void report(PipelinedExchangeCore& core, const Ingress& ingress, const char* who) {
    std::cout << who << ": " << ingress.commands() << " commands taken, " << ingress.answers()
              << " answered";
    if (core.failed()) {
        std::cout << "; halted: " << core.failure().what;
    }
    if (const Replicator* replicator = core.replicator()) {
        const Replicator::Counters c = replicator->counters();
        std::cout << "; replication " << c.messages << " frames, " << c.acks << " acks, "
                  << c.connections << " connection(s), " << c.refused << " refused";
    }
    std::cout << std::endl;
}

oeme::config::ReferenceData bed_reference() {
    oeme::config::ReferenceData data;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        data.symbols.push_back(oeme::config::ReferenceSymbol{.spec = symbol_at(i)});
    }
    data.accounts.push_back(oeme::config::ReferenceAccounts{.uid = kFirstUid, .count = kUsers});
    data.deposits.push_back(oeme::config::ReferenceDeposit{
        .uid = kFirstUid, .count = kUsers, .currency = kXbt, .amount = 2'000'000'000});
    data.deposits.push_back(oeme::config::ReferenceDeposit{
        .uid = kFirstUid, .count = kUsers, .currency = kUsd, .amount = 400'000'000'000});
    return data;
}

// Every node of the bed is configured alike, so a standby can serve once promoted.
oeme::config::NodeConfig node_config(const Options& options, const std::string& role) {
    oeme::config::NodeConfig c;
    c.role = role;
    c.name = role == "STANDBY" ? "standby" : role == "WITNESS" ? "witness" : "primary";
    c.node_id = options.node;
    c.epoch = options.epoch;
    c.pipeline.ring_buffer_size = 16'384;
    c.pipeline.matching_shards = options.matching;
    c.pipeline.risk_shards = options.risk;
    c.pipeline.journaling_enabled = true;
    c.pipeline.group_commit = true;
    c.pipeline.replication = true;
    c.pipeline.replica_on_loss = role == "PRIMARY" && options.on_loss == "wait"
                                     ? Replicator::Config::OnLoss::WAIT
                                     : Replicator::Config::OnLoss::DEGRADE;
    c.pipeline.replica_loss_timeout = std::chrono::milliseconds{options.loss_ms};
    c.journal_dir = options.folder;
    // The tool runs a node on each of two hosts: their ports face the link between them.
    c.replication_address = "0.0.0.0";
    c.replication_port = options.repl_port;
    c.metrics_address = "0.0.0.0";
    c.metrics_port = options.metrics_port;
    // The primary takes no snapshots, so its journal stays against base 0 for `verify`.
    c.snapshot_interval_s = role == "PRIMARY" ? 0 : 300;
    c.standby_of = options.of;
    c.witness_address = options.witness;
    // Only with a witness is a silent primary taken for gone; an idle primary sends heartbeats.
    c.standby_silence_ms = options.witness.empty() ? 0 : options.detect_ms;
    c.witness_listen_address = "0.0.0.0";
    c.witness_port = options.witness_port;
    c.witness_lease_ms = options.lease_ms;
    return c;
}

int run_node(const Options& options, const std::string& role) {
    const oeme::config::NodeConfig config = node_config(options, role);
    if (const std::vector<std::string> errors = oeme::config::validate_node(config);
        !errors.empty()) {
        for (const std::string& error : errors) {
            std::cerr << role << ": " << error << "\n";
        }
        return 1;
    }
    oeme::app::LifecycleLog log{config.name, stdout};
    std::unique_ptr<Ingress> ingress;
    std::atomic<Ingress*> live{nullptr};
    PipelinedExchangeCore* serving = nullptr;
    const char* who = role == "STANDBY" ? "new primary" : "primary";
    oeme::app::NodeHooks hooks;
    hooks.results = [&live](const OrderCommand& cmd, const oeme::core::EventPoolView&) {
        if (Ingress* in = live.load(std::memory_order_acquire)) {
            in->answer(cmd);
        }
    };
    hooks.serving = [&](PipelinedExchangeCore& core, std::uint64_t epoch) {
        serving = &core;
        ingress =
            std::make_unique<Ingress>(core, options.order_port, static_cast<std::uint32_t>(epoch));
        live.store(ingress.get(), std::memory_order_release);
        ingress->start();
        if (role == "STANDBY") {
            std::cout << "standby: PROMOTED to epoch " << epoch << ", taking orders on "
                      << options.order_port << std::endl;
        } else {
            std::cout << "primary: epoch " << epoch << ", set up, taking orders on "
                      << options.order_port << std::endl;
        }
    };
    hooks.stopping = [&] {
        if (ingress != nullptr) {
            ingress->stop();
            report(*serving, *ingress, who);
        }
    };
    oeme::app::Node node{
        config, role == "PRIMARY" ? bed_reference() : oeme::config::ReferenceData{}, log, hooks};
    const int code = node.run(g_node);
    live.store(nullptr);
    return code == oeme::app::kExitHalted ? 0 : code;
}

struct Answer {
    std::int32_t session;
    std::int64_t client_seq;
    std::int32_t result;
    std::uint32_t epoch;
};

int run_gateway(const Options& options) {
    struct Session {
        std::int64_t next_seq = 1;
        std::deque<std::pair<std::int64_t, OrderCommand>> in_flight;
        std::vector<std::pair<std::int64_t, std::int32_t>> live; // order id, symbol
    };
    std::vector<Session> sessions(static_cast<std::size_t>(options.sessions));
    std::mt19937_64 rng{options.seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };
    const auto make = [&](std::int32_t index) {
        Session& s = sessions[static_cast<std::size_t>(index)];
        OrderCommand cmd{};
        cmd.session_id = index + 1;
        cmd.client_seq = s.next_seq++;
        cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(kUsers)));
        cmd.timestamp = wall_ns();
        if (s.live.size() < 4 || pick(100) < 70) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            cmd.order_type = pick(10) == 0 ? OrderType::IOC : OrderType::GTC;
            cmd.price = 1'000 + static_cast<std::int64_t>(pick(50));
            cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + 50 : 0;
            cmd.size = 1 + static_cast<std::int64_t>(pick(8));
            cmd.symbol = kFirstSymbol + static_cast<std::int32_t>(pick(kSymbolCount));
            cmd.order_id = (static_cast<std::int64_t>(cmd.session_id) << 40) | cmd.client_seq;
            if (cmd.order_type == OrderType::GTC) {
                s.live.emplace_back(cmd.order_id, cmd.symbol);
            }
        } else {
            const std::size_t index_live = pick(s.live.size());
            cmd.command = OrderCommandType::CANCEL_ORDER;
            cmd.order_id = s.live[index_live].first;
            cmd.symbol = s.live[index_live].second;
            s.live.erase(s.live.begin() + static_cast<std::ptrdiff_t>(index_live));
        }
        return cmd;
    };

    std::vector<std::pair<std::string, std::uint16_t>> addresses;
    for (const std::string& text : options.to) {
        if (auto where = host_port(text)) {
            addresses.push_back(*where);
        }
    }
    if (addresses.empty()) {
        std::cerr << "--to wants host:port[,host:port...]\n";
        return 1;
    }

    std::unique_ptr<ReplicationLink> link;
    std::uint32_t epoch_seen = 0;
    std::size_t next_address = 0;
    std::vector<std::byte> inbox;
    std::vector<std::byte> buffer(1 << 16);
    std::vector<Answer> answers;
    std::uint64_t sent = 0;
    std::uint64_t resent = 0;
    std::uint64_t stale = 0;
    std::uint64_t reconnects = 0;
    std::uint64_t refused_epochs = 0;
    Clock::time_point lost_at{};
    // An outage counts from the last answer, not from when the loss is noticed.
    Clock::time_point progress = Clock::now();
    std::uint64_t given_up = 0;
    std::vector<double> outages;

    // Accepts only a primary of an epoch no older than any seen.
    const auto connect = [&]() -> bool {
        for (std::size_t tries = 0; tries < addresses.size(); ++tries) {
            const auto& [host, port] = addresses[next_address];
            next_address = (next_address + 1) % addresses.size();
            std::unique_ptr<ReplicationLink> candidate = tcp_connect(host, port, 300ms);
            if (candidate == nullptr) {
                continue;
            }
            std::array<std::byte, kWelcomeBytes> welcome{};
            std::size_t have = 0;
            const auto deadline = Clock::now() + 500ms;
            while (have < welcome.size() && Clock::now() < deadline) {
                const std::ptrdiff_t got = candidate->receive(std::span{welcome}.subspan(have));
                if (got < 0) {
                    break;
                }
                have += static_cast<std::size_t>(got);
                if (got == 0) {
                    std::this_thread::sleep_for(100us);
                }
            }
            if (have < welcome.size() || get<std::uint32_t>(welcome.data()) != kWelcomeMagic) {
                candidate->close();
                continue;
            }
            const auto epoch = static_cast<std::uint32_t>(get<std::uint64_t>(welcome.data() + 8));
            if (epoch < epoch_seen) {
                ++refused_epochs;
                candidate->close();
                continue;
            }
            epoch_seen = epoch;
            link = std::move(candidate);
            progress = Clock::now();
            inbox.clear();
            return true;
        }
        return false;
    };
    const auto send_all = [&](std::span<const std::byte> bytes) {
        if (link != nullptr && !link->send(bytes)) {
            link->close();
            link.reset();
            lost_at = progress;
        }
    };

    while (!connect()) {
        std::this_thread::sleep_for(20ms);
    }
    std::cout << "gateway: connected, epoch " << epoch_seen << std::endl;
    const auto began = Clock::now();
    const auto end = began
                     + std::chrono::duration_cast<Clock::duration>(
                         std::chrono::duration<double>(options.seconds));
    const double per_ns = static_cast<double>(options.rate) / 1e9;
    std::uint64_t generated = 0;
    std::int32_t turn = 0;
    std::vector<std::byte> wire;
    bool reported_lost = false;
    for (;;) {
        const auto now = Clock::now();
        const bool generating = now < end;
        std::size_t in_flight = 0;
        for (const Session& s : sessions) {
            in_flight += s.in_flight.size();
        }
        if (in_flight == 0) {
            progress = now;
        }
        if (!generating && in_flight == 0) {
            break;
        }
        if (!generating && now > end + 60s) {
            std::cerr << "gateway: " << in_flight << " commands never answered\n";
            break;
        }
        if (link == nullptr) {
            if (!reported_lost) {
                std::cout << "gateway: link lost with " << in_flight << " in flight" << std::endl;
                reported_lost = true;
            }
            if (!connect()) {
                std::this_thread::sleep_for(5ms);
                continue;
            }
            ++reconnects;
            reported_lost = false;
            outages.push_back(
                std::chrono::duration<double, std::milli>(Clock::now() - lost_at).count());
            std::cout << "gateway: reconnected, epoch " << epoch_seen << "; sending " << in_flight
                      << " again" << std::endl;
            // Resend everything unanswered, each session's in its order.
            wire.clear();
            for (const Session& s : sessions) {
                for (const auto& [seq, cmd] : s.in_flight) {
                    const std::size_t at = wire.size();
                    wire.resize(at + kCommandBytes);
                    encode_command(cmd, wire.data() + at);
                    ++resent;
                }
            }
            send_all(wire);
            continue;
        }

        if (in_flight > 0 && Clock::now() - progress > 1s) {
            ++given_up;
            link->close();
            link.reset();
            lost_at = progress;
            continue;
        }
        const std::ptrdiff_t got = link->receive(buffer);
        if (got < 0) {
            link->close();
            link.reset();
            lost_at = progress;
            continue;
        }
        if (got > 0) {
            inbox.insert(inbox.end(), buffer.begin(), buffer.begin() + got);
            std::size_t at = 0;
            while (inbox.size() - at >= kReplyBytes) {
                if (get<std::uint32_t>(inbox.data() + at) != kReplyMagic) {
                    std::cerr << "gateway: a reply that is not one\n";
                    return 1;
                }
                const Reply reply = decode_reply(inbox.data() + at);
                at += kReplyBytes;
                if (reply.session < 1 || reply.session > options.sessions) {
                    ++stale;
                    continue;
                }
                Session& s = sessions[static_cast<std::size_t>(reply.session - 1)];
                if (s.in_flight.empty() || s.in_flight.front().first != reply.client_seq) {
                    // Already answered: the old primary answered, then the resent duplicate.
                    ++stale;
                    continue;
                }
                s.in_flight.pop_front();
                progress = Clock::now();
                answers.push_back(
                    Answer{reply.session, reply.client_seq, reply.result, reply.epoch});
            }
            inbox.erase(inbox.begin(), inbox.begin() + static_cast<std::ptrdiff_t>(at));
        }

        if (generating) {
            const auto due =
                static_cast<std::uint64_t>(static_cast<double>((now - began).count()) * per_ns);
            wire.clear();
            std::int32_t skipped = 0;
            while (generated < due && skipped < options.sessions) {
                Session& s = sessions[static_cast<std::size_t>(turn)];
                if (static_cast<std::int64_t>(s.in_flight.size()) >= options.window) {
                    ++skipped;
                } else {
                    const OrderCommand cmd = make(turn);
                    s.in_flight.emplace_back(cmd.client_seq, cmd);
                    const std::size_t at = wire.size();
                    wire.resize(at + kCommandBytes);
                    encode_command(cmd, wire.data() + at);
                    ++generated;
                    ++sent;
                    skipped = 0;
                }
                turn = (turn + 1) % options.sessions;
            }
            if (!wire.empty()) {
                send_all(wire);
            }
        }
        if (got == 0) {
            std::this_thread::sleep_for(10us);
        }
    }
    if (link != nullptr) {
        link->close();
    }
    std::size_t unanswered = 0;
    for (const Session& s : sessions) {
        unanswered += s.in_flight.size();
    }
    std::cout << "gateway: " << sent << " sent, " << answers.size() << " answered, " << resent
              << " sent again, " << stale << " answers for what was answered, " << reconnects
              << " reconnection(s)";
    for (const double ms : outages) {
        std::cout << " (" << std::fixed << ms << " ms without an answer)";
    }
    std::cout << ", " << given_up << " given up as silent, " << refused_epochs
              << " older primaries refused, " << unanswered << " unanswered, epoch " << epoch_seen
              << std::endl;
    if (!options.out.empty()) {
        std::ofstream file{options.out, std::ios::binary};
        file.write(reinterpret_cast<const char*>(answers.data()),
                   static_cast<std::streamsize>(answers.size() * sizeof(Answer)));
        std::ofstream measures{options.out + ".measures"};
        measures << "unanswered " << unanswered << "\n"
                 << "outage_ms " << std::fixed
                 << (outages.empty() ? 0.0 : *std::ranges::max_element(outages)) << "\n";
    }
    return unanswered == 0 ? 0 : 1;
}

// Sequences restart with each run's journal. A record held twice under the same run and sequence
// is one frame resent to a standby; the same command under two sequences ran twice.
int run_verify(const Options& options) {
    std::map<std::pair<std::int32_t, std::int64_t>, std::pair<std::size_t, std::int64_t>> journaled;
    std::uint64_t twice = 0;
    std::uint64_t records = 0;
    for (std::size_t run = 0; run < options.journals.size(); ++run) {
        const std::string& text = options.journals[run];
        const std::size_t colon = text.rfind(':');
        const std::string folder = colon == std::string::npos ? text : text.substr(0, colon);
        const std::string prefix = colon == std::string::npos ? "standby" : text.substr(colon + 1);
        FileSnapshotStorage store{folder, prefix};
        const auto parts = store.read_journal_parts(0);
        if (!parts.has_value()) {
            std::cerr << "verify: no journal in " << folder << "\n";
            return 1;
        }
        for (const std::vector<std::byte>& part : *parts) {
            const JournalEnd end =
                read_journal(part, [&](const OrderCommand& cmd, std::int64_t sequence) {
                    if (cmd.client_seq < 1) {
                        return;
                    }
                    ++records;
                    const auto key = std::pair{cmd.session_id, cmd.client_seq};
                    const auto found = journaled.find(key);
                    if (found == journaled.end()) {
                        journaled.emplace(key, std::pair{run, sequence});
                    } else if (found->second != std::pair{run, sequence}) {
                        ++twice;
                        if (twice <= 5) {
                            std::cerr << "verify: session " << key.first << " command "
                                      << key.second << " ran twice\n";
                        }
                    }
                });
            if (end != JournalEnd::CLEAN && end != JournalEnd::TORN_TAIL) {
                std::cerr << "verify: a damaged journal in " << folder << "\n";
                return 1;
            }
        }
    }
    std::vector<Answer> answers;
    {
        std::ifstream file{options.acks, std::ios::binary | std::ios::ate};
        const auto size = static_cast<std::size_t>(file.tellg());
        answers.resize(size / sizeof(Answer));
        file.seekg(0);
        file.read(reinterpret_cast<char*>(answers.data()),
                  static_cast<std::streamsize>(answers.size() * sizeof(Answer)));
    }
    std::uint64_t lost = 0;
    std::set<std::pair<std::int32_t, std::int64_t>> answered;
    for (const Answer& answer : answers) {
        answered.emplace(answer.session, answer.client_seq);
        // A duplicate answers with the first's outcome: any answer means it ran on the survivor.
        if (!journaled.contains({answer.session, answer.client_seq})) {
            ++lost;
            if (lost <= 5) {
                std::cerr << "verify: session " << answer.session << " command "
                          << answer.client_seq << " answered (epoch " << answer.epoch
                          << ") and not in the journal\n";
            }
        }
    }
    std::uint64_t unanswered = 0;
    for (const auto& [key, where] : journaled) {
        if (!answered.contains(key)) {
            ++unanswered;
        }
    }
    std::cout << "verify: " << records << " records, " << journaled.size()
              << " commands journaled, " << answers.size() << " answered; lost " << lost
              << ", ran twice " << twice << ", journaled and never answered " << unanswered
              << std::endl;
    bool ok = lost == 0 && twice == 0 && unanswered == 0;
    if (!options.criteria.empty()) {
        std::map<std::string, double> measured{{"lost", static_cast<double>(lost)},
                                               {"ran_twice", static_cast<double>(twice)},
                                               {"never_answered", static_cast<double>(unanswered)}};
        std::ifstream file{options.acks + ".measures"};
        std::string name;
        double value = 0.0;
        while (file >> name >> value) {
            measured[name] = value;
        }
        for (const oeme::bench::Verdict& verdict : oeme::bench::judge(options.criteria, measured)) {
            std::cout << "verify: " << oeme::bench::describe(verdict) << std::endl;
            ok = ok && verdict.passed;
        }
    }
    std::cout << (ok ? "verify: PASS" : "verify: FAIL") << std::endl;
    return ok ? 0 : 2;
}

bool take_scenario(Options& options, bool seconds_given, bool rate_given) {
    const std::vector<std::string_view> args{"--scenario", options.scenario};
    const oeme::bench::ParsedOptions parsed = oeme::bench::parse_options(args);
    for (const std::string& error : parsed.errors) {
        std::cerr << error << "\n";
    }
    if (!parsed.errors.empty()) {
        return false;
    }
    if (parsed.options.scenario_runner != "oeme_failover") {
        std::cerr << options.scenario << ": run by " << parsed.options.scenario_runner
                  << ", not this bed\n";
        return false;
    }
    if (!seconds_given && parsed.options.duration > 0) {
        options.seconds = static_cast<double>(parsed.options.duration);
    }
    if (!rate_given && parsed.options.rate > 0) {
        options.rate = parsed.options.rate;
    }
    options.criteria = parsed.options.criteria;
    std::cout << "scenario " << parsed.options.scenario_name << ": " << options.seconds << " s at "
              << options.rate << " a second, " << options.criteria.size() << " criteria"
              << std::endl;
    return true;
}

std::vector<std::string> split(const std::string& text) {
    std::vector<std::string> out;
    std::size_t at = 0;
    while (at <= text.size()) {
        const std::size_t comma = text.find(',', at);
        const std::size_t stop = comma == std::string::npos ? text.size() : comma;
        if (stop > at) {
            out.push_back(text.substr(at, stop - at));
        }
        at = stop + 1;
    }
    return out;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: oeme_failover primary|standby|gateway|verify|witness [options]\n";
        return 1;
    }
    Options options;
    options.mode = argv[1];
    bool seconds_given = false;
    bool rate_given = false;
    for (int i = 2; i + 1 < argc; i += 2) {
        const std::string arg = argv[i];
        const std::string value = argv[i + 1];
        if (arg == "--repl-port") {
            options.repl_port = static_cast<std::uint16_t>(std::stoi(value));
        } else if (arg == "--order-port") {
            options.order_port = static_cast<std::uint16_t>(std::stoi(value));
        } else if (arg == "--folder") {
            options.folder = value;
        } else if (arg == "--of") {
            options.of = value;
        } else if (arg == "--to") {
            options.to = split(value);
        } else if (arg == "--epoch") {
            options.epoch = static_cast<std::uint32_t>(std::stoul(value));
        } else if (arg == "--risk") {
            options.risk = std::stoi(value);
        } else if (arg == "--matching") {
            options.matching = std::stoi(value);
        } else if (arg == "--on-loss") {
            options.on_loss = value;
        } else if (arg == "--loss-ms") {
            options.loss_ms = std::stoll(value);
        } else if (arg == "--sessions") {
            options.sessions = std::stoi(value);
        } else if (arg == "--rate") {
            options.rate = std::stoll(value);
            rate_given = true;
        } else if (arg == "--seconds") {
            options.seconds = std::stod(value);
            seconds_given = true;
        } else if (arg == "--scenario") {
            options.scenario = value;
        } else if (arg == "--window") {
            options.window = std::stoll(value);
        } else if (arg == "--out") {
            options.out = value;
        } else if (arg == "--journals") {
            options.journals = split(value);
        } else if (arg == "--acks") {
            options.acks = value;
        } else if (arg == "--seed") {
            options.seed = std::stoull(value);
        } else if (arg == "--witness") {
            options.witness = value;
        } else if (arg == "--witness-port") {
            options.witness_port = static_cast<std::uint16_t>(std::stoi(value));
        } else if (arg == "--node") {
            options.node = static_cast<std::uint32_t>(std::stoul(value));
        } else if (arg == "--lease-ms") {
            options.lease_ms = std::stoll(value);
        } else if (arg == "--detect-ms") {
            options.detect_ms = std::stoll(value);
        } else if (arg == "--metrics-port") {
            options.metrics_port = static_cast<std::uint16_t>(std::stoi(value));
        } else {
            std::cerr << "unknown option " << arg << "\n";
            return 1;
        }
    }
    if (!options.scenario.empty() && !take_scenario(options, seconds_given, rate_given)) {
        return 1;
    }
    std::signal(SIGTERM, on_signal);
    std::signal(SIGINT, on_signal);
    std::signal(SIGUSR1, on_signal);
    std::signal(SIGPIPE, SIG_IGN);
    if (options.mode == "primary") {
        return run_node(options, "PRIMARY");
    }
    if (options.mode == "standby") {
        return run_node(options, "STANDBY");
    }
    if (options.mode == "gateway") {
        return run_gateway(options);
    }
    if (options.mode == "witness") {
        return run_node(options, "WITNESS");
    }
    if (options.mode == "verify") {
        return run_verify(options);
    }
    std::cerr << "unknown mode " << options.mode << "\n";
    return 1;
}
