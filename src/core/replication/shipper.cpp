// SPDX-License-Identifier: Apache-2.0
#include "oeme/core/replication/shipper.hpp"

#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>

namespace oeme::core {

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

} // namespace

JournalShipper::JournalShipper(Config config,
                               std::unique_ptr<TcpEndpoint> endpoint,
                               SnapshotStorage& journal,
                               Sources sources)
    : config_{std::move(config)},
      endpoint_{std::move(endpoint)},
      journal_{&journal},
      sources_{std::move(sources)} {}

JournalShipper::~JournalShipper() {
    stop();
}

std::uint16_t JournalShipper::port() const noexcept {
    return endpoint_->port();
}

void JournalShipper::start() {
    if (acceptor_.joinable()) {
        return;
    }
    stop_.store(false);
    acceptor_ = std::thread{[this] { accept_run(); }};
}

void JournalShipper::stop() {
    stop_.store(true);
    if (acceptor_.joinable()) {
        acceptor_.join();
    }
    reap(true);
}

void JournalShipper::reap(bool all) {
    std::vector<std::unique_ptr<Replica>> gone;
    {
        const std::lock_guard lock{mutex_};
        for (auto it = replicas_.begin(); it != replicas_.end();) {
            if (all || (*it)->done.load()) {
                gone.push_back(std::move(*it));
                it = replicas_.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (const std::unique_ptr<Replica>& replica : gone) {
        if (replica->thread.joinable()) {
            replica->thread.join();
        }
    }
}

void JournalShipper::accept_run() {
    while (!stop_.load()) {
        reap(false);
        std::unique_ptr<ReplicationLink> link = endpoint_->accept(100ms);
        if (link == nullptr) {
            continue;
        }
        const std::lock_guard lock{mutex_};
        if (replicas_.size() >= config_.max_replicas) {
            refused_.fetch_add(1, std::memory_order_relaxed);
            link->close();
            continue;
        }
        auto replica = std::make_unique<Replica>();
        replica->link = std::move(link);
        Replica* at = replica.get();
        replicas_.push_back(std::move(replica));
        at->thread = std::thread{[this, at] {
            serve(*at);
            at->link->close();
            at->following.store(false);
            at->done.store(true);
        }};
    }
}

bool JournalShipper::send(ReplicationLink& link,
                          MessageSeal& seal,
                          ReplicationMessage type,
                          std::int64_t sequence,
                          std::span<const std::byte> payload,
                          std::vector<std::byte>& scratch) {
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(
        ReplicationHeader{.type = type,
                          .sequence = sequence,
                          .epoch = config_.epoch,
                          .payload = static_cast<std::uint32_t>(payload.size())},
        header.data());
    return send_sealed(link, seal, header, payload, scratch);
}

void JournalShipper::serve(Replica& replica) {
    ReplicationLink& link = *replica.link;
    // A replica that stops reading holds no thread past a stop.
    link.set_send_timeout(1s);
    MessageAssembler incoming;
    PeerSession session;
    StandbyGreeting greeting;
    if (accept_standby(link, config_.key, config_.epoch, config_.fingerprint, 2s, incoming, session,
                       greeting)
        != Greeted::OK) {
        refused_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    connections_.fetch_add(1, std::memory_order_relaxed);
    std::vector<std::byte> scratch;
    if (greeting.epoch > config_.epoch) {
        // A replica promoted by hand: it fences nobody here, nor is it followed.
        refused_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    if (greeting.held == kSeedRequest) {
        const std::optional<SeedSnapshot> snapshot =
            sources_.seed ? sources_.seed() : std::optional<SeedSnapshot>{};
        if (snapshot.has_value()
            && send_seed(link, session.out, *journal_, *snapshot, config_.epoch, &stop_).ok) {
            seeds_.fetch_add(1, std::memory_order_relaxed);
        }
        return;
    }
    if (greeting.epoch < config_.epoch) {
        const std::optional<PreviousRun> previous =
            sources_.previous ? sources_.previous() : std::optional<PreviousRun>{};
        if (previous.has_value() && previous->epoch == greeting.epoch) {
            std::vector<std::byte> payload(kNextRunHeadBytes + previous->hash.size());
            for (std::size_t i = 0; i < kNextRunHeadBytes; ++i) {
                payload[i] = static_cast<std::byte>(previous->epoch >> (8 * i));
            }
            std::ranges::copy(previous->hash, payload.begin() + kNextRunHeadBytes);
            if (send(link, session.out, ReplicationMessage::NEXT_RUN, previous->last, payload,
                     scratch)) {
                next_runs_.fetch_add(1, std::memory_order_relaxed);
            }
        } else if (send(link, session.out, ReplicationMessage::NEEDS_SEED, greeting.held, {},
                        scratch)) {
            seeds_needed_.fetch_add(1, std::memory_order_relaxed);
        }
        // The replica goes on its own once it has the answer.
        std::this_thread::sleep_for(100ms);
        return;
    }
    follow(replica, session.out, greeting.held);
}

void JournalShipper::follow(Replica& replica, MessageSeal& seal, std::int64_t held) {
    ReplicationLink& link = *replica.link;
    std::vector<std::byte> scratch;
    std::unique_ptr<JournalReader> reader;
    {
        const std::vector<std::int64_t> bases = journal_bases(*journal_);
        for (auto base = bases.rbegin(); base != bases.rend() && reader == nullptr; ++base) {
            auto candidate = std::make_unique<JournalReader>(*journal_, *base);
            candidate->base_zero_begins_run(); // a primary's journal
            if (candidate->seek(held)) {
                reader = std::move(candidate);
            }
        }
    }
    if (reader == nullptr) {
        if (send(link, seal, ReplicationMessage::NEEDS_SEED, held, {}, scratch)) {
            seeds_needed_.fetch_add(1, std::memory_order_relaxed);
        }
        std::this_thread::sleep_for(100ms);
        return;
    }
    replica.sent.store(held);
    replica.following.store(true);
    std::int64_t sent = held;
    auto last_sent = Clock::now();
    std::array<std::byte, 4096> drain{};
    std::vector<std::byte> waiting;
    std::int64_t waiting_last = -1;
    while (!stop_.load()) {
        for (;;) {
            const std::ptrdiff_t got = link.receive(drain);
            if (got < 0) {
                return;
            }
            if (got == 0) {
                break;
            }
        }
        bool moved = false;
        if (waiting.empty()) {
            JournalReader::Frame frame;
            const JournalReader::Next next = reader->next(frame);
            if (next == JournalReader::Next::DAMAGED) {
                return;
            }
            if (next == JournalReader::Next::FRAME) {
                if (frame.last > sent) {
                    waiting.assign(frame.bytes.begin(), frame.bytes.end());
                    waiting_last = frame.last;
                }
                moved = true;
            } else {
                const std::vector<std::int64_t> bases = journal_bases(*journal_);
                const auto after = std::ranges::upper_bound(bases, reader->base());
                if (after != bases.end()) {
                    auto following = std::make_unique<JournalReader>(*journal_, *after);
                    if (!following->begin_at_start()) {
                        return;
                    }
                    reader = std::move(following);
                    moved = true;
                }
            }
        }
        if (!waiting.empty() && sources_.answered && waiting_last <= sources_.answered()) {
            if (!send(link, seal, ReplicationMessage::FRAME, waiting_last, waiting, scratch)) {
                return;
            }
            frames_.fetch_add(1, std::memory_order_relaxed);
            bytes_.fetch_add(waiting.size(), std::memory_order_relaxed);
            sent = waiting_last;
            replica.sent.store(sent);
            last_sent = Clock::now();
            waiting.clear();
            moved = true;
        }
        if (Clock::now() - last_sent >= config_.heartbeat_every) {
            if (!send(link, seal, ReplicationMessage::HEARTBEAT, sent, {}, scratch)) {
                return;
            }
            last_sent = Clock::now();
        }
        if (!moved) {
            std::this_thread::sleep_for(1ms);
        }
    }
}

JournalShipper::Counters JournalShipper::counters() const {
    Counters out{.connections = connections_.load(std::memory_order_relaxed),
                 .frames = frames_.load(std::memory_order_relaxed),
                 .bytes = bytes_.load(std::memory_order_relaxed),
                 .seeds = seeds_.load(std::memory_order_relaxed),
                 .next_runs = next_runs_.load(std::memory_order_relaxed),
                 .seeds_needed = seeds_needed_.load(std::memory_order_relaxed),
                 .refused = refused_.load(std::memory_order_relaxed)};
    const std::lock_guard lock{mutex_};
    for (const std::unique_ptr<Replica>& replica : replicas_) {
        if (replica->following.load()) {
            ++out.connected;
            const std::int64_t sent = replica->sent.load();
            out.behind = out.behind < 0 ? sent : std::min(out.behind, sent);
        }
    }
    return out;
}

} // namespace oeme::core
