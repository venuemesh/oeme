// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/replication/replicator.hpp"

#include "oeme/core/disruptor/sequencer.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>

namespace oeme::core {

Replicator::Replicator(JournalFlusher& flusher,
                       MultiProducerSequencer& sequencer,
                       const Config& config)
    : flusher_{&flusher},
      sequencer_{&sequencer},
      config_{config},
      clock_{config.clock != nullptr ? config.clock : &ReplicationClock::steady()},
      retained_{config.retained_bytes, config.retained_messages},
      receive_buffer_(std::size_t{64} << 10) {
    epoch_seen_.store(config.epoch, std::memory_order_relaxed);
}

Replicator::~Replicator() {
    stopping();
    stop();
}

void Replicator::set_origin(std::int64_t sequence) noexcept {
    replicated_.set(sequence);
    acked_ = std::max(acked_, sequence);
    acked_seen_.store(acked_, std::memory_order_relaxed);
    retained_.release(sequence);
    retained_.set_released_to(std::max(retained_.released_to(), sequence));
    sent_ = std::max(sent_, sequence);
}

void Replicator::start() {
    if (thread_.joinable()) {
        return;
    }
    stop_requested_.store(false, std::memory_order_release);
    stopping_.store(false, std::memory_order_release);
    if (link_ == nullptr) {
        owed_since_ = clock_->now();
    }
    thread_ = std::thread{[this] { run(); }};
}

void Replicator::stop() {
    if (thread_.joinable()) {
        stop_requested_.store(true, std::memory_order_release);
        thread_.join();
    }
    if (housekeeper_.joinable()) {
        housekeeper_.join();
    }
    if (seeder_.joinable()) {
        seeder_.join();
    }
}

void Replicator::let_journal_go(std::int64_t sequence) {
    if (journal_ == nullptr || sequence <= retain_from_) {
        return;
    }
    // One at a time; a RETAIN that comes while one runs is covered by the next.
    if (housekeeping_.load(std::memory_order_acquire)) {
        return;
    }
    if (housekeeper_.joinable()) {
        housekeeper_.join(); // already finished: `housekeeping_` is false
    }
    const std::optional<std::int64_t> base = journal_->journal_base_now();
    if (!base.has_value()) {
        return;
    }
    retain_from_ = sequence;
    housekeeping_.store(true, std::memory_order_release);
    housekeeper_ = std::thread{[this, store = journal_, base = *base, sequence] {
        // Local recovery reads each base from the start, so once a snapshot exists here the
        // standby's RETAIN frees nothing.
        if (store->snapshot_ids(SnapshotModule::DESCRIPTOR, 0).empty()) {
            partitions_dropped_.fetch_add(drop_journal_before(*store, base, sequence),
                                          std::memory_order_relaxed);
        }
        housekeeping_.store(false, std::memory_order_release);
    }};
}

std::string Replicator::failure() const {
    return failed() ? std::string{failure_} : std::string{};
}

Replicator::Counters Replicator::counters() const noexcept {
    return Counters{.messages = messages_.load(std::memory_order_relaxed),
                    .bytes = bytes_.load(std::memory_order_relaxed),
                    .resent = resent_.load(std::memory_order_relaxed),
                    .connections = connections_.load(std::memory_order_relaxed),
                    .acks = acks_.load(std::memory_order_relaxed),
                    .stalls = stalls_.load(std::memory_order_relaxed),
                    .degradations = degradations_.load(std::memory_order_relaxed),
                    .evicted = evicted_.load(std::memory_order_relaxed),
                    .from_journal = from_journal_.load(std::memory_order_relaxed),
                    .refused = refused_.load(std::memory_order_relaxed),
                    .partitions_dropped = partitions_dropped_.load(std::memory_order_relaxed),
                    .retains = retains_.load(std::memory_order_relaxed),
                    .broken = broken_.load(std::memory_order_relaxed),
                    .auth_failures = auth_failures_.load(std::memory_order_relaxed),
                    .quiets = quiets_.load(std::memory_order_relaxed),
                    .next_runs = next_runs_.load(std::memory_order_relaxed),
                    .seeds_needed = seeds_needed_.load(std::memory_order_relaxed),
                    .seeds = seeds_.load(std::memory_order_relaxed),
                    .acked = acked_seen_.load(std::memory_order_relaxed),
                    .epoch = epoch_seen_.load(std::memory_order_relaxed),
                    .ack_samples = ack_samples_.load(std::memory_order_relaxed),
                    .ack_nanos = ack_nanos_.load(std::memory_order_relaxed),
                    .ack_max_nanos = ack_max_nanos_.load(std::memory_order_relaxed)};
}

void Replicator::drop_link() noexcept {
    if (link_ != nullptr) {
        link_->close();
        link_.reset();
    }
    connected_.store(false, std::memory_order_release);
    out_seal_ = MessageSeal{};
    in_seal_ = MessageSeal{};
    sample_sequence_ = -1;
    catching_up_ = false;
    {
        // A probe dies with its link: resent after later frames it would compare at the wrong
        // place. Its prober times out.
        const std::lock_guard lock{outbox_mutex_};
        outbox_.clear();
    }
    reader_.reset();
    seeking_ = false;
    if (handover_on_link_) {
        // Taken unless the standby comes back: one that took it closes the link.
        handover_left_ = true;
        handover_quiet_since_ = std::chrono::steady_clock::now();
    }
    handover_on_link_ = false;
    if (!owed_since_.has_value()) {
        owed_since_ = clock_->now();
    }
}

bool Replicator::evict_oldest() noexcept {
    std::optional<std::int64_t> oldest;
    static_cast<void>(retained_.each_after(
        retained_.released_to(), [&oldest](std::span<const std::byte>, std::int64_t sequence) {
            oldest = sequence;
            return false;
        }));
    if (!oldest.has_value()) {
        return false;
    }
    retained_.release(*oldest);
    evicted_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void Replicator::watch_standby() {
    if (handed_over_.load(std::memory_order_acquire) && link_ == nullptr) {
        // Handed over and the standby gone: no orders were taken since, and what the stop runs
        // answers no client.
        const std::int64_t durable = flusher_->durable().get();
        if (durable > replicated_.get()) {
            replicated_.set(durable);
            sequencer_->signal_all_when_blocking();
        }
        return;
    }
    if (config_.on_loss != Config::OnLoss::DEGRADE) {
        return;
    }
    const auto now = clock_->now();
    if (!degraded_.load(std::memory_order_relaxed)) {
        const bool away = owed_since_.has_value() && now - *owed_since_ >= config_.loss_timeout;
        const bool leaving = stopping_.load(std::memory_order_acquire) && link_ == nullptr;
        if (!away && !leaving) {
            return;
        }
        degraded_.store(true, std::memory_order_release);
        degradations_.fetch_add(1, std::memory_order_relaxed);
        drop_link();
    }
    // Only while the lease holds: after it the standby may be promoted, and an answer here would
    // be one the new primary never had.
    const std::int64_t durable = flusher_->durable().get();
    if (durable > replicated_.get() && lease_held()) {
        replicated_.set(durable);
        sequencer_->signal_all_when_blocking();
    }
    // A standby back and holding all that has been answered is waited for again.
    if (link_ != nullptr && acked_ >= replicated_.get()) {
        degraded_.store(false, std::memory_order_release);
        owed_since_.reset();
        if (acked_ < sent_) {
            owed_since_ = now;
        }
    }
}

bool Replicator::lease_held() const noexcept {
    return lease_ == nullptr
           || clock_->now().time_since_epoch().count() < lease_->load(std::memory_order_acquire);
}

bool Replicator::beat() {
    if (config_.heartbeat_every.count() <= 0 || link_ == nullptr) {
        return false;
    }
    // Beat during catch-up too (journal seeks send nothing for many turns), but not on a full
    // link: that standby is busy replaying.
    if (catching_up_ && !link_->writable()) {
        return false;
    }
    const auto now = clock_->now();
    if (now - last_sent_ < config_.heartbeat_every) {
        return false;
    }
    last_sent_ = now;
    std::array<std::byte, kReplicationHeaderBytes> heartbeat{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::HEARTBEAT,
                                                .sequence = sent_,
                                                .epoch = config_.epoch,
                                                .payload = 0},
                              heartbeat.data());
    if (!send_message(heartbeat)) {
        drop_link();
    }
    return true;
}

void Replicator::relax() noexcept {
#if defined(__x86_64__)
    __builtin_ia32_pause();
#else
    std::this_thread::yield();
#endif
}

void Replicator::fail(const char* why) noexcept {
    // The sequencer halts first, so whoever sees the flag is already refused; releasing the
    // flusher's queue unblocks a journal stage waiting for room.
    failure_ = why;
    sequencer_->halt();
    flusher_->follow_to(std::numeric_limits<std::uint64_t>::max());
    failed_.store(true, std::memory_order_release);
    if (link_ != nullptr) {
        link_->close();
        link_.reset();
    }
    if (greeting_ != nullptr) {
        greeting_->close();
        greeting_.reset();
    }
    challenged_.reset();
    connected_.store(false, std::memory_order_release);
    {
        // Through the mutex, so a prober between its check and its wait cannot miss the notify.
        const std::lock_guard lock{outbox_mutex_};
    }
    probe_answered_.notify_all();
}

void Replicator::send_mark() {
    // With no standby the request is kept, so the next one gets the mark before any frame and a
    // probe asked as it connects is answered rather than counted unmarked.
    if (link_ == nullptr) {
        return;
    }
    const std::int64_t sequence = mark_request_.exchange(-1, std::memory_order_acq_rel);
    if (sequence < 0) {
        return;
    }
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::MARK,
                                                .sequence = sequence,
                                                .epoch = config_.epoch,
                                                .payload = 0},
                              header.data());
    if (!send_message(header)) {
        drop_link();
    }
}

void Replicator::send_reached() {
    const std::int64_t sequence = reach_request_.load(std::memory_order_acquire);
    if (sequence < 0 || frames_through_ < reach_block_.load(std::memory_order_relaxed)) {
        return;
    }
    reach_request_.store(-1, std::memory_order_relaxed);
    if (link_ == nullptr || !connected_.load(std::memory_order_relaxed)) {
        return;
    }
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::REACHED,
                                                .sequence = sequence,
                                                .epoch = config_.epoch,
                                                .payload = 0},
                              header.data());
    if (!send_message(header)) {
        drop_link();
    }
}

bool Replicator::take_blocks() {
    const std::uint64_t end = flusher_->finished(next_block_);
    // After `end` is read, so the mark goes ahead of every frame past the marked sequence.
    send_mark();
    bool took = false;
    while (next_block_ != end) {
        send_reached();
        const JournalFlusher::Block block = flusher_->block(next_block_);
        if (block.sequence == JournalFlusher::kMerged) {
            // Its records are in a later block's frame.
            ++next_block_;
            took = true;
            continue;
        }
        const std::size_t size = kReplicationHeaderBytes + block.frame.size();
        if (size > retained_.capacity()) {
            fail("replication: a frame larger than the retained copy");
            return false;
        }
        std::byte* at = retained_.reserve(size);
        // Degraded, the copy keeps the newest rather than hold the pipeline.
        while (at == nullptr && degraded_.load(std::memory_order_relaxed) && evict_oldest()) {
            at = retained_.reserve(size);
        }
        if (at == nullptr) {
            // Full: the pipeline waits behind this. Marked as the standby's hold, so the progress
            // watch does not blame the primary.
            stalls_.fetch_add(1, std::memory_order_relaxed);
            hold(true);
            break;
        }
        hold(false);
        encode_replication_header(
            ReplicationHeader{.type = ReplicationMessage::FRAME,
                              .sequence = block.sequence,
                              .epoch = config_.epoch,
                              .payload = static_cast<std::uint32_t>(block.frame.size())},
            at);
        if (!block.frame.empty()) {
            std::memcpy(at + kReplicationHeaderBytes, block.frame.data(), block.frame.size());
        }
        retained_.commit(size, block.sequence);
        messages_.fetch_add(1, std::memory_order_relaxed);
        bytes_.fetch_add(size, std::memory_order_relaxed);
        ++next_block_;
        took = true;
        const bool connected = link_ != nullptr && connected_.load(std::memory_order_relaxed);

        if (connected) {
            if (send_message({at, size})) {
                frames_through_ = next_block_;
                sent_ = block.sequence;
                last_sent_ = clock_->now();
                if (sample_sequence_ < 0) { // a metric, so real time
                    sample_sequence_ = block.sequence;
                    sample_sent_ = std::chrono::steady_clock::now();
                }
                if (!owed_since_.has_value()) {
                    owed_since_ = last_sent_;
                }
            } else {
                drop_link();
            }
        }
    }
    if (took) {
        flusher_->follow_to(next_block_);
    }
    send_reached();
    return took;
}

bool Replicator::read_acks() {
    bool read = false;
    bool held = incoming_.buffered() > 0;
    while (link_ != nullptr) {
        if (!held) {
            const std::ptrdiff_t got = link_->receive(receive_buffer_);
            if (got < 0) {
                drop_link();
                break;
            }
            if (got == 0) {
                break;
            }
            incoming_.feed({receive_buffer_.data(), static_cast<std::size_t>(got)});
        }
        held = false;
        read = true;
        ReplicationHeader header;
        std::span<const std::byte> payload;
        for (;;) {
            const MessageAssembler::Next next = incoming_.next(header, payload);
            if (next == MessageAssembler::Next::NEED_MORE) {
                break;
            }
            if (next == MessageAssembler::Next::DAMAGED) {
                broken_.fetch_add(1, std::memory_order_relaxed);
                drop_link();
                return read;
            }
            if (in_seal_.active()
                && !in_seal_.open(incoming_.header_bytes(), payload, incoming_.trailer())) {
                // Forged, replayed or reordered: nothing more on this link is believed.
                auth_failures_.fetch_add(1, std::memory_order_relaxed);
                broken_.fetch_add(1, std::memory_order_relaxed);
                drop_link();
                return read;
            }
            if (header.type == ReplicationMessage::ACK) {
                if (header.sequence > sent_) {
                    // A protocol breach costs the primary its standby, not its service.
                    broken_.fetch_add(1, std::memory_order_relaxed);
                    drop_link();
                    return read;
                }
                if (header.sequence > acked_) {
                    acked_ = header.sequence;
                    acked_seen_.store(acked_, std::memory_order_relaxed);
                    retained_.release(header.sequence);
                    acks_.fetch_add(1, std::memory_order_relaxed);
                    if (sample_sequence_ >= 0 && acked_ >= sample_sequence_) {
                        const auto took = static_cast<std::uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - sample_sent_)
                                .count());
                        ack_samples_.fetch_add(1, std::memory_order_relaxed);
                        ack_nanos_.fetch_add(took, std::memory_order_relaxed);
                        ack_histogram_.record(static_cast<std::int64_t>(took));
                        if (took > ack_max_nanos_.load(std::memory_order_relaxed)) {
                            ack_max_nanos_.store(took, std::memory_order_relaxed);
                        }
                        sample_sequence_ = -1;
                    }
                    owed_since_.reset();
                    if (acked_ < sent_) {
                        owed_since_ = clock_->now();
                    }
                }
                if (header.sequence > replicated_.get()) {
                    replicated_.set(header.sequence);
                    sequencer_->signal_all_when_blocking();
                }
            } else if (header.type == ReplicationMessage::RETAIN) {
                if (header.sequence > sent_) {
                    broken_.fetch_add(1, std::memory_order_relaxed);
                    drop_link();
                    return read;
                }
                // A RETAIN can overtake the ACK it covers (another standby thread sends it), so
                // the journal goes only as far as acked.
                let_journal_go(std::min(header.sequence, acked_));
                retains_.fetch_add(1, std::memory_order_release);
            } else if (header.type == ReplicationMessage::PROBE_RESULT) {
                // An empty answer: the standby had no state hash at the mark.
                std::optional<StateHashReport> report;
                if (!payload.empty()) {
                    report = deserialize_state_hash(payload);
                    if (!report.has_value()) {
                        broken_.fetch_add(1, std::memory_order_relaxed);
                        drop_link();
                        return read;
                    }
                }
                {
                    const std::lock_guard lock{outbox_mutex_};
                    probe_answer_.emplace(header.sequence, std::move(report));
                }
                probe_answered_.notify_all();
            }
        }
    }
    return read;
}

bool Replicator::listen() {
    const auto refuse = [this](bool unproved = false) {
        refused_.fetch_add(1, std::memory_order_relaxed);
        if (unproved) {
            auth_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        greeting_->close();
        greeting_.reset();
        challenged_.reset();
        return true;
    };
    const std::ptrdiff_t got = greeting_->receive(receive_buffer_);
    if (got < 0) {
        return refuse();
    }
    if (got == 0) {
        return clock_->now() >= hello_deadline_ ? refuse() : false;
    }
    hello_.feed({receive_buffer_.data(), static_cast<std::size_t>(got)});
    ReplicationHeader header;
    std::span<const std::byte> payload;
    const MessageAssembler::Next next = hello_.next(header, payload);
    if (next == MessageAssembler::Next::NEED_MORE) {
        // The deadline holds while bytes trickle in, so a slow peer cannot keep the one greeting
        // slot.
        return clock_->now() >= hello_deadline_ ? refuse() : true;
    }
    if (next == MessageAssembler::Next::DAMAGED) {
        return refuse();
    }
    std::int64_t held = header.sequence;
    std::uint64_t epoch = header.epoch;
    if (config_.key.authenticates()) {
        if (!challenged_.has_value()) {
            if (header.type != ReplicationMessage::HELLO) {
                return refuse();
            }
            return challenge(header, payload) || refuse(!auth_hello(payload).has_value());
        }
        // Until it proves the key, the peer's epoch fences nothing.
        if (header.type != ReplicationMessage::PROOF
            || !same_digest(payload,
                            greeting_proof(config_.key, PeerRole::STANDBY, *challenged_))) {
            return refuse(true);
        }
        held = challenged_->held;
        epoch = challenged_->hello_epoch;
    } else if (header.type != ReplicationMessage::HELLO
               || hello_fingerprint(payload) != config_.fingerprint) {
        // A peer with another configuration cannot fence this primary.
        return refuse();
    }
    // A newer epoch is a promoted standby: this primary halts, whatever its policy.
    if (epoch > config_.epoch) {
        fail("replication: told of a newer epoch; fenced");
        return true;
    }
    if (quiet_) {
        // Not counted as a refusal: unproved progress must stay silent, or the standby would not
        // ask the witness for the role.
        greeting_->close();
        greeting_.reset();
        challenged_.reset();
        return true;
    }
    if (held == kSeedRequest) {
        return start_seed() || refuse();
    }
    if (epoch < config_.epoch) {
        answer_earlier(epoch, held);
        return refuse();
    }
    if (held > last_retained_sequence()) {
        return refuse(); // it holds what this primary does not
    }
    if (!greet(held)) {
        seeds_needed_.fetch_add(1, std::memory_order_relaxed);
        static_cast<void>(answer_greeting(ReplicationMessage::NEEDS_SEED, held));
        return refuse();
    }
    if (challenged_.has_value() && config_.key.macs()) {
        out_seal_ = MessageSeal{config_.key, *challenged_, PeerRole::PRIMARY};
        in_seal_ = MessageSeal{config_.key, *challenged_, PeerRole::STANDBY};
        incoming_.set_trailer(kPeerTagBytes);
    }
    challenged_.reset();
    return true;
}

bool Replicator::challenge(const ReplicationHeader& header, std::span<const std::byte> payload) {
    const std::optional<AuthHello> hello = auth_hello(payload);
    // Both sides must agree on MACs, so a downgrade is cut off at once.
    if (!hello.has_value() || hello->fingerprint != config_.fingerprint
        || hello->frame_mac != config_.key.frame_mac) {
        return false;
    }
    // An older epoch is answered only once it has proved the key.
    const Greeting greeting{.hello_epoch = header.epoch,
                            .held = header.sequence,
                            .hello = *hello,
                            .primary_epoch = config_.epoch,
                            .primary_nonce = fresh_nonce()};
    const Sha256::Digest proof = greeting_proof(config_.key, PeerRole::PRIMARY, greeting);
    std::array<std::byte, kReplicationHeaderBytes + kChallengePayloadBytes> out{};
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::CHALLENGE,
                                                .sequence = header.sequence,
                                                .epoch = config_.epoch,
                                                .payload = kChallengePayloadBytes},
                              out.data());
    std::ranges::copy(greeting.primary_nonce, out.begin() + kReplicationHeaderBytes);
    std::ranges::copy(proof, out.begin() + kReplicationHeaderBytes + kPeerNonceBytes);
    if (!greeting_->send(out)) {
        return false;
    }
    challenged_ = greeting;
    return true;
}

bool Replicator::answer_greeting(ReplicationMessage type,
                                 std::int64_t sequence,
                                 std::span<const std::byte> payload) {
    MessageSeal seal;
    if (challenged_.has_value() && config_.key.macs()) {
        seal = MessageSeal{config_.key, *challenged_, PeerRole::PRIMARY};
    }
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(
        ReplicationHeader{.type = type,
                          .sequence = sequence,
                          .epoch = config_.epoch,
                          .payload = static_cast<std::uint32_t>(payload.size())},
        header.data());
    std::vector<std::byte> scratch;
    return send_sealed(*greeting_, seal, header, payload, scratch);
}

void Replicator::answer_earlier(std::uint64_t epoch, std::int64_t held) {
    // The standby decides by its last record and state hash: `held` counts empty frames too.
    static_cast<void>(held);
    if (previous_.epoch != 0 && epoch == previous_.epoch) {
        std::vector<std::byte> payload(kNextRunHeadBytes + previous_.hash.size());
        for (std::size_t i = 0; i < 8; ++i) {
            payload[i] = static_cast<std::byte>(previous_.epoch >> (8 * i));
        }
        std::ranges::copy(previous_.hash, payload.begin() + kNextRunHeadBytes);
        if (answer_greeting(ReplicationMessage::NEXT_RUN, previous_.last, payload)) {
            next_runs_.fetch_add(1, std::memory_order_relaxed);
        }
        return;
    }
    if (answer_greeting(ReplicationMessage::NEEDS_SEED, held)) {
        seeds_needed_.fetch_add(1, std::memory_order_relaxed);
    }
}

bool Replicator::start_seed() {
    if (seeding_.load(std::memory_order_acquire) || !seed_source_ || journal_ == nullptr) {
        return false;
    }
    const std::optional<SeedSnapshot> snapshot = seed_source_();
    if (!snapshot.has_value()) {
        return false;
    }
    if (seeder_.joinable()) {
        seeder_.join(); // finished: `seeding_` is false
    }
    MessageSeal seal;
    if (challenged_.has_value() && config_.key.macs()) {
        seal = MessageSeal{config_.key, *challenged_, PeerRole::PRIMARY};
    }
    seeding_.store(true, std::memory_order_release);
    seeder_ =
        std::thread{[this, link = std::move(greeting_), seal, snapshot = *snapshot]() mutable {
            const SeedSent sent =
                send_seed(*link, seal, *journal_, snapshot, config_.epoch, &stop_requested_);
            if (sent.ok) {
                seeds_.fetch_add(1, std::memory_order_relaxed);
                // The standby closes once it has read everything; closing first could cut it off.
                std::array<std::byte, 256> drain{};
                const auto until = std::chrono::steady_clock::now() + std::chrono::seconds{10};
                while (std::chrono::steady_clock::now() < until
                       && !stop_requested_.load(std::memory_order_acquire)
                       && link->receive(drain) >= 0) {
                    std::this_thread::sleep_for(std::chrono::milliseconds{1});
                }
            }
            link->close();
            seeding_.store(false, std::memory_order_release);
        }};
    hello_ = MessageAssembler{};
    challenged_.reset();
    return true;
}

bool Replicator::handover(std::int64_t last) {
    if (failed()) {
        return false;
    }
    // Sent by the loop, not queued: a queued one dies with its link, and a standby that came back
    // would never be told.
    handover_last_.store(last, std::memory_order_release);
    handed_over_.store(true, std::memory_order_release);
    return true;
}

void Replicator::watch_handover() {
    const std::int64_t last = handover_last_.load(std::memory_order_acquire);
    if (last == kNoHandover) {
        return;
    }
    if (link_ != nullptr) {
        // Only on a caught-up link that has carried `last`.
        if (handover_on_link_ || !connected_.load(std::memory_order_relaxed) || catching_up_
            || sent_ < last) {
            return;
        }
        std::array<std::byte, kReplicationHeaderBytes> message{};
        encode_replication_header(ReplicationHeader{.type = ReplicationMessage::HANDOVER,
                                                    .sequence = last,
                                                    .epoch = config_.epoch,
                                                    .payload = 0},
                                  message.data());
        if (!send_message(message)) {
            drop_link();
            return;
        }
        handover_on_link_ = true;
        return;
    }
    const auto now = std::chrono::steady_clock::now();
    if (greeting_ != nullptr) {
        // Someone greets: a returning standby did not take it; the grace restarts.
        handover_quiet_since_ = now;
        return;
    }
    if (handover_left_ && now - handover_quiet_since_ >= kHandoverGrace) {
        handover_taken_.store(true, std::memory_order_release);
    }
}

bool Replicator::greet(std::int64_t held) {
    // A standby that greets again did not take the HANDOVER; it is resent once this link catches
    // up.
    handover_left_ = false;
    handover_taken_.store(false, std::memory_order_release);
    reader_.reset();
    seeking_ = false;
    if (held < retained_.released_to()) {
        if (!begin_journal(held)) {
            return false;
        }
        seeking_ = true;
        seek_refuses_ = true;
    }
    link_ = std::move(greeting_);
    // A blocked send holds the thread that times the standby out, so it may not outlast the loss
    // timeout.
    if (config_.loss_timeout < std::chrono::seconds{1}) {
        link_->set_send_timeout(config_.loss_timeout);
    }
    sent_ = held;
    // What this standby holds, not the highest ack ever: it may hold less than an earlier one.
    acked_ = held;
    acked_seen_.store(acked_, std::memory_order_relaxed);
    catching_up_ = true;
    incoming_ = std::move(hello_);
    hello_ = MessageAssembler{};
    connections_.fetch_add(1, std::memory_order_relaxed);
    owed_since_.reset();
    if (acked_ < sent_) {
        owed_since_ = clock_->now();
    }
    return true;
}

bool Replicator::begin_journal(std::int64_t held) {
    // From the newest base; `catch_up` steps back a base when a seek finds nothing.
    reader_.reset();
    bases_ = journal_ != nullptr && journal_->journal_base_now().has_value()
                 ? journal_bases(*journal_)
                 : std::vector<std::int64_t>{};
    if (bases_.empty()) {
        return false;
    }
    base_at_ = bases_.size() - 1;
    reader_ = std::make_unique<JournalReader>(*journal_, bases_[base_at_]);
    reader_->base_zero_begins_run();
    if (reader_->begin_seek(held) == JournalReader::Seek::NONE) {
        reader_.reset();
        return false;
    }
    return true;
}

bool Replicator::next_base() {
    // Listed again: snapshots may have been taken since the reader began.
    const std::int64_t current = reader_->base();
    bases_ = journal_bases(*journal_);
    const auto after = std::ranges::upper_bound(bases_, current);
    if (after == bases_.end()) {
        return false;
    }
    base_at_ = static_cast<std::size_t>(after - bases_.begin());
    reader_ = std::make_unique<JournalReader>(*journal_, *after);
    return reader_->begin_at_start();
}

bool Replicator::send_frame(std::int64_t sequence, std::span<const std::byte> frame) {
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(
        ReplicationHeader{.type = ReplicationMessage::FRAME,
                          .sequence = sequence,
                          .epoch = config_.epoch,
                          .payload = static_cast<std::uint32_t>(frame.size())},
        header.data());
    return send_sealed(*link_, out_seal_, header, frame, sealed_);
}

bool Replicator::send_message(std::span<const std::byte> message) {
    return send_sealed(*link_, out_seal_, message.first(kReplicationHeaderBytes),
                       message.subspan(kReplicationHeaderBytes), sealed_);
}

bool Replicator::catch_up() {
    if (!catching_up_ || link_ == nullptr) {
        return false;
    }
    // Only when the link has room: a slow standby must not block this thread.
    if (!link_->writable()) {
        return false;
    }
    const auto owe = [this] {
        if (!owed_since_.has_value()) {
            owed_since_ = clock_->now();
        }
    };

    if (retained_.released_to() <= sent_) {
        bool more = false;
        bool ok = true;
        static_cast<void>(retained_.each_after(
            sent_, [&](std::span<const std::byte> message, std::int64_t sequence) {
                more = true;
                ok = send_message(message);
                if (ok) {
                    sent_ = sequence;
                    last_sent_ = clock_->now();
                }
                return false;
            }));
        if (!ok) {
            drop_link();
            return true;
        }
        if (more) {
            resent_.fetch_add(1, std::memory_order_relaxed);
            owe();
            return true;
        }
        catching_up_ = false;
        reader_.reset();
        frames_through_ = next_block_;
        connected_.store(true, std::memory_order_release);
        return true;
    }

    if (reader_ == nullptr) {
        // Evicted since the greeting, while degraded: the journal has it.
        if (!begin_journal(sent_)) {
            drop_link();
            return true;
        }
        seeking_ = true;
        seek_refuses_ = false;
        return true;
    }
    if (seeking_) {
        // One partition a turn: each step is a possibly slow read.
        const JournalReader::Seek step = reader_->seek_step();
        if (step == JournalReader::Seek::NONE && base_at_ > 0) {
            --base_at_;
            reader_ = std::make_unique<JournalReader>(*journal_, bases_[base_at_]);
            reader_->base_zero_begins_run();
            if (reader_->begin_seek(sent_) != JournalReader::Seek::NONE) {
                return true;
            }
        }
        if (step == JournalReader::Seek::NONE) {
            if (seek_refuses_) {
                refused_.fetch_add(1, std::memory_order_relaxed);
            }
            drop_link();
        } else if (step == JournalReader::Seek::FOUND) {
            seeking_ = false;
        }
        return true;
    }
    for (int skipped = 0; skipped < 8; ++skipped) {
        // Read before the journal, so what they report was in the store when it is read.
        const std::int64_t written = flusher_->written_to();
        const std::optional<std::int64_t> base_now = journal_->journal_base_now();
        JournalReader::Frame frame;
        const JournalReader::Next next = reader_->next(frame);
        if (next == JournalReader::Next::DAMAGED) {
            drop_link();
            return true;
        }
        if (next == JournalReader::Next::NOT_YET) {
            if (base_now != reader_->base()) {
                if (!next_base()) {
                    drop_link();
                }
                return true;
            }
            const std::int64_t released = retained_.released_to();
            if (sent_ < released) {
                // The copy may release a block before the flusher writes it, so the journal's end
                // means nothing is missing only once everything released was written.
                if (written < released) {
                    return false;
                }
                // Up to `released` no record is missing (a block of queries ends past its last
                // record): hand over to the copy.
                sent_ = released;
                return true;
            }
            return false;
        }
        if (frame.last <= sent_) {
            continue;
        }
        if (!send_frame(frame.last, frame.bytes)) {
            drop_link();
            return true;
        }
        sent_ = frame.last;
        last_sent_ = clock_->now();
        from_journal_.fetch_add(1, std::memory_order_relaxed);
        owe();
        return true;
    }
    return true;
}

std::int64_t Replicator::last_retained_sequence() const noexcept {
    std::int64_t last = retained_.released_to();
    static_cast<void>(
        retained_.each_after(last, [&last](std::span<const std::byte>, std::int64_t sequence) {
            last = sequence;
            return true;
        }));
    return last;
}

bool Replicator::send_outbox() {
    std::vector<std::vector<std::byte>> out;
    {
        const std::lock_guard lock{outbox_mutex_};
        if (outbox_.empty()) {
            return false;
        }
        out.swap(outbox_);
    }
    for (const std::vector<std::byte>& message : out) {
        if (link_ == nullptr || !send_message(message)) {
            drop_link();
            break;
        }
    }
    return true;
}

Replicator::ProbeAnswer Replicator::probe(std::int64_t sequence,
                                          const StateHashReport& primary,
                                          std::chrono::milliseconds wait) {
    const std::vector<std::byte> body = serialize(primary);
    std::vector<std::byte> message(kReplicationHeaderBytes + body.size());
    encode_replication_header(ReplicationHeader{.type = ReplicationMessage::PROBE,
                                                .sequence = sequence,
                                                .epoch = config_.epoch,
                                                .payload = static_cast<std::uint32_t>(body.size())},
                              message.data());
    std::memcpy(message.data() + kReplicationHeaderBytes, body.data(), body.size());

    std::unique_lock lock{outbox_mutex_};
    probe_answer_.reset();
    outbox_.push_back(message);
    if (!probe_answered_.wait_for(lock, wait, [&] {
            return failed() || (probe_answer_.has_value() && probe_answer_->first == sequence);
        })) {
        std::erase(outbox_, message);
        return {};
    }
    if (!probe_answer_.has_value()) {
        return {};
    }
    ProbeAnswer answer{.answered = true, .standby = std::move(probe_answer_->second)};
    probe_answer_.reset();
    return answer;
}

void Replicator::judge_progress() noexcept {
    const bool quiet =
        progress_ != nullptr
        && clock_->now().time_since_epoch().count() >= progress_->load(std::memory_order_acquire);
    if (quiet == quiet_) {
        return;
    }
    quiet_ = quiet;
    quiet_seen_.store(quiet, std::memory_order_release);
    if (quiet) {
        // Dropped and not taken back while quiet: frames reaching it would keep the standby from
        // asking for the role.
        quiets_.fetch_add(1, std::memory_order_relaxed);
        drop_link();
    }
}

void Replicator::judge_stopping() noexcept {
    if (config_.on_loss != Config::OnLoss::WAIT || !stopping_.load(std::memory_order_acquire)
        || handed_over_.load(std::memory_order_acquire)) {
        return;
    }
    // Steady time: a test's frozen replication clock must not hold the stop.
    const auto now = std::chrono::steady_clock::now();
    const bool owes = link_ == nullptr || catching_up_ || acked_ < sent_;
    if (!owes) {
        stop_owed_since_.reset();
        return;
    }
    if (!stop_owed_since_.has_value() || acked_ != stop_owed_acked_) {
        // A moving ack is a standby that follows, however slowly.
        stop_owed_since_ = now;
        stop_owed_acked_ = acked_;
        return;
    }
    if (now - *stop_owed_since_ >= config_.loss_timeout) {
        fail("replication: the standby acknowledged nothing for the loss timeout while stopping");
    }
}

void Replicator::run() {
    looping_.store(true, std::memory_order_release);
    loop();
    looping_.store(false, std::memory_order_release);
}

void Replicator::loop() {
    std::uint32_t idle = 0;
    for (;;) {
        const std::uint64_t round = rounds_.load(std::memory_order_relaxed) + 1;
        rounds_.store(round, std::memory_order_relaxed);
        // The clock is read once per 256 rounds: a round takes at most ~20 us, the proof lasts
        // seconds.
        if ((round & 0xFF) == 1) {
            judge_progress();
        }
        if (failed()) {
            return;
        }
        if (const char* why = fence_.load(std::memory_order_acquire)) {
            fail(why);
            return;
        }
        bool busy = take_blocks();
        if (failed()) {
            return;
        }
        if (link_ != nullptr) {
            busy = read_acks() || busy;
            if (failed()) {
                return;
            }
            busy = catch_up() || busy;
            busy = beat() || busy;
            // A probe must not overtake the frames it follows.
            if (!catching_up_) {
                busy = send_outbox() || busy;
            }
        }
        watch_standby();
        watch_handover();
        judge_stopping();
        if (failed()) {
            return;
        }

        if (stop_requested_.load(std::memory_order_acquire)) {
            // The flusher has stopped, so every block it was handed is finished.
            if (next_block_ == flusher_->handed_over() || link_ == nullptr) {
                return;
            }
            if (busy) {
                idle = 0;
            } else if (++idle > 1'000'000) {
                return;
            } else {
                std::this_thread::yield();
            }
            continue;
        }

        if (link_ == nullptr) {
            if (greeting_ != nullptr) {
                busy = listen() || busy;
            } else if (stopping_.load(std::memory_order_acquire) && !degraded()
                       && !handed_over_.load(std::memory_order_acquire)) {
                fail("replication: no standby while stopping");
                return;
            } else {
                // Degraded, this loop also releases answers, so accept only now and then.
                const auto now = std::chrono::steady_clock::now();
                const bool look =
                    !degraded() || now - last_accept_ >= std::chrono::milliseconds{10};
                if (look) {
                    last_accept_ = now;
                    greeting_ = endpoint_->accept(std::chrono::milliseconds{degraded() ? 0 : 1});
                    if (greeting_ != nullptr) {
                        hello_ = MessageAssembler{};
                        challenged_.reset();
                        hello_deadline_ = clock_->now() + config_.hello_timeout;
                    }
                    continue;
                }
            }
            // No sleep: the next answers wait for this loop.
            if (busy) {
                idle = 0;
            } else if (++idle < 2'000) {
                relax();
            } else {
                std::this_thread::yield();
            }
            continue;
        }

        if (busy) {
            idle = 0;
            continue;
        }
        ++idle;
        if (idle < 2'000) {
            relax();
        } else if (idle < 20'000) {
            std::this_thread::yield();
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds{20});
        }
    }
}

} // namespace oeme::core
