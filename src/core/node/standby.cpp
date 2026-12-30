// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/node/standby.hpp"

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <optional>
#include <string>
#include <system_error>
#include <thread>

namespace oeme::core {

StandbyReplica::StandbyReplica(PipelinedExchangeCore& core,
                               SnapshotStorage* journal,
                               const Config& config,
                               std::int64_t held)
    : core_{&core},
      journal_{journal},
      config_{config},
      clock_{config.clock != nullptr ? config.clock : &ReplicationClock::steady()},
      received_{held},
      written_{held},
      applied_{held},
      synced_{held} {}

StandbyReplica::~StandbyReplica() {
    stop();
}

std::string StandbyReplica::failure() const {
    const std::lock_guard lock{failure_mutex_};
    return failure_;
}

StandbyReplica::Counters StandbyReplica::counters() const {
    Counters out{.frames = frames_.load(std::memory_order_relaxed),
                 .bytes = bytes_.load(std::memory_order_relaxed),
                 .acks = acks_.load(std::memory_order_relaxed),
                 .syncs = syncs_.load(std::memory_order_relaxed),
                 .probes_matched = matched_.load(std::memory_order_relaxed),
                 .probes_mismatched = mismatched_.load(std::memory_order_relaxed),
                 .probes_skipped = skipped_.load(std::memory_order_relaxed),
                 .queued = 0,
                 .unwritten = 0,
                 .held_back = held_back_.load(std::memory_order_relaxed),
                 .snapshots = snapshots_.load(std::memory_order_relaxed),
                 .snapshot_nanos = snapshot_nanos_.load(std::memory_order_relaxed),
                 .last_snapshot = last_snapshot_.load(std::memory_order_relaxed),
                 .snapshots_dropped = snapshots_dropped_.load(std::memory_order_relaxed),
                 .partitions_dropped = partitions_dropped_.load(std::memory_order_relaxed),
                 .auth_failures = auth_failures_.load(std::memory_order_relaxed)};
    const std::lock_guard lock{queue_mutex_};
    out.queued = apply_queue_.size();
    out.unwritten = write_queue_.size();
    out.queued_bytes = apply_bytes_;
    out.unwritten_bytes = write_bytes_;
    return out;
}

std::string StandbyReplica::turn_reason() const {
    const std::lock_guard lock{failure_mutex_};
    return turn_reason_;
}

void StandbyReplica::turn_to(Turn turn, std::string why) {
    {
        const std::lock_guard lock{failure_mutex_};
        turn_reason_ = std::move(why);
    }
    turn_.store(turn, std::memory_order_release);
    disconnected_.store(true, std::memory_order_release);
}

void StandbyReplica::wake_all() {
    // Lock and release first: a waiter between its check and its wait would miss the notify.
    {
        const std::lock_guard lock{queue_mutex_};
    }
    apply_ready_.notify_all();
    write_ready_.notify_all();
    room_.notify_all();
}

void StandbyReplica::fail(std::string why) {
    {
        const std::lock_guard lock{failure_mutex_};
        if (failed_.load(std::memory_order_relaxed)) {
            return;
        }
        failure_ = std::move(why);
    }
    failed_.store(true, std::memory_order_release);
    if (link_ != nullptr) {
        link_->close();
    }
    wake_all();
}

void StandbyReplica::let_go() noexcept {
    disconnected_.store(true, std::memory_order_release);
    // Close now, not at `stop`: a primary waiting on its standby would wait on a silent link.
    link_->close();
}

bool StandbyReplica::send(ReplicationMessage type,
                          std::int64_t sequence,
                          std::span<const std::byte> payload) {
    std::array<std::byte, kReplicationHeaderBytes> header{};
    encode_replication_header(
        ReplicationHeader{.type = type,
                          .sequence = sequence,
                          .epoch = config_.epoch,
                          .payload = static_cast<std::uint32_t>(payload.size())},
        header.data());
    const std::lock_guard lock{send_mutex_};
    if (!send_sealed(*link_, session_.out, header, payload, sealed_)) {
        return false;
    }
    if (type == ReplicationMessage::ACK) {
        acks_.fetch_add(1, std::memory_order_relaxed);
    }
    return true;
}

void StandbyReplica::start(std::unique_ptr<ReplicationLink> link) {
    if (receiver_.joinable() || failed()) {
        return;
    }
    link_ = std::move(link);
    turn_.store(Turn::NONE, std::memory_order_release);
    stop_.store(false, std::memory_order_release);
    disconnected_.store(false, std::memory_order_release);
    receiving_.store(true, std::memory_order_release);
    last_sync_ = std::chrono::steady_clock::now();
    last_snapshot_at_ = clock_->now();
    if (journal_ != nullptr && applied_.load(std::memory_order_relaxed) >= 0) {
        // From the newest snapshot, not now, so frequent restarts still take snapshots.
        std::chrono::nanoseconds age = config_.snapshot_every;
        const std::vector<std::int64_t> ids = journal_->snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
        if (!ids.empty()) {
            const std::optional<PipelinedExchangeCore::SnapshotDescriptor> newest =
                PipelinedExchangeCore::read_descriptor(*journal_, ids.back());
            if (newest.has_value()) {
                const std::chrono::nanoseconds now{
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count()};
                age = std::clamp(now - std::chrono::nanoseconds{newest->timestamp},
                                 std::chrono::nanoseconds{0},
                                 std::chrono::nanoseconds{config_.snapshot_every});
            }
        }
        last_snapshot_at_ -= std::chrono::duration_cast<std::chrono::steady_clock::duration>(age);
    }
    // Re-ack what is held: acks on the old link are lost and the primary may send nothing more.
    held_at_start_ = config_.ack == Ack::RECEIVED  ? received_.load(std::memory_order_relaxed)
                     : config_.ack == Ack::WRITTEN ? written_.load(std::memory_order_relaxed)
                                                   : synced_;
    writer_ = std::thread{[this] { journal_run(); }};
    applier_ = std::thread{[this] { apply_run(); }};
    receiver_ = std::thread{[this] { receive_run(); }};
}

void StandbyReplica::stop() {
    if (!receiver_.joinable()) {
        return;
    }
    stop_.store(true, std::memory_order_release);
    // The receiver wakes the other two as it ends.
    receiver_.join();
    writer_.join();
    applier_.join();
    if (link_ != nullptr) {
        link_->close();
        link_.reset();
    }
}

void StandbyReplica::receive_run() {
    MessageAssembler incoming;
    Greeted greeted = Greeted::LOST;
    {
        // Nothing else is sent before the greeting is over.
        const std::lock_guard lock{send_mutex_};
        greeted = greet_primary(*link_, config_.key, config_.epoch,
                                received_.load(std::memory_order_relaxed), core_->fingerprint(),
                                config_.greeting_timeout, incoming, session_, &stop_);
    }
    if (greeted == Greeted::REFUSED) {
        // Impostor or wrong key: not our failure, so greet again.
        auth_failures_.fetch_add(1, std::memory_order_relaxed);
    }
    if (greeted != Greeted::OK) {
        let_go();
        receiving_.store(false, std::memory_order_release);
        wake_all();
        return;
    }
    // A failed ack does not end the link: a later run's primary answers NEXT_RUN or NEEDS_SEED
    // and closes, and that answer must still be read.
    if (held_at_start_ >= 0) {
        static_cast<void>(send(ReplicationMessage::ACK, held_at_start_));
    }

    std::vector<std::byte> buffer(std::size_t{256} << 10);
    std::uint32_t idle = 0;
    auto heard = clock_->now();
    // Bytes that arrived with the challenge come first.
    bool held = incoming.buffered() > 0;
    while (!stop_.load(std::memory_order_acquire) && !failed()) {
        const std::ptrdiff_t got = held ? 0 : link_->receive(buffer);
        if (got < 0) {
            let_go();
            break;
        }
        if (got == 0 && !held) {
            if (config_.silence.count() > 0 && (idle & 0xFF) == 0
                && clock_->now() - heard >= config_.silence) {
                let_go();
                break;
            }
            ++idle;
            if (idle < 2'000) {
#if defined(__x86_64__)
                __builtin_ia32_pause();
#endif
            } else if (idle < 20'000) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds{20});
            }
            continue;
        }
        idle = 0;
        heard = clock_->now();
        heard_.store(heard_.load(std::memory_order_relaxed) + 1, std::memory_order_release);
        if (!held) {
            incoming.feed({buffer.data(), static_cast<std::size_t>(got)});
        }
        held = false;

        bool advanced = false;
        bool forged = false;
        bool stop_receiving = false;
        ReplicationHeader header;
        std::span<const std::byte> payload;
        for (;;) {
            const MessageAssembler::Next next = incoming.next(header, payload);
            if (next == MessageAssembler::Next::NEED_MORE) {
                break;
            }
            if (next == MessageAssembler::Next::DAMAGED) {
                fail("replication: a damaged message header");
                break;
            }
            if (session_.in.active()
                && !session_.in.open(incoming.header_bytes(), payload, incoming.trailer())) {
                // Forged or reordered: drop the link and greet again; earlier messages were proved.
                auth_failures_.fetch_add(1, std::memory_order_relaxed);
                forged = true;
                break;
            }
            if (header.type == ReplicationMessage::NEEDS_SEED) {
                turn_to(Turn::SEED, "the primary cannot bring it up to date from what it holds");
                break;
            }
            if (header.type == ReplicationMessage::NEXT_RUN && header.epoch > config_.epoch) {
                // Checked on the applier's thread after everything received; the link then goes.
                std::vector<std::byte> body(8 + payload.size());
                for (std::size_t i = 0; i < 8; ++i) {
                    body[i] = static_cast<std::byte>(header.epoch >> (8 * i));
                }
                std::ranges::copy(payload, body.begin() + 8);
                {
                    const std::lock_guard lock{queue_mutex_};
                    apply_queue_.push_back(Item{.type = header.type,
                                                .sequence = header.sequence,
                                                .payload = std::move(body)});
                }
                apply_ready_.notify_one();
                stop_receiving = true;
                break;
            }
            if (header.epoch != config_.epoch) {
                fail("replication: a message of another epoch");
                break;
            }
            if (header.type == ReplicationMessage::FRAME) {
                const std::int64_t last = received_.load(std::memory_order_relaxed);
                if (header.sequence <= last) {
                    fail("replication: a frame that does not follow the last");
                    break;
                }
                if (!payload.empty() && !journal_frame_intact(payload)) {
                    fail("replication: a frame whose checksums do not hold");
                    break;
                }
                {
                    std::vector<std::byte> to_apply(payload.begin(), payload.end());
                    std::vector<std::byte> to_write(payload.begin(), payload.end());
                    std::unique_lock lock{queue_mutex_};
                    // Wait for room without reading the link, so back-pressure reaches the primary.
                    const std::size_t size = payload.size();
                    const auto fits = [&] {
                        return (apply_queue_.empty() || apply_bytes_ + size <= config_.queue_bytes)
                               && (write_queue_.empty()
                                   || write_bytes_ + size <= config_.queue_bytes);
                    };
                    if (!fits()) {
                        held_back_.fetch_add(1, std::memory_order_relaxed);
                        apply_ready_.notify_one();
                        write_ready_.notify_one();
                        while (!fits() && !stop_.load(std::memory_order_acquire) && !failed()) {
                            room_.wait_for(lock, config_.sync_every);
                            // Our slowness, not the primary's silence: count it as heard.
                            heard_.store(heard_.load(std::memory_order_relaxed) + 1,
                                         std::memory_order_release);
                        }
                        if (!fits()) {
                            break;
                        }
                    }
                    apply_queue_.push_back(Item{.type = header.type,
                                                .sequence = header.sequence,
                                                .payload = std::move(to_apply)});
                    write_queue_.push_back(Item{.type = header.type,
                                                .sequence = header.sequence,
                                                .payload = std::move(to_write)});
                    apply_bytes_ += size;
                    write_bytes_ += size;
                }
                frames_.fetch_add(1, std::memory_order_relaxed);
                bytes_.fetch_add(kReplicationHeaderBytes + payload.size(),
                                 std::memory_order_relaxed);
                received_.store(header.sequence, std::memory_order_release);
                advanced = true;
            } else if (header.type == ReplicationMessage::FETCH) {
                if (!send_fetched(header.sequence)) {
                    let_go();
                    break;
                }
            } else if (header.type == ReplicationMessage::PROBE
                       || header.type == ReplicationMessage::MARK
                       || header.type == ReplicationMessage::REACHED
                       || header.type == ReplicationMessage::HANDOVER) {
                std::vector<std::byte> body(payload.begin(), payload.end());
                {
                    const std::lock_guard lock{queue_mutex_};
                    apply_queue_.push_back(Item{.type = header.type,
                                                .sequence = header.sequence,
                                                .payload = std::move(body)});
                }
                apply_ready_.notify_one();
            }
        }
        if (failed() || turn() != Turn::NONE || stop_receiving) {
            break;
        }
        if (forged) {
            let_go();
            break;
        }
        apply_ready_.notify_one();
        write_ready_.notify_one();
        if (advanced && config_.ack == Ack::RECEIVED
            && !send(ReplicationMessage::ACK, received_.load(std::memory_order_relaxed))) {
            let_go();
            break;
        }
    }
    receiving_.store(false, std::memory_order_release);
    wake_all();
}

bool StandbyReplica::take_snapshot() {
    // Runs on the applier's thread at a group boundary, so the core holds no part of a group.
    last_snapshot_at_ = clock_->now();
    const std::int64_t sequence = core_->replayed();
    if (sequence < 0 || sequence == last_snapshot_.load(std::memory_order_relaxed)
        || journal_->exists(sequence, SnapshotModule::DESCRIPTOR, 0)) {
        return true;
    }
    // Drop a crash-truncated snapshot of this id: parts are created exclusively.
    static_cast<void>(journal_->drop_snapshot(sequence));
    const std::int64_t wall = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();
    const auto began = std::chrono::steady_clock::now();
    if (!core_->snapshot_stopped(*journal_, sequence, wall)) {
        fail("replication: the standby's snapshot could not be written");
        return false;
    }
    snapshot_nanos_.fetch_add(
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                       std::chrono::steady_clock::now() - began)
                                       .count()),
        std::memory_order_relaxed);
    snapshots_.fetch_add(1, std::memory_order_relaxed);
    last_snapshot_.store(sequence, std::memory_order_relaxed);
    retain();
    return true;
}

void StandbyReplica::retain() {
    if (config_.keep_snapshots == 0) {
        return;
    }
    // A failed delete costs only disk; it is retried after the next snapshot.
    std::vector<std::int64_t> kept = journal_->snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    while (kept.size() > config_.keep_snapshots) {
        if (journal_->drop_snapshot(kept.front())) {
            snapshots_dropped_.fetch_add(1, std::memory_order_relaxed);
        }
        kept.erase(kept.begin());
    }
    if (kept.empty()) {
        return;
    }
    // Id equals sequence except a promoted run's first snapshot (id 0, sequence -1).
    std::int64_t oldest = kept.front();
    if (const auto descriptor = PipelinedExchangeCore::read_descriptor(*journal_, oldest)) {
        oldest = descriptor->sequence;
    }
    for (const std::int64_t id : journal_->snapshot_ids(SnapshotModule::RISK_ENGINE, 0)) {
        if (id < kept.front()) {
            static_cast<void>(journal_->drop_snapshot(id));
        }
    }
    if (const std::optional<std::int64_t> base = journal_->journal_base_now()) {
        partitions_dropped_.fetch_add(drop_journal_before(*journal_, *base, oldest),
                                      std::memory_order_relaxed);
    }
    if (receiving_.load(std::memory_order_acquire) && !send(ReplicationMessage::RETAIN, oldest)) {
        let_go();
    }
}

std::optional<std::int64_t> StandbyReplica::restore(PipelinedExchangeCore& core,
                                                    SnapshotStorage& store,
                                                    std::int64_t base) {
    // A crash-truncated snapshot has no descriptor and is not listed; a damaged part fails to load.
    std::vector<std::int64_t> ids = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    bool loaded = ids.empty();
    for (auto id = ids.rbegin(); id != ids.rend() && !loaded; ++id) {
        loaded = core.recover_stopped(store, *id).has_value();
    }
    if (!loaded || !core.replay_journal_after(store, base)) {
        return std::nullopt;
    }
    // HELLO acknowledges what was replayed, which the previous process may not have synced.
    if (!store.sync_journal_parts(base)) {
        const std::error_code why = store.journal_error();
        throw std::system_error{why ? why : std::make_error_code(std::errc::io_error),
                                "replication: the standby's journal of base " + std::to_string(base)
                                    + " could not be synced"};
    }
    return core.replayed();
}

bool StandbyReplica::sync_now() {
    if (journal_ != nullptr && unsynced_) {
        if (!journal_->sync_journal()) {
            fail("replication: the standby's journal could not be synced");
            return false;
        }
        syncs_.fetch_add(1, std::memory_order_relaxed);
    }
    unsynced_ = false;
    last_sync_ = std::chrono::steady_clock::now();
    const std::int64_t written = written_.load(std::memory_order_relaxed);
    if (config_.ack == Ack::DURABLE && written > synced_) {
        if (!send(ReplicationMessage::ACK, written)) {
            let_go();
        }
    }
    synced_ = written;
    return true;
}

bool StandbyReplica::send_fetched(std::int64_t from) {
    // Wait until everything received is written: frames are read back from the journal.
    while (written_.load(std::memory_order_acquire) < received_.load(std::memory_order_acquire)
           && !stop_.load(std::memory_order_acquire) && !failed()) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    std::int64_t last = from;
    if (journal_ != nullptr) {
        // A standby journals every run against base 0.
        JournalReader reader{*journal_, 0};
        if (reader.seek(from)) {
            JournalReader::Frame frame;
            while (reader.next(frame) == JournalReader::Next::FRAME) {
                if (frame.last <= last) {
                    continue;
                }
                if (!send(ReplicationMessage::FRAME, frame.last, frame.bytes)) {
                    return false;
                }
                last = frame.last;
            }
        }
    }
    return send(ReplicationMessage::FETCHED, last);
}

void StandbyReplica::journal_run() {
    // Whole queue per turn, one sync and one ack: a sync per frame fell behind on small frames.
    std::deque<Item> batch;
    for (;;) {
        {
            std::unique_lock lock{queue_mutex_};
            if (write_queue_.empty()) {
                // Idle: sync, and in DURABLE mode acknowledge empty frames too.
                lock.unlock();
                if ((unsynced_ || written_.load(std::memory_order_relaxed) > synced_)
                    && !sync_now()) {
                    return;
                }
                lock.lock();
                if (write_queue_.empty()) {
                    if (failed() || !receiving_.load(std::memory_order_acquire)) {
                        return;
                    }
                    write_ready_.wait_for(lock, config_.sync_every);
                    continue;
                }
            }
            batch.swap(write_queue_);
        }

        // The batch stays counted against the queue until written, so back-pressure covers it.
        std::size_t bytes = 0;
        for (const Item& item : batch) {
            if (!item.payload.empty()) {
                if (journal_ != nullptr && !journal_->append_journal_unsynced(item.payload)) {
                    fail("replication: the standby's journal could not be written");
                    return;
                }
                unsynced_ = true;
            }
            bytes += item.payload.size();
            written_.store(item.sequence, std::memory_order_release);
        }
        const std::int64_t last = batch.back().sequence;
        batch.clear();
        {
            const std::lock_guard lock{queue_mutex_};
            write_bytes_ -= bytes;
        }
        room_.notify_one();
        if (config_.ack == Ack::WRITTEN && !send(ReplicationMessage::ACK, last)) {
            let_go();
        }
        if (std::chrono::steady_clock::now() - last_sync_ >= config_.sync_every && !sync_now()) {
            return;
        }
    }
}

void StandbyReplica::take_mark(std::int64_t sequence) {
    core_->settle_replay();
    marks_.emplace_back(sequence, core_->state_hash_stopped());
    while (marks_.size() > kMarksKept) {
        marks_.pop_front();
    }
    mark_ = -1;
}

void StandbyReplica::apply_run() {
    for (;;) {
        Item item;
        {
            std::unique_lock lock{queue_mutex_};
            while (apply_queue_.empty()) {
                if (failed() || !receiving_.load(std::memory_order_acquire)) {
                    return;
                }
                // Bounded, so a lost wake-up costs one interval, not the thread.
                apply_ready_.wait_for(lock, config_.sync_every);
            }
            item = std::move(apply_queue_.front());
            apply_queue_.pop_front();
            if (item.type == ReplicationMessage::FRAME) {
                apply_bytes_ -= item.payload.size(); // probes are not counted
            }
        }
        room_.notify_one();

        if (item.type == ReplicationMessage::FRAME) {
            // A due snapshot waits for the first group boundary inside a frame.
            const bool due = journal_ != nullptr && config_.snapshot_every.count() > 0
                             && clock_->now() - last_snapshot_at_ >= config_.snapshot_every;
            const PipelinedExchangeCore::GroupBoundary boundary = [this] {
                return take_snapshot();
            };
            const std::int64_t mark = mark_;
            if (!item.payload.empty()
                && !core_->apply_journal_frame(
                    item.payload, due ? boundary : PipelinedExchangeCore::GroupBoundary{}, mark,
                    [this, mark] { take_mark(mark); })) {
                if (!failed()) {
                    fail("replication: a frame the standby's core could not apply");
                }
                return;
            }
            applied_.store(item.sequence, std::memory_order_release);
            if (mark_ >= 0 && item.sequence >= mark_) {
                take_mark(mark_); // nothing past the mark was journaled
            }
        } else if (item.type == ReplicationMessage::MARK) {
            const std::int64_t applied = applied_.load(std::memory_order_relaxed);
            if (applied == item.sequence) {
                take_mark(item.sequence);
            } else if (applied < item.sequence) {
                mark_ = item.sequence;
            } // else a frame past it came first: the probe is answered unmarked
        } else if (item.type == ReplicationMessage::REACHED) {
            // Every frame before the mark is applied and nothing past it came yet.
            if (mark_ == item.sequence) {
                take_mark(mark_);
            }
        } else if (item.type == ReplicationMessage::NEXT_RUN) {
            const auto get = [&](std::size_t at) {
                std::uint64_t value = 0;
                for (std::size_t i = 0; i < 8; ++i) {
                    value |= static_cast<std::uint64_t>(item.payload[at + i]) << (8 * i);
                }
                return value;
            };
            const std::uint64_t epoch = item.payload.size() >= 16 ? get(0) : 0;
            const std::uint64_t began_from = item.payload.size() >= 16 ? get(8) : 0;
            const std::optional<StateHashReport> theirs =
                item.payload.size() >= 16
                    ? deserialize_state_hash(std::span<const std::byte>{item.payload}.subspan(16))
                    : std::nullopt;
            next_epoch_.store(epoch, std::memory_order_release);
            // Compare the last record, not frame: a queries-only frame holds no record.
            if (began_from != config_.epoch || core_->replayed() != item.sequence) {
                turn_to(Turn::SEED, "the next run began from another point than it holds");
            } else {
                // The run ended there: its last group is whole.
                core_->settle_replay();
                if (!theirs.has_value() || theirs->hashes != core_->state_hash_stopped().hashes) {
                    turn_to(Turn::SEED, "the next run began from another state than it holds");
                } else {
                    turn_to(Turn::NEXT_RUN);
                }
            }
        } else if (item.type == ReplicationMessage::HANDOVER) {
            if (applied_.load(std::memory_order_relaxed) >= item.sequence) {
                turn_to(Turn::PROMOTE);
            } else {
                fail("replication: a handover at a sequence the standby does not hold");
            }
            return;
        } else if (item.type == ReplicationMessage::PROBE) {
            const auto taken = std::ranges::find(marks_, item.sequence,
                                                 &std::pair<std::int64_t, StateHashReport>::first);
            std::vector<std::byte> body;
            if (taken == marks_.end()) {
                skipped_.fetch_add(1, std::memory_order_relaxed);
            } else {
                const std::optional<StateHashReport> theirs = deserialize_state_hash(item.payload);
                if (theirs.has_value() && theirs->hashes == taken->second.hashes) {
                    matched_.fetch_add(1, std::memory_order_relaxed);
                } else {
                    mismatched_.fetch_add(1, std::memory_order_relaxed);
                }
                body = serialize(taken->second);
            }
            if (!send(ReplicationMessage::PROBE_RESULT, item.sequence, body)) {
                let_go();
            }
        }
    }
}

} // namespace oeme::core
