// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/persistence/journal_flusher.hpp"

#include "oeme/core/disruptor/sequencer.hpp"

#include <chrono>
#include <cstring>

namespace oeme::core {

JournalFlusher::JournalFlusher(SnapshotStorage* const* storage,
                               MultiProducerSequencer& sequencer,
                               const Config& config)
    : storage_{storage},
      sequencer_{&sequencer},
      slots_(config.slots),
      mask_{config.slots - 1},
      compressors_{config.compressors},
      compress_threshold_{config.compress_threshold},
      has_follower_{config.followed},
      linger_ns_{config.compressors != 0 ? std::int64_t{config.linger.count()} : 0},
      linger_bytes_{config.linger_bytes},
      record_bytes_{config.record_bytes} {
    const std::size_t frame =
        compressors_ != 0 ? BlockSealer::frame_capacity(config.record_bytes) : config.record_bytes;
    for (Slot& slot : slots_) {
        slot.data = std::make_unique_for_overwrite<std::byte[]>(frame);
        slot.capacity = frame;
        if (compressors_ != 0) {
            slot.records = std::make_unique_for_overwrite<std::byte[]>(config.record_bytes);
            slot.records_capacity = config.record_bytes;
        }
    }
}

JournalFlusher::~JournalFlusher() {
    stop();
}

void JournalFlusher::start() {
    if (thread_.joinable()) {
        return;
    }
    stopping_.store(false, std::memory_order_release);
    failed_.store(false, std::memory_order_release);
    writer_done_.store(false, std::memory_order_release);
    thread_ = std::thread{[this] { run(); }};
    syncer_ = std::thread{[this] { sync_run(); }};
    for (std::size_t i = 0; i < compressors_; ++i) {
        workers_.emplace_back([this] { compress_run(); });
    }
}

void JournalFlusher::stop() {
    if (!thread_.joinable()) {
        return;
    }
    stopping_.store(true, std::memory_order_release);
    // Join order: the flusher needs the compressors' last blocks, the syncer the flusher's.
    for (std::thread& worker : workers_) {
        worker.join();
    }
    workers_.clear();
    thread_.join();
    if (syncer_.joinable()) { // a start may have failed between the two threads
        syncer_.join();
    }
}

void JournalFlusher::relax() noexcept {
#if defined(__x86_64__)
    __builtin_ia32_pause();
#else
    std::this_thread::yield();
#endif
}

void JournalFlusher::fail() noexcept {
    // Halt before raising the flag, so whoever sees `failed()` is already refused.
    sequencer_->halt();
    failed_.store(true, std::memory_order_release);
}

std::uint64_t JournalFlusher::finished(std::uint64_t from) const noexcept {
    const std::uint64_t tail = tail_.load(std::memory_order_acquire);
    std::uint64_t end = from;
    while (end != tail && slots_[end & mask_].ready.load(std::memory_order_acquire) == end + 1) {
        ++end;
    }
    return end;
}

JournalFlusher::Block JournalFlusher::block(std::uint64_t at) const noexcept {
    const Slot& slot = slots_[at & mask_];
    return Block{.frame = {slot.data.get(), slot.size}, .sequence = slot.sequence};
}

bool JournalFlusher::wait_for_room(std::uint64_t tail) {
    std::uint32_t spins = 0;
    const auto freed = [this] {
        const std::uint64_t head = head_.load(std::memory_order_acquire);
        return has_follower_ ? std::min(head, followed_.load(std::memory_order_acquire)) : head;
    };
    while (tail - freed() >= slots_.size()) {
        if (failed()) {
            return false;
        }
        if (++spins < 512) {
            relax();
        } else {
            std::this_thread::yield();
        }
    }
    return !failed();
}

namespace {

std::int64_t steady_ns() noexcept {
    return std::int64_t{std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count()};
}

} // namespace

void JournalFlusher::publish(std::uint64_t tail, Slot& slot, std::int64_t sequence) {
    slot.sequence = sequence;
    if (linger_ns_ != 0) {
        slot.handed_ns.store(steady_ns(), std::memory_order_relaxed);
    }
    tail_.store(tail + 1, std::memory_order_release);
}

bool JournalFlusher::submit(std::span<const std::byte> block, std::int64_t sequence) {
    const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
    if (!wait_for_room(tail)) {
        return false;
    }
    Slot& slot = slots_[tail & mask_];
    if (block.size() > slot.capacity) {
        slot.data = std::make_unique_for_overwrite<std::byte[]>(block.size());
        slot.capacity = block.size();
    }
    if (!block.empty()) {
        std::memcpy(slot.data.get(), block.data(), block.size());
    }
    slot.size = block.size();
    // Relaxed: the release store of `tail_` in `publish` orders it.
    slot.ready.store(tail + 1, std::memory_order_relaxed);
    publish(tail, slot, sequence);
    return true;
}

bool JournalFlusher::submit_records(std::span<const std::byte> records, std::int64_t sequence) {
    const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
    if (!wait_for_room(tail)) {
        return false;
    }
    Slot& slot = slots_[tail & mask_];
    if (records.size() > slot.records_capacity) {
        slot.records = std::make_unique_for_overwrite<std::byte[]>(records.size());
        slot.records_capacity = records.size();
    }
    const std::size_t frame = BlockSealer::frame_capacity(records.size());
    if (frame > slot.capacity) {
        slot.data = std::make_unique_for_overwrite<std::byte[]>(frame);
        slot.capacity = frame;
    }
    if (!records.empty()) {
        std::memcpy(slot.records.get(), records.data(), records.size());
    }
    slot.records_size.store(records.size(), std::memory_order_relaxed);
    publish(tail, slot, sequence);
    return true;
}

bool JournalFlusher::drain() {
    // Synced, not only written: the caller needs the store quiet.
    while (synced_.load(std::memory_order_acquire) != tail_.load(std::memory_order_relaxed)) {
        if (failed()) {
            return false;
        }
        std::this_thread::yield();
    }
    return !failed();
}

void JournalFlusher::seal_run(std::uint64_t from,
                              std::uint64_t end,
                              BlockSealer& sealer,
                              std::vector<std::byte>& merged) {
    Slot& last = slots_[(end - 1) & mask_];
    if (end - from == 1) {
        const std::size_t records = last.records_size.load(std::memory_order_relaxed);
        last.size = records == 0 ? 0
                                 : sealer.seal({last.records.get(), records}, last.data.get(),
                                               last.capacity);
        last.ready.store(end, std::memory_order_release);
        return;
    }
    std::size_t total = 0;
    for (std::uint64_t at = from; at != end; ++at) {
        const Slot& slot = slots_[at & mask_];
        const std::size_t records = slot.records_size.load(std::memory_order_relaxed);
        if (records != 0) {
            std::memcpy(merged.data() + total, slot.records.get(), records);
            total += records;
        }
    }
    last.size =
        total == 0 ? 0 : sealer.seal({merged.data(), total}, last.data.get(), last.capacity);
    // The last first: whoever sees an earlier block ready also sees the frame holding its records.
    last.ready.store(end, std::memory_order_release);
    for (std::uint64_t at = from; at + 1 != end; ++at) {
        Slot& slot = slots_[at & mask_];
        slot.size = 0;
        slot.sequence = kMerged;
        slot.ready.store(at + 1, std::memory_order_release);
    }
}

void JournalFlusher::compress_run() {
    BlockSealer sealer{compress_threshold_};
    std::vector<std::byte> merged(linger_ns_ != 0 ? record_bytes_ : 0);
    std::uint32_t idle = 0;
    for (;;) {
        std::uint64_t ticket = claim_.load(std::memory_order_relaxed);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        if (ticket < tail) {
            // The run is read before the claim; if the claim fails, what was read is discarded.
            std::uint64_t end = ticket + 1;
            if (linger_ns_ != 0) {
                const auto records = [this](std::uint64_t at) {
                    return slots_[at & mask_].records_size.load(std::memory_order_relaxed);
                };
                std::size_t total = records(ticket);
                while (end != tail && total + records(end) <= merged.size()) {
                    total += records(end);
                    ++end;
                }
                if (total > merged.size()) {
                    end = ticket + 1;
                } else if (total < linger_bytes_ && !stopping_.load(std::memory_order_relaxed)
                           && tail - head_.load(std::memory_order_relaxed) < slots_.size()
                           && steady_ns()
                                      - slots_[ticket & mask_].handed_ns.load(
                                          std::memory_order_relaxed)
                                  < linger_ns_) {
                    // Young and small: wait for more, unless every slot is taken and nothing
                    // more can come.
                    relax();
                    continue;
                }
            }
            if (!claim_.compare_exchange_weak(ticket, end, std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
                continue;
            }
            idle = 0;
            seal_run(ticket, end, sealer, merged);
            continue;
        }
        if (failed()
            || (stopping_.load(std::memory_order_acquire)
                && ticket >= tail_.load(std::memory_order_acquire))) {
            return;
        }
        ++idle;
        if (idle < 2'000) {
            relax();
        } else if (idle < 4'000) {
            std::this_thread::yield();
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds{20});
        }
    }
}

namespace {

void idle_wait(std::uint32_t& idle) {
    ++idle;
    if (idle < 2'000) {
#if defined(__x86_64__)
        __builtin_ia32_pause();
#else
        std::this_thread::yield();
#endif
    } else if (idle < 4'000) {
        std::this_thread::yield();
    } else {
        std::this_thread::sleep_for(std::chrono::microseconds{20});
    }
}

std::uint64_t nanos_between(std::chrono::steady_clock::time_point from,
                            std::chrono::steady_clock::time_point to) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(to - from).count());
}

} // namespace

void JournalFlusher::run() {
    std::uint32_t idle = 0;
    for (;;) {
        if (failed()) {
            break;
        }
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        // A block still being compressed ends the group, keeping the journal in order.
        std::uint64_t end = head;
        while (end != tail
               && slots_[end & mask_].ready.load(std::memory_order_acquire) == end + 1) {
            ++end;
        }
        if (end == head) {
            if (head == tail && stopping_.load(std::memory_order_acquire)
                && tail_.load(std::memory_order_acquire) == head) {
                break;
            }
            idle_wait(idle);
            continue;
        }
        idle = 0;

        SnapshotStorage& storage = **storage_;
        const auto began = std::chrono::steady_clock::now();
        std::uint64_t group_bytes = 0;
        bool wrote_all = true;
        for (std::uint64_t at = head; at != end && wrote_all; ++at) {
            const Slot& slot = slots_[at & mask_];
            wrote_all =
                slot.size == 0 || storage.append_journal_unsynced({slot.data.get(), slot.size});
            group_bytes += slot.size;
        }
        if (!wrote_all) {
            fail();
            break;
        }
        write_ns_.fetch_add(nanos_between(began, std::chrono::steady_clock::now()),
                            std::memory_order_relaxed);
        bytes_.fetch_add(group_bytes, std::memory_order_relaxed);
        // Stored before `written_` and read before the slots are released; merged blocks carry
        // no sequence.
        for (std::uint64_t at = end; at != head; --at) {
            const std::int64_t sequence = slots_[(at - 1) & mask_].sequence;
            if (sequence != kMerged) {
                written_sequence_.store(sequence, std::memory_order_release);
                break;
            }
        }
        written_.store(end, std::memory_order_release);
        // The slots are free once written: the page cache holds the blocks.
        head_.store(end, std::memory_order_release);
    }
    writer_done_.store(true, std::memory_order_release);
}

void JournalFlusher::sync_run() {
    std::uint32_t idle = 0;
    for (;;) {
        if (failed()) {
            return;
        }
        const std::uint64_t written = written_.load(std::memory_order_acquire);
        const std::uint64_t synced = synced_.load(std::memory_order_relaxed);
        if (written == synced) {
            if (writer_done_.load(std::memory_order_acquire)
                && written_.load(std::memory_order_acquire) == synced) {
                return;
            }
            idle_wait(idle);
            continue;
        }
        idle = 0;
        // The blocks this sequence names were written before it was stored, so before
        // the sync starts; it may name blocks past `written`, which the sync covers too.
        const std::int64_t sequence = written_sequence_.load(std::memory_order_relaxed);
        if (sequence <= durable_.get()) {
            synced_.store(written, std::memory_order_release);
            continue;
        }
        const auto began = std::chrono::steady_clock::now();
        if (!(**storage_).sync_journal()) {
            fail();
            return;
        }
        const std::uint64_t took = nanos_between(began, std::chrono::steady_clock::now());
        sync_ns_.fetch_add(took, std::memory_order_relaxed);
        sync_histogram_.record(static_cast<std::int64_t>(took));
        syncs_.fetch_add(1, std::memory_order_relaxed);
        blocks_.fetch_add(written - synced, std::memory_order_relaxed);
        durable_.set(sequence);
        synced_.store(written, std::memory_order_release);
        sequencer_->signal_all_when_blocking();
    }
}

} // namespace oeme::core
