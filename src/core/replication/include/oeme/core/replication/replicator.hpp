// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/persistence/journal_flusher.hpp"
#include "oeme/core/replication/peer_auth.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/replication/seed.hpp"
#include "oeme/core/api/reports.hpp"
#include "oeme/core/disruptor/sequence.hpp"

#include <atomic>

#include "oeme/core/common/live_histogram.hpp"
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace oeme::core {

class MultiProducerSequencer;

class Replicator {
public:
    struct Config {
        std::size_t retained_bytes = std::size_t{256} << 20;
        std::size_t retained_messages = std::size_t{1} << 18;
        std::uint64_t epoch = 0;
        std::uint64_t fingerprint = 0;
        std::chrono::milliseconds hello_timeout{2'000};
        enum class OnLoss { WAIT, DEGRADE };
        OnLoss on_loss = OnLoss::WAIT;
        std::chrono::milliseconds loss_timeout{1'000};
        std::chrono::milliseconds heartbeat_every{10};
        const ReplicationClock* clock = nullptr;
        PeerKey key{};
    };

    Replicator(JournalFlusher& flusher, MultiProducerSequencer& sequencer, const Config& config);
    ~Replicator();
    Replicator(const Replicator&) = delete;
    Replicator& operator=(const Replicator&) = delete;

    void set_endpoint(ReplicationEndpoint& endpoint) noexcept { endpoint_ = &endpoint; }
    [[nodiscard]] bool has_endpoint() const noexcept { return endpoint_ != nullptr; }

    /// Acked by the standby; while degraded, also what was answered alone.
    [[nodiscard]] Sequence& replicated() noexcept { return replicated_; }

    void set_origin(std::int64_t sequence) noexcept;

    void set_peer_key(const PeerKey& key) { config_.key = key; }

    void set_epoch(std::uint64_t epoch) noexcept {
        config_.epoch = epoch;
        epoch_seen_.store(epoch, std::memory_order_relaxed);
    }

    void set_lease(const std::atomic<std::int64_t>& until) noexcept { lease_ = &until; }

    void fence(const char* why) noexcept { fence_.store(why, std::memory_order_release); }

    /// Past `until` the replicator goes quiet, so the standby asks the witness for the role.
    void set_progress(const std::atomic<std::int64_t>& until) noexcept { progress_ = &until; }

    /// Idle rounds too: the lease keeper's proof that the loop turns.
    [[nodiscard]] std::uint64_t rounds() const noexcept {
        return rounds_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] bool looping() const noexcept { return looping_.load(std::memory_order_acquire); }
    [[nodiscard]] bool quiet() const noexcept {
        return quiet_seen_.load(std::memory_order_acquire);
    }

    void set_journal(SnapshotStorage* store) noexcept { journal_ = store; }

    struct PreviousRun {
        std::uint64_t epoch = 0;
        std::int64_t last = -1;
        std::vector<std::byte> hash;
    };
    void set_previous_run(PreviousRun previous) { previous_ = std::move(previous); }

    /// Called on the replicator's thread.
    using SeedSource = std::function<std::optional<SeedSnapshot>()>;
    void set_seed_source(SeedSource source) { seed_source_ = std::move(source); }

    /// Any thread; from then on a standby away is not a failure.
    [[nodiscard]] bool handover(std::int64_t last);
    /// A link that carried HANDOVER went and no standby greeted for `kHandoverGrace`: one that took
    /// it never greets again. Any thread.
    [[nodiscard]] bool handover_taken() const noexcept {
        return handover_taken_.load(std::memory_order_acquire);
    }
    static constexpr std::chrono::milliseconds kHandoverGrace{200};

    void start();
    /// A missing standby now fails the core instead of being waited for, so `stop` returns.
    void stopping() noexcept { stopping_.store(true, std::memory_order_release); }
    /// Before the last snapshot: under DEGRADE the primary still goes on alone until `stopping`.
    void will_stop() noexcept {
        if (config_.on_loss == Config::OnLoss::WAIT) {
            stopping();
        }
    }
    /// After the flusher has stopped.
    void stop();
    [[nodiscard]] std::thread& thread() noexcept { return thread_; }

    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }
    [[nodiscard]] std::string failure() const;

    [[nodiscard]] bool connected() const noexcept {
        return connected_.load(std::memory_order_acquire);
    }
    [[nodiscard]] bool degraded() const noexcept {
        return degraded_.load(std::memory_order_acquire);
    }
    /// Unlike `replicated`, never passed while degraded.
    [[nodiscard]] std::int64_t acknowledged() const noexcept {
        return acked_seen_.load(std::memory_order_acquire);
    }
    [[nodiscard]] bool standby_whole() const noexcept {
        // `replicated` first: an ack is published before the sequence it moves, so the ack read
        // after it is never older.
        const std::int64_t answered = replicated_.get();
        return !degraded() && acknowledged() >= answered;
    }
    [[nodiscard]] bool held_by_standby() const noexcept {
        return held_seen_.load(std::memory_order_acquire);
    }

    /// Call from the thread about to publish `sequence`, before it does: no frame past it exists.
    void mark(std::int64_t sequence) noexcept {
        mark_request_.store(sequence, std::memory_order_release);
    }
    void reached(std::int64_t sequence) noexcept {
        reach_block_.store(flusher_->handed_over(), std::memory_order_relaxed);
        reach_request_.store(sequence, std::memory_order_release);
    }

    struct ProbeAnswer {
        bool answered = false;
        std::optional<StateHashReport> standby;
    };
    [[nodiscard]] ProbeAnswer probe(std::int64_t sequence,
                                    const StateHashReport& primary,
                                    std::chrono::milliseconds wait);

    struct Counters {
        std::uint64_t messages = 0;
        std::uint64_t bytes = 0;
        std::uint64_t resent = 0;
        std::uint64_t connections = 0;
        std::uint64_t acks = 0;
        std::uint64_t stalls = 0;
        std::uint64_t degradations = 0;
        std::uint64_t evicted = 0;
        std::uint64_t from_journal = 0;
        std::uint64_t refused = 0;
        std::uint64_t partitions_dropped = 0;
        std::uint64_t retains = 0;
        std::uint64_t broken = 0;
        std::uint64_t auth_failures = 0;
        std::uint64_t quiets = 0;
        std::uint64_t next_runs = 0;
        std::uint64_t seeds_needed = 0;
        std::uint64_t seeds = 0;
        std::int64_t acked = -1;
        std::uint64_t epoch = 0;
        std::uint64_t ack_samples = 0;
        std::uint64_t ack_nanos = 0;
        std::uint64_t ack_max_nanos = 0;
    };
    [[nodiscard]] Counters counters() const noexcept;
    [[nodiscard]] const LiveHistogram& ack_histogram() const noexcept { return ack_histogram_; }

private:
    void run();
    void loop();
    void judge_progress() noexcept;
    /// Under WAIT while stopping, a standby owing an answer for `loss_timeout` fails the core.
    void judge_stopping() noexcept;
    /// `judge_stopping`'s own.
    std::optional<std::chrono::steady_clock::time_point> stop_owed_since_;
    std::int64_t stop_owed_acked_ = -1;
    void fail(const char* why) noexcept;
    bool take_blocks();
    bool read_acks();
    bool listen();
    bool greet(std::int64_t held);
    [[nodiscard]] std::int64_t last_retained_sequence() const noexcept;
    bool send_outbox();
    void watch_handover();
    static void relax() noexcept;
    void drop_link() noexcept;
    void watch_standby();
    bool evict_oldest() noexcept;
    bool catch_up();
    bool begin_journal(std::int64_t held);
    bool next_base();
    bool send_frame(std::int64_t sequence, std::span<const std::byte> frame);
    void send_mark();
    void send_reached();
    bool send_message(std::span<const std::byte> message);
    bool challenge(const ReplicationHeader& header, std::span<const std::byte> payload);
    bool answer_greeting(ReplicationMessage type,
                         std::int64_t sequence,
                         std::span<const std::byte> payload = {});
    void answer_earlier(std::uint64_t epoch, std::int64_t held);
    bool start_seed();
    PreviousRun previous_;
    SeedSource seed_source_;
    std::thread seeder_;
    std::atomic<bool> seeding_{false};
    std::atomic<bool> handed_over_{false};
    static constexpr std::int64_t kNoHandover = std::numeric_limits<std::int64_t>::min();
    std::atomic<std::int64_t> handover_last_{kNoHandover};
    /// The loop's own.
    bool handover_on_link_ = false;
    bool handover_left_ = false;
    std::chrono::steady_clock::time_point handover_quiet_since_{};
    std::atomic<bool> handover_taken_{false};

    SnapshotStorage* journal_ = nullptr;
    /// While set, frames go to the standby only from `catch_up`, in order, and probes wait.
    bool catching_up_ = false;
    std::unique_ptr<JournalReader> reader_;
    bool seeking_ = false;
    bool seek_refuses_ = false;
    std::vector<std::int64_t> bases_;
    std::size_t base_at_ = 0;
    std::unique_ptr<ReplicationLink> greeting_;
    MessageAssembler hello_;
    std::chrono::steady_clock::time_point hello_deadline_{};
    std::optional<Greeting> challenged_;
    MessageSeal out_seal_;
    MessageSeal in_seal_;
    std::vector<std::byte> sealed_;
    /// On a thread of its own: deleting a large file can block.
    void let_journal_go(std::int64_t sequence);
    std::thread housekeeper_;
    std::atomic<bool> housekeeping_{false};
    std::int64_t retain_from_ = -1;

    JournalFlusher* flusher_;
    MultiProducerSequencer* sequencer_;
    Config config_;
    const ReplicationClock* clock_;
    ReplicationEndpoint* endpoint_ = nullptr;

    Sequence replicated_;
    RetainedMessages retained_;
    std::unique_ptr<ReplicationLink> link_;
    MessageAssembler incoming_;
    std::vector<std::byte> receive_buffer_;

    std::uint64_t next_block_ = 0;
    std::int64_t sent_ = -1;
    std::int64_t acked_ = -1;
    std::optional<std::chrono::steady_clock::time_point> owed_since_;
    std::chrono::steady_clock::time_point last_accept_{};
    const std::atomic<std::int64_t>* lease_ = nullptr;
    std::atomic<const char*> fence_{nullptr};
    std::chrono::steady_clock::time_point last_sent_{};
    const std::atomic<std::int64_t>* progress_ = nullptr;
    /// The loop's own; `quiet_seen_` publishes it.
    bool quiet_ = false;
    std::atomic<bool> quiet_seen_{false};
    std::atomic<std::uint64_t> quiets_{0};
    std::atomic<bool> looping_{false};
    /// Read by the lease keeper every few ms: its own cache line keeps the loop's fields unshared.
    alignas(64) std::atomic<std::uint64_t> rounds_{0};
    [[nodiscard]] bool lease_held() const noexcept;
    bool beat();

    std::mutex outbox_mutex_;
    std::vector<std::vector<std::byte>> outbox_;
    std::condition_variable probe_answered_;
    std::optional<std::pair<std::int64_t, std::optional<StateHashReport>>> probe_answer_;
    std::atomic<std::int64_t> mark_request_{-1};
    std::atomic<std::int64_t> reach_request_{-1};
    std::atomic<std::uint64_t> reach_block_{0};
    /// Every block before it has its records in a taken frame (a merged block's are in the last).
    std::uint64_t frames_through_ = 0;

    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> stopping_{false};
    std::atomic<bool> failed_{false};
    std::atomic<bool> connected_{false};
    std::atomic<bool> degraded_{false};
    /// The loop's own; `held_seen_` publishes it on a change only.
    bool held_ = false;
    std::atomic<bool> held_seen_{false};
    void hold(bool held) noexcept {
        if (held != held_) {
            held_ = held;
            held_seen_.store(held, std::memory_order_release);
        }
    }
    const char* failure_ = "";

    std::atomic<std::uint64_t> messages_{0};
    std::atomic<std::uint64_t> bytes_{0};
    std::atomic<std::uint64_t> resent_{0};
    std::atomic<std::uint64_t> connections_{0};
    std::atomic<std::uint64_t> acks_{0};
    std::atomic<std::uint64_t> stalls_{0};
    std::atomic<std::uint64_t> degradations_{0};
    std::atomic<std::uint64_t> evicted_{0};
    std::atomic<std::uint64_t> from_journal_{0};
    std::atomic<std::uint64_t> refused_{0};
    std::atomic<std::uint64_t> broken_{0};
    std::atomic<std::uint64_t> auth_failures_{0};
    std::atomic<std::uint64_t> partitions_dropped_{0};
    std::atomic<std::uint64_t> retains_{0};
    std::atomic<std::uint64_t> next_runs_{0};
    std::atomic<std::uint64_t> seeds_needed_{0};
    std::atomic<std::uint64_t> seeds_{0};
    std::atomic<std::int64_t> acked_seen_{-1};
    std::atomic<std::uint64_t> epoch_seen_{0};
    std::atomic<std::uint64_t> ack_samples_{0};
    std::atomic<std::uint64_t> ack_nanos_{0};
    std::atomic<std::uint64_t> ack_max_nanos_{0};
    LiveHistogram ack_histogram_;
    std::int64_t sample_sequence_ = -1;
    std::chrono::steady_clock::time_point sample_sent_{};

    std::thread thread_;
};

} // namespace oeme::core
