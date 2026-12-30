// SPDX-License-Identifier: Apache-2.0

#pragma once

// Every lap gives the same commands the same results: each symbol's lap is one closed cycle whose
// restore returns its book to the standing book it began with.

#include "workload.hpp"

#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace oeme::bench::tape {

/// Ids below this are the standing books'. A lap writes `kFirstLapId + N + position`, or
/// `kFirstLapId + position` for an order placed in the lap before; the player adds `lap * N`.
inline constexpr std::int64_t kFirstLapId = std::int64_t{1} << 40;

/// Bumped whenever generation changes what a tape holds; part of a tape's name.
inline constexpr std::uint32_t kGeneratorVersion = 1;

inline constexpr std::size_t kFrameCommands = 2'048;

struct TapeSpec {
    WorkloadConfig workload;
    std::uint64_t seed = 0x7A9E;
    std::int64_t commands = 0;
    double standing_share = 0.5;
};

[[nodiscard]] std::string refusal(const TapeSpec& spec);

[[nodiscard]] std::uint64_t spec_hash(const TapeSpec& spec);

[[nodiscard]] std::string file_name(const TapeSpec& spec);

[[nodiscard]] std::int64_t restore_step(const WorkloadConfig& workload);

struct StandingOrder {
    std::int64_t id = 0;
    std::int64_t uid = 0;
    std::int64_t price = 0;
    std::int64_t size = 0;
    std::int64_t reserve = 0;
    core::OrderAction action = core::OrderAction::ASK;
};

class StandingBooks {
public:
    explicit StandingBooks(const TapeSpec& spec);

    [[nodiscard]] std::span<const StandingOrder> of(std::size_t symbol) const;
    [[nodiscard]] std::size_t total() const noexcept { return orders_.size(); }
    [[nodiscard]] std::int64_t levels(std::size_t symbol) const;

    [[nodiscard]] std::vector<OrderCommand> placements(const TapeSpec& spec) const;

private:
    std::vector<StandingOrder> orders_;
    std::vector<std::size_t> first_;
};

/// Each `kBlock` of positions draws from its own stream of the seed, alike on any thread.
class Schedule {
public:
    explicit Schedule(const TapeSpec& spec);
    Schedule(std::uint64_t seed,
             std::vector<std::uint64_t> threshold,
             std::vector<std::uint32_t> alias);

    static constexpr std::int64_t kBlock = std::int64_t{1} << 16;

    void draw(std::int64_t from, std::span<std::uint32_t> out) const;

    [[nodiscard]] std::size_t symbols() const noexcept { return alias_.size(); }
    [[nodiscard]] double share(std::size_t symbol) const { return share_[symbol]; }
    [[nodiscard]] std::span<const std::uint64_t> thresholds() const noexcept { return threshold_; }
    [[nodiscard]] std::span<const std::uint32_t> aliases() const noexcept { return alias_; }

private:
    std::uint64_t seed_;
    std::vector<std::uint64_t> threshold_;
    std::vector<std::uint32_t> alias_;
    std::vector<double> share_;
};

/// Each cycle has its own phase, so only a few symbols restore at any moment.
struct Layout {
    std::vector<std::int64_t> slots;
    std::vector<std::int64_t> start;
    std::vector<std::int64_t> tail;
};

[[nodiscard]] Layout make_layout(const TapeSpec& spec, const Schedule& schedule, unsigned threads);

/// Generated against the core's own book so every outcome is known; it never cancels or moves a
/// standing order, and its taking orders lean the mid back to where the cycle began.
class CycleGenerator {
public:
    CycleGenerator(const TapeSpec& spec,
                   std::size_t symbol,
                   std::int64_t length,
                   std::span<const StandingOrder> standing);

    [[nodiscard]] OrderCommand next(std::int64_t position, bool tail);

    [[nodiscard]] std::int64_t done() const noexcept { return done_; }
    [[nodiscard]] std::int64_t length() const noexcept { return length_; }

    [[nodiscard]] std::int64_t restore_needs() const noexcept;

    [[nodiscard]] bool at_standing() const;

    struct Counts {
        std::int64_t body = 0;
        std::int64_t spare = 0;
        std::int64_t restore = 0;
        std::int64_t trades = 0;
    };
    [[nodiscard]] const Counts& counts() const noexcept { return counts_; }

    [[nodiscard]] std::int64_t mid() const noexcept { return mid_; }
    [[nodiscard]] std::int64_t start_mid() const noexcept { return start_mid_; }

private:
    struct Live {
        std::int64_t id;
        std::int64_t uid;
        std::int64_t reserve;
        bool is_bid;
    };
    struct Best {
        std::optional<std::int64_t> ask;
        std::optional<std::int64_t> bid;
    };
    enum class Mode { Body, Spare, Restore };

    [[nodiscard]] std::uint64_t pick(std::uint64_t n) { return rng_() % n; }
    [[nodiscard]] double uniform() { return static_cast<double>(rng_() >> 11U) * 0x1.0p-53; }
    [[nodiscard]] bool chance(double p) { return uniform() < p; }
    [[nodiscard]] std::int64_t lots();
    [[nodiscard]] std::int64_t maker();
    [[nodiscard]] std::int64_t taker();
    [[nodiscard]] std::int64_t distance();
    [[nodiscard]] Best best();
    [[nodiscard]] std::int64_t passive_price(core::OrderAction side, const Best& now);
    [[nodiscard]] std::optional<std::size_t> pick_live();

    [[nodiscard]] OrderCommand body(std::int64_t id);
    [[nodiscard]] std::optional<OrderCommand> aggressive(std::int64_t id, const Best& now);
    [[nodiscard]] OrderCommand spare(std::int64_t id);
    [[nodiscard]] std::vector<OrderCommand> plan_restore() const;
    void apply(const OrderCommand& cmd);

    const TapeSpec* spec_;
    WorkloadConfig config_;
    std::int32_t symbol_id_;
    std::int64_t length_;
    std::span<const StandingOrder> standing_;
    std::int64_t first_standing_ = 0;
    std::mt19937_64 rng_;
    core::MatcherEventPool pool_;
    core::OrderBookLean book_;
    core::L2MarketData l2_;

    std::vector<Live> live_;
    std::vector<std::uint8_t> touched_; ///< per standing order: 1 part filled, 2 filled
    std::int64_t touched_count_ = 0;
    std::int64_t filled_count_ = 0;

    std::int64_t makers_ = 1;
    double aggressive_share_ = 0.0;
    std::size_t target_ = 0;
    std::int64_t reversion_ticks_ = 8;
    std::vector<double> distance_cdf_;
    std::int64_t mid_ = 0;
    std::int64_t start_mid_ = 0;
    std::int64_t step_ = 2;

    Mode mode_ = Mode::Body;
    std::int64_t spare_left_ = 0;
    std::vector<OrderCommand> plan_;
    std::size_t plan_at_ = 0;
    std::int64_t done_ = 0;
    Counts counts_;
};

/// A byte of kind and flags, then LEB128 varints. The symbol and a placed order's id are left out;
/// a referenced id is written as its age in positions, a price from `base_price`.
struct FrameCodec {
    std::int64_t lap = 0; ///< N, the lap's commands
    std::int64_t first_lap_id = kFirstLapId;
    std::int64_t first_uid = 0;
    std::int64_t base_price = 0;
    std::int64_t reserve_offset = 0;
    std::int32_t first_symbol = 0;
};

void encode_commands(const FrameCodec& codec,
                     std::span<const OrderCommand> commands,
                     std::int64_t first,
                     std::span<const std::uint32_t> symbols,
                     std::vector<std::byte>& out);

[[nodiscard]] bool decode_commands(const FrameCodec& codec,
                                   std::span<const std::byte> bytes,
                                   std::int64_t first,
                                   std::span<const std::uint32_t> symbols,
                                   std::span<OrderCommand> out);

struct TapeHeader {
    char magic[8] = {'E', 'X', 'T', 'A', 'P', 'E', '0', '1'};
    std::uint32_t generator = kGeneratorVersion;
    std::uint32_t complete = 0; ///< 1 once everything after it is written
    std::uint64_t spec_hash = 0;
    std::uint64_t seed = 0;
    std::int64_t commands = 0;
    std::int64_t first_lap_id = kFirstLapId;
    std::int32_t symbols = 0;
    std::int32_t first_symbol = 0;
    std::int64_t standing = 0;
    std::int64_t first_uid = 0;
    std::int64_t base_price = 0;
    std::int64_t reserve_offset = 0;
    std::uint64_t schedule_at = 0; ///< a uint64 threshold a symbol, then a uint32 alias a symbol
    std::uint64_t starts_at = 0; ///< an int64 a symbol: where its cycle begins
    std::uint64_t standing_at = 0; ///< the placements, journal frames
    std::uint64_t standing_bytes = 0;
    std::uint64_t frames_at = 0;
    std::uint64_t index_at = 0; ///< a uint64 a frame: where it begins; then the end
    std::uint64_t frame_count = 0;
};

/// A frame on file: a byte of form (0 as encoded, 1 LZ4), the encoded length as a little-endian
/// uint32, then the bytes.
inline constexpr std::size_t kFramePrefixBytes = 5;

struct WriteResult {
    bool ok = false;
    std::string error;
    std::uint64_t bytes = 0;
    double seconds = 0.0;
};

[[nodiscard]] WriteResult write_tape(const TapeSpec& spec,
                                     const std::string& path,
                                     unsigned threads,
                                     std::ostream* progress = nullptr);

class TapeFile {
public:
    [[nodiscard]] static std::unique_ptr<TapeFile> open(const std::string& path,
                                                        bool in_memory,
                                                        std::string& error);
    ~TapeFile();
    TapeFile(const TapeFile&) = delete;
    TapeFile& operator=(const TapeFile&) = delete;

    [[nodiscard]] const TapeHeader& header() const noexcept { return header_; }
    [[nodiscard]] const FrameCodec& codec() const noexcept { return codec_; }
    [[nodiscard]] const Schedule& schedule() const noexcept { return *schedule_; }
    [[nodiscard]] std::span<const std::int64_t> starts() const noexcept { return starts_; }
    [[nodiscard]] const std::vector<OrderCommand>& standing() const noexcept { return standing_; }
    [[nodiscard]] std::size_t frames() const noexcept { return index_.size() - 1; }
    [[nodiscard]] std::span<const std::byte> frame(std::size_t at) const noexcept;
    [[nodiscard]] std::uint64_t bytes() const noexcept { return size_; }

private:
    TapeFile() = default;

    TapeHeader header_;
    FrameCodec codec_;
    std::unique_ptr<Schedule> schedule_;
    std::vector<std::int64_t> starts_;
    std::vector<OrderCommand> standing_;
    std::vector<std::uint64_t> index_;
    const std::byte* data_ = nullptr;
    std::uint64_t size_ = 0;
    bool mapped_ = false;
};

struct FrameScratch {
    std::vector<std::byte> bytes;
    std::vector<std::uint32_t> symbols;
};

/// In lap 0 the tails of cycles that began in a lap never played are left out.
[[nodiscard]] std::int64_t decode_frame(const TapeFile& tape,
                                        std::size_t frame,
                                        std::int64_t lap,
                                        std::span<OrderCommand> out,
                                        FrameScratch& scratch);

class LapCheck {
public:
    explicit LapCheck(std::span<const std::uint64_t> start) : start_{start.begin(), start.end()} {}

    struct Lap {
        std::uint64_t commands = 0;
        bool first = false;
        bool same = true;
        std::vector<std::size_t> differing;
        std::vector<std::uint64_t> before;
        std::vector<std::uint64_t> now;
    };

    [[nodiscard]] Lap end(std::span<const std::uint64_t> cells);

private:
    std::vector<std::uint64_t> start_;
    std::vector<std::uint64_t> previous_;
};

/// Every lap moves each balance by the same amount, so two laps' ends tell how long funds last.
[[nodiscard]] double laps_funded(std::span<const std::array<std::int64_t, 2>> before,
                                 std::span<const std::array<std::int64_t, 2>> after);

/// Decoder threads take frames in turn into rings of their own; `next` hands them out in order.
class TapePlayer {
public:
    struct Batch {
        std::span<const OrderCommand> commands;
        std::int64_t lap = 0;
        bool lap_end = false;
    };

    TapePlayer(const TapeFile& tape, unsigned decoders, std::span<const int> cpus);
    ~TapePlayer();
    TapePlayer(const TapePlayer&) = delete;
    TapePlayer& operator=(const TapePlayer&) = delete;

    /// Valid until the next call; spins while its decoder is behind.
    [[nodiscard]] Batch next();

    [[nodiscard]] std::uint64_t frames_out() const noexcept { return taken_; }
    [[nodiscard]] std::uint64_t waits() const noexcept { return waits_; }
    [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }

private:
    static constexpr std::size_t kSlots = 8;
    struct Slot {
        std::vector<OrderCommand> commands;
        std::int64_t count = 0;
        std::int64_t lap = 0;
        bool lap_end = false;
        alignas(64) std::atomic<bool> full{false};
    };
    struct Decoder {
        std::array<Slot, kSlots> slots;
        std::thread thread;
    };

    void decode(std::size_t index, int cpu);

    const TapeFile* tape_;
    std::vector<std::unique_ptr<Decoder>> decoders_;
    std::atomic<bool> stop_{false};
    std::atomic<bool> failed_{false};
    std::uint64_t taken_ = 0;
    std::uint64_t waits_ = 0;
    Slot* held_ = nullptr;
};

} // namespace oeme::bench::tape
