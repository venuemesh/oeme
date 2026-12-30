// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/replication/frame_link.hpp"
#include "oeme/core/persistence/journal.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/replication/replication.hpp"
#include "oeme/core/replication/replication_clock.hpp"
#include "oeme/core/node/standby.hpp"
#include "oeme/core/persistence/storage.hpp"

#include "support/exposition.hpp"
#include "support/stream_feed.hpp"
#include "support/temp_folder.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>
#include <algorithm>
#include <memory>
#include <mutex>
#include <random>
#include <system_error>
#include <thread>
#include <tuple>
#include <vector>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace oeme::core::replication_testing {

using namespace std::chrono_literals;

inline constexpr std::int32_t kXbt = 11;
inline constexpr std::int32_t kUsd = 15;
inline constexpr std::int32_t kSymbolCount = 8;
inline constexpr std::int32_t kFirstSymbol = 240;
inline constexpr std::int64_t kFirstUid = 100;
inline constexpr std::int64_t kUsers = 12;

inline CoreSymbolSpecification symbol_at(std::int32_t index) {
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

inline std::vector<OrderCommand> setup_stream() {
    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        stream.push_back(add);
        for (const std::int32_t currency : {kXbt, kUsd}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = currency == kXbt ? 2'000'000 : 400'000'000;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            stream.push_back(deposit);
        }
    }
    return stream;
}

inline std::vector<OrderCommand> trading_stream(std::uint64_t seed,
                                                int count,
                                                std::int64_t first_id) {
    std::mt19937_64 rng{seed};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };
    std::vector<OrderCommand> stream;
    struct Live {
        std::int64_t id;
        std::int32_t symbol;
    };
    std::vector<Live> live;
    std::int64_t next_id = first_id;
    for (int i = 0; i < count; ++i) {
        const std::uint64_t roll = pick(100);
        OrderCommand cmd{};
        cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
        if (live.size() < 8 || roll < 65) {
            const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price = 1'000 + static_cast<std::int64_t>(pick(50));
            cmd.symbol = kFirstSymbol + static_cast<std::int32_t>(pick(kSymbolCount));
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.action = action;
            cmd.order_type = pick(14) == 0 ? OrderType::IOC : OrderType::GTC;
            cmd.price = price;
            cmd.size = 1 + static_cast<std::int64_t>(pick(8));
            cmd.reserve_bid_price =
                action == OrderAction::BID ? price + static_cast<std::int64_t>(pick(40)) : 0;
            cmd.order_id = next_id++;
            if (cmd.order_type == OrderType::GTC) {
                live.push_back({cmd.order_id, cmd.symbol});
            }
        } else {
            const std::size_t index = pick(live.size());
            cmd.order_id = live[index].id;
            cmd.symbol = live[index].symbol;
            if (roll < 78) {
                cmd.command = OrderCommandType::CANCEL_ORDER;
                live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
            } else if (roll < 90) {
                cmd.command = OrderCommandType::REDUCE_ORDER;
                cmd.size = 1 + static_cast<std::int64_t>(pick(6));
            } else {
                cmd.command = OrderCommandType::MOVE_ORDER;
                cmd.price = 1'000 + static_cast<std::int64_t>(pick(50));
            }
        }
        cmd.timestamp = 1'700'000'000'000 + i;
        stream.push_back(cmd);
        if (i % 40 == 39) {
            for (std::int32_t s = 0; s < kSymbolCount; ++s) {
                OrderCommand tick{};
                tick.command = OrderCommandType::TIME_TICK;
                tick.symbol = kFirstSymbol + s;
                tick.timestamp = cmd.timestamp;
                stream.push_back(tick);
            }
        }
    }
    return stream;
}

inline void add_symbols(PipelinedExchangeCore& core) {
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
    }
}

struct Shape {
    std::int32_t risk = 1;
    std::int32_t matching = 1;
};

inline std::unique_ptr<PipelinedExchangeCore> make_primary(
    SnapshotStorage& storage,
    ReplicationEndpoint& endpoint,
    Shape shape,
    std::size_t retained = PipelineConfig{}.replica_retained_bytes,
    std::size_t ring = 1'024,
    Replicator::Config::OnLoss on_loss = Replicator::Config::OnLoss::WAIT,
    std::chrono::milliseconds loss_timeout = 1s,
    const ReplicationClock* clock = nullptr) {
    EXPECT_TRUE(storage.start_journal(0));
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = ring,
                                             .matching_shards = shape.matching,
                                             .risk_shards = shape.risk,
                                             .journaling_enabled = true,
                                             .replication = true,
                                             .replica_retained_bytes = retained,
                                             .replica_on_loss = on_loss,
                                             .replica_loss_timeout = loss_timeout,
                                             .replica_clock = clock,
                                             .msgs_in_group_limit = 64});
    core->set_storage(storage);
    core->set_replication(endpoint);
    add_symbols(*core);
    return core;
}

inline std::unique_ptr<PipelinedExchangeCore> make_standby_core(Shape shape) {
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                             .matching_shards = shape.matching,
                                             .risk_shards = shape.risk});
    add_symbols(*core);
    return core;
}

inline std::int64_t send_all(PipelinedExchangeCore& /*core*/,
                             testing::PipelinedFeed& feed,
                             const std::vector<OrderCommand>& stream) {
    std::int64_t last = -1;
    for (const OrderCommand& cmd : stream) {
        last = feed.send(cmd);
    }
    return last;
}

class GateLink final : public ReplicationLink {
public:
    explicit GateLink(std::unique_ptr<ReplicationLink> inner) : inner_{std::move(inner)} {}

    bool send(std::span<const std::byte> bytes) override {
        const std::lock_guard lock{mutex_};
        if (shut_) {
            held_.insert(held_.end(), bytes.begin(), bytes.end());
            return true;
        }
        return inner_->send(bytes);
    }
    std::ptrdiff_t receive(std::span<std::byte> into) override { return inner_->receive(into); }
    void close() noexcept override { inner_->close(); }

    void shut() {
        const std::lock_guard lock{mutex_};
        shut_ = true;
    }
    void open() {
        const std::lock_guard lock{mutex_};
        shut_ = false;
        static_cast<void>(inner_->send(held_));
        held_.clear();
    }

private:
    std::unique_ptr<ReplicationLink> inner_;
    std::mutex mutex_;
    bool shut_ = false;
    std::vector<std::byte> held_;
};

inline void wait_until(const auto& done, std::chrono::milliseconds limit = 10s) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (!done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
}

inline void run_clock_until(ManualClock& clock,
                            const auto& done,
                            std::chrono::milliseconds step = 100ms) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!done() && std::chrono::steady_clock::now() < deadline) {
        clock.advance(step);
        std::this_thread::sleep_for(1ms);
    }
}

inline std::array<std::byte, kHelloPayloadBytes> test_hello() {
    return hello_payload(config_fingerprint(ExchangeCoreConfig{}));
}

inline std::vector<std::byte> hello_bytes(std::int64_t sequence, std::uint64_t epoch = 0) {
    std::vector<std::byte> out(kReplicationHeaderBytes + kHelloPayloadBytes);
    encode_replication_header(
        ReplicationHeader{.type = ReplicationMessage::HELLO,
                          .sequence = sequence,
                          .epoch = epoch,
                          .payload = static_cast<std::uint32_t>(kHelloPayloadBytes)},
        out.data());
    const std::array<std::byte, kHelloPayloadBytes> payload = test_hello();
    std::copy(payload.begin(), payload.end(), out.begin() + kReplicationHeaderBytes);
    return out;
}

inline std::vector<std::byte> hello_bytes_then(std::int64_t sequence,
                                               ReplicationMessage type,
                                               std::int64_t then) {
    std::vector<std::byte> out = hello_bytes(sequence);
    const std::size_t at = out.size();
    out.resize(at + kReplicationHeaderBytes);
    encode_replication_header(
        ReplicationHeader{.type = type, .sequence = then, .epoch = 0, .payload = 0},
        out.data() + at);
    return out;
}

inline constexpr auto kDegrade = Replicator::Config::OnLoss::DEGRADE;
inline constexpr auto kWait = Replicator::Config::OnLoss::WAIT;

using testing::Exposition;

class FakePrimary {
public:
    explicit FakePrimary(std::unique_ptr<ReplicationLink> link) : link_{std::move(link)} {}

    void send(ReplicationMessage type,
              std::int64_t sequence,
              std::span<const std::byte> payload,
              std::uint64_t epoch = 0) {
        std::vector<std::byte> out(kReplicationHeaderBytes + payload.size());
        encode_replication_header(
            ReplicationHeader{.type = type,
                              .sequence = sequence,
                              .epoch = epoch,
                              .payload = static_cast<std::uint32_t>(payload.size())},
            out.data());
        std::copy(payload.begin(), payload.end(), out.begin() + kReplicationHeaderBytes);
        ASSERT_TRUE(link_->send(out));
    }

    std::optional<ReplicationHeader> next(std::chrono::milliseconds wait = 5s) {
        const auto deadline = std::chrono::steady_clock::now() + wait;
        while (std::chrono::steady_clock::now() < deadline) {
            ReplicationHeader header;
            std::span<const std::byte> payload;
            if (incoming_.next(header, payload) == MessageAssembler::Next::MESSAGE) {
                payload_.assign(payload.begin(), payload.end());
                return header;
            }
            std::array<std::byte, 512> buffer{};
            const std::ptrdiff_t got = link_->receive(buffer);
            if (got < 0) {
                return std::nullopt;
            }
            if (got == 0) {
                std::this_thread::sleep_for(100us);
                continue;
            }
            incoming_.feed({buffer.data(), static_cast<std::size_t>(got)});
        }
        return std::nullopt;
    }

    void close() { link_->close(); }

    [[nodiscard]] const std::vector<std::byte>& payload() const noexcept { return payload_; }

    void send_raw(std::span<const std::byte> bytes) { ASSERT_TRUE(link_->send(bytes)); }

private:
    std::unique_ptr<ReplicationLink> link_;
    MessageAssembler incoming_;
    std::vector<std::byte> payload_;
};

using FakeStandby = FakePrimary;

inline decltype(StateHashReport::hashes) run_with_snapshots(SnapshotStorage& store,
                                                            Shape shape,
                                                            int count,
                                                            std::uint64_t seed) {
    ManualClock clock;
    MemoryEndpoint endpoint;
    MemorySnapshotStorage primary_journal;
    auto primary = make_primary(primary_journal, endpoint, shape);
    auto standby_core = make_standby_core(shape);
    EXPECT_TRUE(store.start_journal(0));
    StandbyReplica standby{
        *standby_core, &store,
        StandbyReplica::Config{.snapshot_every = 1h, .keep_snapshots = 0, .clock = &clock}};
    standby.start(endpoint.connect());
    primary->start();
    testing::PipelinedFeed feed{*primary};
    EXPECT_TRUE(primary->await(send_all(*primary, feed, setup_stream())));
    for (int i = 0; i < 8; ++i) {
        const std::vector<OrderCommand> stream =
            trading_stream(seed + static_cast<std::uint64_t>(i), count / 8, 1'000 + 100'000 * i);
        const std::size_t part = (stream.size() + 3) / 4;
        std::int64_t last = -1;
        for (std::size_t from = 0; from < stream.size(); from += part) {
            clock.advance(1h);
            for (std::size_t at = from; at < std::min(stream.size(), from + part); ++at) {
                last = feed.send(stream[at]);
            }
        }
        EXPECT_TRUE(primary->await(last));
        // The standby acknowledges what it receives, not what it applied: wait until it applied.
        wait_until([&] { return standby.applied() >= last; });
    }
    primary->stop();
    standby.stop();
    EXPECT_FALSE(primary->failed()) << primary->failure().what;
    EXPECT_FALSE(standby.failed()) << standby.failure();
    EXPECT_GE(standby.counters().snapshots, 2U);
    const std::vector<std::int64_t> ids = store.snapshot_ids(SnapshotModule::DESCRIPTOR, 0);
    EXPECT_FALSE(ids.empty());
    if (!ids.empty()) {
        EXPECT_EQ(standby.counters().last_snapshot, ids.back());
    }
    return primary->state_hash_stopped().hashes;
}

} // namespace oeme::core::replication_testing
