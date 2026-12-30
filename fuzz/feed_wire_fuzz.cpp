// SPDX-License-Identifier: Apache-2.0

#include "wire_fuzz_support.hpp"

#include "oeme/wire/feed.hpp"
#include "oeme/wire/frame.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

namespace {

using namespace oeme::wire;
using oeme::fuzz::broken;
using oeme::fuzz::Input;

constexpr const char* kTarget = "feed_wire_fuzz";

void same_but_flags(std::span<const std::byte> written, std::span<const std::byte> frame) {
    if (!oeme::fuzz::same_but_flags(written, frame)) {
        broken(kTarget, "a variable frame that decoded does not encode back to its bytes");
    }
}

void check_frame(std::span<const std::byte> frame) {
    oeme::fuzz::round_trip_any<Subscribe, Unsubscribe, ReplayTrades, SubscribeRejected, FeedHello,
                               ReplayDone>(kTarget, frame);

    if (const auto snapshot = as_snapshot(frame); snapshot.has_value()) {
        const std::size_t levels = std::size_t{snapshot->head.bids} + snapshot->head.asks;
        std::vector<Level> all(levels);
        for (std::size_t i = 0; i < levels; ++i) {
            all[i] = snapshot->level(i);
        }
        std::vector<std::byte> again(snapshot_length(levels));
        const std::span<const Level> bids{all.data(), snapshot->head.bids};
        const std::span<const Level> asks{all.data() + snapshot->head.bids, snapshot->head.asks};
        const std::size_t wrote = put_snapshot(again.data(), snapshot->head, bids, asks);
        if (wrote != again.size()) {
            broken(kTarget, "a snapshot wrote another length than it says");
        }
        same_but_flags(again, frame);
    }
    if (const auto batch = as_batch(frame); batch.has_value()) {
        if (batch->items.size() != std::size_t{batch->head.count} * sizeof(Item)) {
            broken(kTarget, "a batch's items are not as many as its count");
        }
        for (std::size_t i = 0; i < batch->head.count; ++i) {
            static_cast<void>(batch->item(i));
        }
    }
    if (const auto replay = as_trade_replay(frame); replay.has_value()) {
        std::vector<TradeRecord> trades(replay->head.count);
        for (std::size_t i = 0; i < trades.size(); ++i) {
            trades[i] = replay->trade(i);
        }
        std::vector<std::byte> again(trade_replay_length(trades.size()));
        const std::size_t wrote = put_trade_replay(again.data(), replay->head.symbol, trades);
        if (wrote != again.size()) {
            broken(kTarget, "a trade replay wrote another length than it says");
        }
        // The writer leaves the head's reserved field 0.
        TradeReplay head{};
        std::memcpy(&head, frame.data() + sizeof(Header), sizeof(head));
        if (head.reserved == 0) {
            same_but_flags(again, frame);
        }
    }
}

void stream(std::span<const std::byte> body) {
    Input cuts{body};
    oeme::fuzz::same_in_pieces(kTarget, body, cuts);
    for (const std::vector<std::byte>& frame : oeme::fuzz::frames_of(body).frames) {
        check_frame(frame);
    }
}

template <class T>
T take_struct(Input& in) {
    T value{};
    const std::span<const std::byte> bytes = in.bytes(sizeof(T));
    if (!bytes.empty()) {
        std::memcpy(&value, bytes.data(), bytes.size());
    }
    return value;
}

void built(std::span<const std::byte> body) {
    Input in{body};
    switch (in.take(1) % 3) {
    case 0: {
        BookSnapshot head = take_struct<BookSnapshot>(in);
        std::vector<Level> bids(in.take(1) % 32);
        std::vector<Level> asks(in.take(1) % 32);
        for (Level& level : bids) {
            level = take_struct<Level>(in);
        }
        for (Level& level : asks) {
            level = take_struct<Level>(in);
        }
        std::vector<std::byte> frame(snapshot_length(bids.size() + asks.size()));
        static_cast<void>(put_snapshot(frame.data(), head, bids, asks));
        const auto view = as_snapshot(frame);
        if (!view.has_value() || view->head.bids != bids.size() || view->head.asks != asks.size()
            || view->head.symbol != head.symbol || view->head.seq != head.seq) {
            broken(kTarget, "a snapshot built well-formed did not decode as built");
        }
        for (std::size_t i = 0; i < bids.size() + asks.size(); ++i) {
            const Level got = view->level(i);
            const Level& want = i < bids.size() ? bids[i] : asks[i - bids.size()];
            if (got.price != want.price || got.size != want.size || got.orders != want.orders) {
                broken(kTarget, "a snapshot's level did not decode as built");
            }
        }
        check_frame(frame);
        break;
    }
    case 1: {
        std::vector<TradeRecord> trades(in.take(1) % 32);
        for (TradeRecord& trade : trades) {
            trade = take_struct<TradeRecord>(in);
        }
        const auto symbol = static_cast<std::int32_t>(in.take(4));
        std::vector<std::byte> frame(trade_replay_length(trades.size()));
        static_cast<void>(put_trade_replay(frame.data(), symbol, trades));
        const auto view = as_trade_replay(frame);
        if (!view.has_value() || view->head.symbol != symbol || view->head.count != trades.size()) {
            broken(kTarget, "a trade replay built well-formed did not decode as built");
        }
        for (std::size_t i = 0; i < trades.size(); ++i) {
            const TradeRecord got = view->trade(i);
            if (got.trade_id != trades[i].trade_id || got.price != trades[i].price
                || got.size != trades[i].size || got.time != trades[i].time) {
                broken(kTarget, "a replayed trade did not decode as built");
            }
        }
        check_frame(frame);
        break;
    }
    default: {
        Batch head = take_struct<Batch>(in);
        head.count = static_cast<std::uint16_t>(in.take(1) % 32);
        std::vector<std::byte> frame(batch_length(head.count));
        const Header header{.length = batch_length(head.count),
                            .type = static_cast<std::uint16_t>(Type::BATCH),
                            .flags = static_cast<std::uint16_t>(in.take(1) & kMore)};
        std::memcpy(frame.data(), &header, sizeof(header));
        std::memcpy(frame.data() + sizeof(header), &head, sizeof(head));
        for (std::size_t i = 0; i < head.count; ++i) {
            const Item item = take_struct<Item>(in);
            std::memcpy(frame.data() + batch_length(i), &item, sizeof(item));
        }
        const auto view = as_batch(frame);
        if (!view.has_value() || view->head.count != head.count
            || view->head.first_seq != head.first_seq || view->head.last_seq != head.last_seq) {
            broken(kTarget, "a batch built well-formed did not decode as built");
        }
        check_frame(frame);
        break;
    }
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return 0;
    }
    const std::span<const std::byte> body{reinterpret_cast<const std::byte*>(data) + 1, size - 1};
    if (data[0] % 2 == 0) {
        stream(body);
    } else {
        built(body);
    }
    return 0;
}
