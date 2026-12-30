// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/book/order_book_naive.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace oeme::core::testing {

struct Divergence {
    std::size_t step = 0;
    std::string what;
};

[[nodiscard]] inline std::optional<Divergence> books_diverge(
    const CoreSymbolSpecification& spec,
    SelfTradePrevention venue,
    const std::vector<OrderCommand>& stream) {
    MatcherEventPool naive_pool{4'096};
    MatcherEventPool lean_pool{4'096};
    OrderBookNaive naive{spec, naive_pool};
    OrderBookLean lean{spec, lean_pool};
    naive.set_self_trade_prevention(venue);
    lean.set_self_trade_prevention(venue);

    for (std::size_t i = 0; i < stream.size(); ++i) {
        OrderCommand a = stream[i];
        OrderCommand b = stream[i];
        const CommandResultCode code_a = naive.process(a);
        const CommandResultCode code_b = lean.process(b);
        std::optional<std::string> what;
        if (code_a != code_b) {
            what = "result code " + std::to_string(to_code(code_a)) + " against "
                   + std::to_string(to_code(code_b));
        } else if (a.action != b.action) {
            what = "side written back";
        } else {
            EventRef x = a.matcher_event;
            EventRef y = b.matcher_event;
            std::size_t e = 0;
            while (!what && x != kNoEvent && y != kNoEvent) {
                if (naive_pool[x].state_hash() != lean_pool[y].state_hash()) {
                    what = "event " + std::to_string(e);
                }
                x = naive_pool[x].next;
                y = lean_pool[y].next;
                ++e;
            }
            if (!what && x != y) {
                what = "number of events";
            }
        }
        naive_pool.release_chain(a.matcher_event);
        lean_pool.release_chain(b.matcher_event);
        if (!what && (!naive.validate_internal_state() || !lean.validate_internal_state())) {
            what = "a book's own check";
        }
        if (!what && naive.state_hash() != lean.state_hash()) {
            what = "state hash";
        }
        if (what) {
            return Divergence{.step = i, .what = *what};
        }
    }
    return std::nullopt;
}

template <typename Fails>
[[nodiscard]] std::vector<OrderCommand> shrink(std::vector<OrderCommand> stream,
                                               Fails&& fails,
                                               std::size_t prefix_end = 0) {
    if (prefix_end != 0 && prefix_end < stream.size()) {
        stream.resize(prefix_end);
    }
    std::size_t parts = 2;
    while (stream.size() >= 2) {
        const std::size_t chunk = (stream.size() + parts - 1) / parts;
        bool reduced = false;
        for (std::size_t start = 0; start < stream.size(); start += chunk) {
            std::vector<OrderCommand> rest;
            rest.reserve(stream.size());
            rest.insert(rest.end(), stream.begin(),
                        stream.begin() + static_cast<std::ptrdiff_t>(start));
            rest.insert(rest.end(),
                        stream.begin()
                            + static_cast<std::ptrdiff_t>(std::min(start + chunk, stream.size())),
                        stream.end());
            if (fails(rest)) {
                stream = std::move(rest);
                parts = std::max<std::size_t>(parts - 1, 2);
                reduced = true;
                break;
            }
        }
        if (!reduced) {
            if (parts >= stream.size()) {
                break;
            }
            parts = std::min(stream.size(), 2 * parts);
        }
    }
    return stream;
}

[[nodiscard]] inline std::string describe_stream(const std::vector<OrderCommand>& stream) {
    std::ostringstream out;
    for (std::size_t i = 0; i < stream.size(); ++i) {
        const OrderCommand& cmd = stream[i];
        out << "  " << i << ": " << name(cmd.command);
        if (cmd.command == OrderCommandType::PLACE_ORDER) {
            out << ' ' << name(cmd.order_type) << ' ' << name(cmd.action);
        }
        out << " id=" << cmd.order_id << " uid=" << cmd.uid << " price=" << cmd.price
            << " size=" << cmd.size;
        if (cmd.reserve_bid_price != 0) {
            out << " reserve=" << cmd.reserve_bid_price;
        }
        if (cmd.stop_price != 0) {
            out << " stop=" << cmd.stop_price;
        }
        if (cmd.display_size != 0) {
            out << " display=" << cmd.display_size;
        }
        if (cmd.expire_time != 0) {
            out << " expire=" << cmd.expire_time;
        }
        if (cmd.post_only) {
            out << " post-only";
        }
        if (cmd.stp != SelfTradePrevention::VENUE) {
            out << " stp=" << name(cmd.stp);
        }
        out << " t=" << cmd.timestamp << '\n';
    }
    return out.str();
}

} // namespace oeme::core::testing
