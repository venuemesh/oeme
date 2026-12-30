// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/book/order_book_naive.hpp"

namespace oeme::core {

/// The naive book stays as the oracle tests compare against.
using OrderBook = OrderBookLean;

} // namespace oeme::core
