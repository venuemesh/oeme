### [[symbol]]

| Setting | Class | Default | Takes | Description |
|---|---|---|---|---|
| `symbol.id` | state | `0` | 1 to 2147483647 | The symbol's number, unique. |
| `symbol.type` | state | `"CURRENCY_EXCHANGE_PAIR"` | one of CURRENCY_EXCHANGE_PAIR, FUTURES_CONTRACT, OPTION | A spot pair or a futures contract. |
| `symbol.base_currency` | state | `0` | 1 to 2147483647 | The currency of the base asset. |
| `symbol.quote_currency` | state | `0` | 1 to 2147483647 | The currency of the quote asset, and of settlement. |
| `symbol.base_scale` | state | `0` | 1 to 9223372036854775807 units | Base-currency units in one lot. |
| `symbol.quote_scale` | state | `0` | 1 to 9223372036854775807 units | Quote-currency units in one price step. |
| `symbol.taker_fee` | state | `0` | 0 to 9223372036854775807 units | Quote units a lot, or bps of its value under fee_mode BPS, charged to the taker; at least the maker's. |
| `symbol.maker_fee` | state | `0` | 0 to 9223372036854775807 units | Quote units a lot, or bps of its value under fee_mode BPS, charged to the maker. |
| `symbol.fee_mode` | state | `"PER_LOT"` | one of PER_LOT, BPS | How the fees count: quote units a lot, or basis points of its value (at most 10000). |
| `symbol.margin_buy` | state | `0` | 0 to 9223372036854775807 units | Quote units a lot of long exposure; futures only. |
| `symbol.margin_sell` | state | `0` | 0 to 9223372036854775807 units | Quote units a lot of short exposure; futures only. |
| `symbol.maintenance_margin_bps` | state | `0` | 0 to 10000 bps | The maintenance margin, of the initial; futures only. |
| `symbol.initial_margin_bps` | state | `0` | 0 to 10000 bps | The initial margin, of the mark times the size, when above margin_buy or margin_sell; futures only. |
| `symbol.liquidation_fee_bps` | state | `0` | 0 to 10000 bps | Of what a liquidation closes, into the insurance fund; futures only. |
| `symbol.expiry_time` | state | `0` | 0 to 9223372036854775807 ns | Book time since the epoch at which the contract stops trading; 0, a perpetual; futures only. |
| `symbol.max_order_size` | state | `0` | 0 to 9223372036854775807 lots | The largest order; 0, no limit. |
| `symbol.max_order_notional` | state | `0` | 0 to 9223372036854775807 units | The largest order's price times size; 0, no limit. |
| `symbol.min_price` | state | `0` | 0 to 9223372036854775807 steps | The lowest price; 0, none. |
| `symbol.max_price` | state | `0` | 0 to 9223372036854775807 steps | The highest price; 0, none. |
| `symbol.band_bps` | state | `0` | 0 to 10000 bps | How far from the last trade an order may be priced; 0, any. |
| `symbol.max_orders` | state | `0` | 0 to 2147483647 orders | The most orders resting in the book; 0, no limit. |
| `symbol.price_tick` | state | `0` | 0 to 9223372036854775807 steps | Prices are a multiple of this; 0 or 1, any. |
| `symbol.group` | state | `0` | 0 to 63 | Its group, which account classes name. |
| `symbol.status` | state | `"TRADING"` | one of TRADING, HALTED, CLOSED, AUCTION, DELISTED | Its status to begin with (SET_SYMBOL_STATUS): AUCTION opens with an auction; DELISTED, read again by reload-reference, delists it. |
| `symbol.halt_bps` | state | `0` | 0 to 10000 bps | A trade further than this from the reference price halts the symbol into an auction instead; 0, never. |
| `symbol.halt_auction_s` | state | `0` | 0 to 86400 s | How long the auction of a volatility halt lasts, in book time. |
| `symbol.halt_reference_s` | state | `0` | 0 to 86400 s | How often the halt's reference price follows the last trade; 0, only at an uncross. |
| `symbol.shard` | restart | `-1` | -1 to 127 | The matching shard its book goes to (MOVE_SYMBOL); -1, the core's choice. |

### [[account_class]]

| Setting | Class | Default | Takes | Description |
|---|---|---|---|---|
| `account_class.id` | state | `0` | 1 to 255 | The class's number; class 0 has no limits. |
| `account_class.groups` | state | `-1` | -1 to 9223372036854775807 | The symbol groups its users may add to, a bit each; -1, every group. |
| `account_class.max_orders` | state | `0` | 0 to 9223372036854775807 orders | The most open orders and pending stops a user may have; 0, no limit. |
| `account_class.max_position` | state | `0` | 0 to 9223372036854775807 lots | The most lots a futures position may reach on either side; 0, no limit. |
| `account_class.mode` | state | `"TRADE"` | one of TRADE, CLOSE_ONLY, CANCEL_ONLY | What its users may do: trade, close positions only, or cancel only. |
| `account_class.fee_discount_bps` | state | `0` | 0 to 10000 bps | Taken off its users' positive fees when charged, rounded down; 0, none. |

### [[account]]

| Setting | Class | Default | Takes | Description |
|---|---|---|---|---|
| `account.uid` | state | `0` | 1 to 9223372036854775807 | The first account's user id. |
| `account.count` | state | `1` | 1 to 100000000 accounts | How many, from uid on. |
| `account.class` | state | `0` | 0 to 255 | The account class they are put in; 0, none. |

### [[deposit]]

| Setting | Class | Default | Takes | Description |
|---|---|---|---|---|
| `deposit.uid` | state | `0` | 1 to 9223372036854775807 | The first account's user id. |
| `deposit.count` | state | `1` | 1 to 100000000 accounts | How many accounts, from uid on. |
| `deposit.currency` | state | `0` | 1 to 2147483647 | The currency. |
| `deposit.amount` | state | `0` | 1 to 9223372036854775807 units | What each account is given. |

