# src/core — the modules of the core

The core is thirteen static libraries, one per folder. A module sees the headers of the modules
it depends on and of no other: a dependency that runs the wrong way does not compile. `oeme::core`
is all of them together.

| Module | What is in it | Depends on |
|---|---|---|
| [common](common/) | Platform primitives, byte buffers, CRC-32, the flat hash map, LZ4 compression, the latency histogram, build information | — |
| [model](model/) | The exchange's vocabulary: enums, symbols, orders, commands, matcher events and their pool, positions, user profiles, L2 snapshots, the state hash | common |
| [disruptor](disruptor/) | The ring buffer, sequences, the sequencer and the barriers that walk it | model |
| [book](book/) | The naive order book (the oracle), the lean order book (the engine's), their indexes and the price ladder | model |
| [persistence](persistence/) | Snapshots, storage, the journal and its flusher | book, disruptor |
| [api](api/) | The binary command protocol, binary transfer, reports | model |
| [risk](risk/) | The risk engine, user profiles and their store, the symbol provider | api, persistence |
| [matching](matching/) | The matching engine router: one shard's books | api, book, persistence |
| [engine](engine/) | `ExchangeCore`, the single-threaded core | risk, matching |
| [marketdata](marketdata/) | The market data engine and its journal | model |
| [replication](replication/) | The replication link over TCP, the frame hub, the primary's replicator | api, persistence |
| [pipeline](pipeline/) | `PipelinedExchangeCore`: stages, threads, client sessions, the event return queue, the clock | engine, replication |
| [node](node/) | Around a running core: the standby and the metrics | pipeline |

```mermaid
graph BT
    model --> common
    disruptor --> model
    book --> model
    api --> model
    marketdata --> model
    persistence --> book
    persistence --> disruptor
    risk --> api
    risk --> persistence
    matching --> api
    matching --> book
    matching --> persistence
    replication --> api
    replication --> persistence
    engine --> risk
    engine --> matching
    pipeline --> engine
    pipeline --> replication
    node --> pipeline
```

The DPDK port, [src/dpdk](../dpdk/), is a library beside the core that depends on
`replication`. It is built only with `OEME_DPDK=ON`.

## Where to start as a user of the core

An application that embeds the core needs only a few headers:

| Header | For |
|---|---|
| `oeme/core/pipeline/pipelined_exchange_core.hpp` | The core as it runs in production: a thread per stage, the journal, replication |
| `oeme/core/engine/exchange_core.hpp` | The same handlers on the caller's thread, for tests and tools |
| `oeme/core/model/order_command.hpp`, `model/enums.hpp`, `model/symbol_specification.hpp` | Commands, their results, and symbols |
| `oeme/core/api/binary_commands.hpp`, `api/reports.hpp` | Binary commands and report queries |
| `oeme/core/persistence/storage.hpp`, `persistence/journal.hpp` | Where snapshots and the journal go |
| `oeme/core/replication/replication.hpp`, `node/standby.hpp`, `node/metrics.hpp` | A primary, its standby, and their metrics |
| `oeme/core/pipeline/core_clock.hpp` | The only sender of time ticks |

Every other header is the core's own and may change without notice. They cannot be hidden
from an application: the classes above hold the core's state by value -- the books, the
pools and the ring are members, not pointers -- which is what keeps the hot path free of
indirection, and what makes their headers part of every build that uses them.

## Adding a file

Put it in the module whose dependencies it needs and no more, and list it in that folder's
`CMakeLists.txt`. If it needs a module that is not in the list, add the module to `DEPENDS`;
if that would make a cycle, the file belongs higher up.
