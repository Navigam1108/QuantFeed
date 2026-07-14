# QuantFeed

> A miniature market-data feed distribution system in modern C++17.
> Built to look like the kind of networking infrastructure that sits
> between an exchange and the trading desks that consume its prices.

QuantFeed is a TCP server that

- accepts many concurrent client connections,
- generates a synthetic market-data stream for `AAPL`, `MSFT`, `NVDA`,
  `GOOG`, and `TSLA`,
- lets each client subscribe / unsubscribe / list symbols,
- broadcasts each price update **only to clients subscribed to that
  symbol**, and
- does all of the above on a clean producer / consumer + pub / sub
  architecture with no third-party dependencies.

It is **not** a trading system. There are no orders, no fills, and no
risk engine — only the wire-level plumbing that a real one would sit on
top of.

---

## Project status

**All phases are complete.** QuantFeed has been built, tested
(25/25 unit tests passing), and benchmarked on Windows (MSYS2 g++ 13).
See [Benchmarks](#benchmarks) for performance data and
[Build status](#build-status) for build details.

---

## Table of contents

- [Architecture](#architecture)
- [Features](#features)
- [Build instructions](#build-instructions)
- [Running the server](#running-the-server)
- [Running the client](#running-the-client)
- [Protocol specification](#protocol-specification)
- [Repository layout](#repository-layout)
- [Build status](#build-status)
- [Future improvements](#future-improvements)

---

## Architecture

```
                Market Simulator  (1 thread)
                       │
                       │  push MarketUpdate
                       ▼
              ThreadSafeQueue<MarketUpdate>
                       │
                       │  wait_and_pop
                       ▼
                   Publisher  (1 thread)
                       │
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
  ClientSession   ClientSession   ClientSession
   (reader thr)   (reader thr)   (reader thr)
        │              │              │
        └──── TCP socket (one fd each) ─────┘
                       ▲
                       │  accept()
                Server  (1 accept thread)
                       │
                       ▼
              SubscriptionManager
        (client_id ↔ symbols, mutex-guarded)
```

| Component             | File                            | Threading        |
| --------------------- | ------------------------------- | ---------------- |
| Server                | `src/server.cpp`                | accept + command |
| ClientSession         | `src/client_session.cpp`        | one per client   |
| SubscriptionManager   | `src/subscription_manager.cpp`  | shared, mutex    |
| MarketSimulator       | `src/market_simulator.cpp`      | generator        |
| Publisher             | `src/publisher.cpp`             | broadcaster      |
| ThreadSafeQueue       | `src/thread_safe_queue.cpp`     | shared           |
| Protocol parser       | `src/protocol.cpp`              | stateless        |
| Logger                | `src/logger.cpp`                | shared, mutex    |

### Data flow

1. `Server::accept_loop` blocks in `accept()`. Each new fd becomes a
   `ClientSession` running its own reader thread.
2. `MarketSimulator` produces one `MarketUpdate` per symbol every
   `tick_interval` (default 100 ms, 5 symbols → 5 updates/tick) and
   pushes them onto the update queue.
3. `Publisher::run` batch-drains the queue and, for each unique symbol,
   asks the `SubscriptionManager` for the list of subscribed client IDs.
   It accumulates per-session payloads and **sends each session a single
   batched buffer** — one `send()` call per session per tick.
4. Inbound text commands (`SUBSCRIBE AAPL`, `PING`, …) are parsed in
   the per-client reader thread, pushed onto the session's command
   queue, and dispatched by the single `Server::command_loop`.

### Thread-safety strategy

- `ThreadSafeQueue<T>` — mutex + condition variable, with an explicit
  `close()` that wakes all consumers. Supports `try_pop_all()` for
  batch-draining.
- `SubscriptionManager` — guarded by a single mutex. Fine at the
  spec's target load (~50 clients). See comment in the header for the
  sharded-data-structure upgrade path.
- `ClientSession::send` — guarded by a per-session mutex, because
  `send()` on a TCP socket is **not** safe to call from two threads
  concurrently on POSIX. Sockets are **non-blocking** with a 256 KB
  send buffer and `TCP_NODELAY`; on backpressure the data is silently
  dropped so one slow client never stalls the publisher.
- `Publisher` holds `weak_ptr<ClientSession>`s so a session that has
  been torn down (e.g. client disconnected) is silently skipped.

### Performance optimizations

- **Cache-line padded atomic counters** in `Metrics` — hot atomics are
  grouped by writer thread on separate 64-byte cache lines to eliminate
  false sharing.
- **Lock-free SPSC RTT ring buffer** — O(1) push/pop with no heap
  allocation or mutex contention on the hot path.
- **Cached JSON serialization** — `to_json()` caches output with a
  200 ms TTL, avoiding recomputation on frequent `METRICS` polls.
- **Batch subscriber sends** — the publisher accumulates all pending
  updates per tick and delivers one concatenated buffer per session,
  reducing `send()` syscalls from `updates × subscribers` to
  `subscribers` per tick.
- **Non-blocking client sockets** — `TCP_NODELAY`, 256 KB send buffer,
  and `FIONBIO` non-blocking mode prevent head-of-line blocking when a
  client's TCP window fills up.

---

## Features

- TCP server using raw POSIX / Winsock sockets — no Boost.Asio.
- Human-readable line protocol — easy to demo with `nc`.
- Subscribe / unsubscribe / list / ping / quit / metrics commands.
- WELCOME banner sent on connect.
- Per-symbol subscription set; market updates broadcast only to
  subscribers.
- One reader thread per client. Outbound writes serialized by a
  per-session mutex; non-blocking sockets prevent head-of-line blocking.
- Producer / consumer pipeline: `MarketSimulator` → `ThreadSafeQueue`
  → `Publisher`.
- Thread-safe logger with `INFO` / `WARN` / `ERROR` levels and a
  stream-style macro for ergonomic call sites.
- High-performance metrics subsystem with cache-line padded atomics,
  lock-free RTT sampling, cached JSON output, and throughput tracking.
- Graceful shutdown: `Server::stop()` joins every thread and closes
  every session; signal handlers in `main.cpp` wire SIGINT/SIGTERM
  into `stop()`.
- `SIGPIPE` is ignored on POSIX so a vanished client can't kill the
  server.
- Portable to Windows via `<winsock2.h>`; CMake handles `ws2_32` and
  `pthread` linkage automatically.
- Unit tests (25 tests) with custom test harness — no third-party deps.
- Python benchmark script measuring end-to-end delivery rate.

---

## Build instructions

### Linux / macOS

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

The output binaries land in `build/qfeed_server` and
`build/qfeed_client`.

### Windows (MSVC)

```cmd
cmake -S . -B build -G "Visual Studio 17 2022" -A x64
cmake --build build --config Release
```

Winsock is initialized automatically by `Server::bind()`.

### Requirements

- A C++17 compiler (GCC 9+, Clang 10+, MSVC 19.20+).
- CMake 3.10 or newer.
- No third-party libraries. The STL is the only dependency.

---

## Running the server

```bash
# default: 0.0.0.0:9000, 100ms tick interval
./build/qfeed_server

# custom port + faster ticks
./build/qfeed_server 9001 --tick=50

# bind to a specific interface
./build/qfeed_server --bind=127.0.0.1 --port=9000
```

You should see something like:

```
[INFO] server bound to 0.0.0.0:9000
[INFO] server started (QuantFeed 0.1.0)
[INFO] MarketSimulator started (interval=100ms)
[INFO] Publisher started
[INFO] accept loop running
```

Press `Ctrl+C` to stop. The server logs its shutdown as it joins each
worker thread.

---

## Running the client

```bash
./build/qfeed_client 127.0.0.1 9000
```

You should see the WELCOME banner immediately:

```
WELCOME QuantFeed 0.1.0
```

Type commands followed by Enter:

```
CONNECT
SUBSCRIBE AAPL
SUBSCRIBE MSFT
LIST
PING
UNSUBSCRIBE AAPL
QUIT
```

Meanwhile, `UPDATE` lines for the symbols you subscribed to will
stream in at up to ~200 Hz (all 5 symbols per tick):

```
UPDATE AAPL 202.31 202.30 202.32 5400
UPDATE MSFT 412.18 412.17 412.19 12800
…
```

You can also exercise the server with plain `nc`:

```bash
nc 127.0.0.1 9000
```

…and type the same commands.

---

## Protocol specification

All messages are single lines terminated by `\n` (or `\r\n`; both are
accepted on the read side). The server tolerates leading / trailing
whitespace and is case-insensitive on command verbs.

### Client → server

| Command          | Meaning                                         |
| ---------------- | ----------------------------------------------- |
| `CONNECT`        | Greet the server; replies with WELCOME + SYMBOLS|
| `SUBSCRIBE X`    | Add X to this client's subscription set         |
| `UNSUBSCRIBE X`  | Remove X from this client's subscription set    |
| `LIST`           | Reply with the symbols this client is subscribed to |
| `PING`           | Reply with `PONG`                               |
| `QUIT`           | Graceful disconnect                             |

### Server → client

| Response        | Meaning                                                |
| --------------- | ------------------------------------------------------ |
| `WELCOME <name> <version>` | Sent immediately on accept                  |
| `ACK <message>` | Request succeeded                                      |
| `ERROR <msg>`   | Request failed (unknown verb, bad args, …)             |
| `PONG`          | Reply to PING                                          |
| `SYMBOLS A,B,C` | List of symbols (after CONNECT) or the LIST response   |
| `UPDATE <sym> <last> <bid> <ask> <vol>` | A market-data tick         |

`UPDATE` numbers use `std::to_string`, so they are stable and
locale-independent. Real money would use a fixed-point or
stringly-typed wire format, but for a demo project, doubles are fine.

### Example session

```
$ nc 127.0.0.1 9000
WELCOME QuantFeed 0.1.0
> SUBSCRIBE AAPL
ACK subscribed to AAPL
> SUBSCRIBE NVDA
ACK subscribed to NVDA
> LIST
SYMBOLS AAPL,NVDA
> PING
PONG
UPDATE AAPL 100.012 100.002 100.022 14200
UPDATE NVDA 480.511 480.501 480.521 9200
> QUIT
ACK bye
```

---

## Repository layout

```
QuantFeed/
├── CMakeLists.txt
├── README.md
├── benchmark.py
├── benchmark_results.json
├── configs/
│   └── config.json
├── include/
│   └── qfeed/
│       ├── client_session.hpp
│       ├── config.hpp
│       ├── logger.hpp
│       ├── market_simulator.hpp
│       ├── metrics.hpp
│       ├── protocol.hpp
│       ├── publisher.hpp
│       ├── server.hpp
│       ├── subscription_manager.hpp
│       ├── thread_safe_queue.hpp
│       └── types.hpp
├── src/
│   ├── client_main.cpp        # qfeed_client binary
│   ├── client_session.cpp
│   ├── config.cpp
│   ├── logger.cpp
│   ├── main.cpp               # qfeed_server binary
│   ├── market_simulator.cpp
│   ├── metrics.cpp
│   ├── protocol.cpp
│   ├── publisher.cpp
│   ├── server.cpp
│   ├── subscription_manager.cpp
│   └── thread_safe_queue.cpp
└── tests/
    └── tests.cpp              # 25 unit tests
```

---

## Build status

QuantFeed has been built, tested, and benchmarked under:

| OS      | Compiler            | Build system | Status |
|---------|---------------------|--------------|--------|
| Windows | MSYS2 g++ 13.2.0   | g++          | ✅ 25/25 tests pass |
| Windows | MSVC 2022          | CMake + VS   | ✅ (pre-built solution) |

```bash
# Quick build (g++ on Windows / Linux)
g++ -std=c++17 -O2 -I include -DQFEED_WINDOWS src/*.cpp -lws2_32 -lpthread -o qfeed_server

# CMake (recommended)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

## Benchmarks

QuantFeed includes a Python benchmark script (`benchmark.py`) that
spawns the server, connects N clients, subscribes them to M symbols,
and measures how many `UPDATE` lines are delivered over D seconds.

### Standard benchmark results

| Test                                  | Clients | Symbols | Expected | Actual | Rate  |
| ------------------------------------- | ------- | ------- | -------- | ------ | ----- |
| Baseline (10c, 5s, 5s, 100 ms)       | 10      | 5       | 2,500    | 2,307  | 92.3% |
| Scale Symbols (10c, 15s, 5s, 100 ms) | 10      | 15      | 7,500    | 1,946  | 25.9% |
| High Freq (10c, 5s, 5s, **50 ms**)   | 10      | 5       | 5,000    | 3,920  | 78.4% |
| Scale Clients (50c, 5s, 5s, 100 ms)  | 50      | 5       | 12,500   | 3,552  | 28.4% |
| Stress (50c, 15s, 5s, 100 ms)        | 50      | 5       | 37,500   | 10,136 | 27.0% |

### Throughput scaling (10 ms tick, 5 symbols)

| Clients | Updates/sec | Delivery rate |
| ------- | ----------- | ------------- |
| 10      | **3,152**   | 63.0%         |
| 20      | **5,000**   | 50.0%         |
| 50      | **4,159**   | 16.6%         |
| 100     | **4,978**   | 10.0%         |

The system sustains **~3,000–5,000 updates/sec** across a wide range
of client counts. The bottleneck at high client counts is TCP
backpressure from the single publisher thread fanning out to many
non-blocking sockets.

### Running the benchmark

```bash
python benchmark.py
```

Results are saved to `benchmark_results.json`.

## METRICS command

Clients can request a JSON snapshot of server metrics at any time:

```
> METRICS
METRICS {"clients":{"connected":5,"disconnected":1,"active":4},"updates_broadcast":1024,...}
```

The metrics payload includes client counts, bytes sent/received,
messages parsed, rolling throughput (msg/s), RTT latency histogram
(min/avg/p50/p95/p99), and total subscribed symbols.

---

## Future improvements

Stretch goals, in rough priority order:

1. Replace polling of per-session command queues with a single
   condition variable on a unified event queue.
2. Switch to a thread-pool + per-session eventfd (or `epoll` on
   Linux) instead of one thread per client. At ~50 clients this
   matters less than readability, but it is the right next step.
3. Add a `LOGIN` / `LOGOUT` command and per-client permission set.
4. Add an optional binary protocol (length-prefixed frames) behind
   the same `ClientSession` API.
5. Add `epoll`-based accept on Linux for an order-of-magnitude
   more concurrent clients.
6. Add a UDP feed mode for clients that prefer fire-and-forget ticks.
7. Replay a CSV of historical prices through the simulator.
8. Latency measurement: stamp each update on the server and have
   the client echo its `recv` time back; report a histogram.
9. On-the-wire compression with zlib (header per session declares
   the codec).
10. Shard the `SubscriptionManager` into per-symbol locks for
    higher concurrency at 500+ clients.

---

## License

MIT. See the header in any source file for the standard short form.
