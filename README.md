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

This commit implements **Phases 1–7** of the full specification
(networking, protocol, market simulator, subscription manager,
multithreading, thread-safe queue, publisher), plus a small logger
(Phase 8 lite) and a runnable demo client. The remaining phases
(configuration loading, metrics, full error-handling matrix, unit
tests, and the stretch goals) are documented under [Future
Improvements](#future-improvements).

The project has been **written but not compiled in the build
environment**, because no C++ toolchain or CMake is installed on the
host this code was authored from. The build steps below assume a
standard Linux/macOS toolchain or an MSVC + CMake setup on Windows.
See [Build status](#build-status) for details.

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
2. `MarketSimulator` produces one `MarketUpdate` per `tick_interval`
   (default 100 ms) and pushes it onto the update queue.
3. `Publisher::run` pops updates and, for each, asks the
   `SubscriptionManager` for the list of subscribed client IDs. It
   then `send()`s the serialized update to each live session.
4. Inbound text commands (`SUBSCRIBE AAPL`, `PING`, …) are parsed in
   the per-client reader thread, pushed onto the session's command
   queue, and dispatched by the single `Server::command_loop`.

### Thread-safety strategy

- `ThreadSafeQueue<T>` — mutex + condition variable, with an explicit
  `close()` that wakes all consumers.
- `SubscriptionManager` — guarded by a single mutex. Fine at the
  spec's target load (~50 clients). See comment in the header for the
  sharded-data-structure upgrade path.
- `ClientSession::send` — guarded by a per-session mutex, because
  `send()` on a TCP socket is **not** safe to call from two threads
  concurrently on POSIX.
- `Publisher` holds `weak_ptr<ClientSession>`s so a session that has
  been torn down (e.g. client disconnected) is silently skipped.

---

## Features

- TCP server using raw POSIX / Winsock sockets — no Boost.Asio.
- Human-readable line protocol — easy to demo with `nc`.
- Subscribe / unsubscribe / list / ping / quit commands.
- WELCOME banner sent on connect.
- Per-symbol subscription set; market updates broadcast only to
  subscribers.
- One reader thread per client. Outbound writes serialized by a
  per-session mutex.
- Producer / consumer pipeline: `MarketSimulator` → `ThreadSafeQueue`
  → `Publisher`.
- Thread-safe logger with `INFO` / `WARN` / `ERROR` levels and a
  stream-style macro for ergonomic call sites.
- Graceful shutdown: `Server::stop()` joins every thread and closes
  every session; signal handlers in `main.cpp` wire SIGINT/SIGTERM
  into `stop()`.
- `SIGPIPE` is ignored on POSIX so a vanished client can't kill the
  server.
- Portable to Windows via `<winsock2.h>`; CMake handles `ws2_32` and
  `pthread` linkage automatically.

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
stream in at ~10 Hz:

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
├── include/
│   └── qfeed/
│       ├── client_session.hpp
│       ├── logger.hpp
│       ├── market_simulator.hpp
│       ├── protocol.hpp
│       ├── publisher.hpp
│       ├── server.hpp
│       ├── subscription_manager.hpp
│       ├── thread_safe_queue.hpp
│       └── types.hpp
├── src/
│   ├── client_session.cpp
│   ├── client_main.cpp        # qfeed_client binary
│   ├── logger.cpp
│   ├── main.cpp               # qfeed_server binary
│   ├── market_simulator.cpp
│   ├── protocol.cpp
│   ├── publisher.cpp
│   ├── server.cpp
│   ├── subscription_manager.cpp
│   └── thread_safe_queue.cpp
├── tests/                     # empty in this pass
└── configs/                   # empty in this pass
```

---

## Build status

This repository was authored in an environment with **no C++
toolchain installed** (no `cmake`, `g++`, `clang++`, or `cl` on
`PATH`). The source has been hand-reviewed for the common traps
(header guards, namespace closures, ODR, POSIX-vs-Winsock
compatibility, `errno` vs `WSAGetLastError`, `socket_t` typing, send
mutex semantics, weak-ptr registry races) but **has not been
compiled**. The very first thing to do after cloning is to run
`cmake --build` and fix any platform-specific issues the build
turns up.

If you hit a problem, please open an issue with the compiler / OS and
the first error.

---

## Future improvements

Phases not in this pass, in rough priority order:

1. **Phase 9 — JSON configuration.** Load port, tick interval,
   initial prices, and the symbol set from `configs/config.json` so
   the project can be retuned without recompiling. The
   `qfeed::default_symbols()` helper in `types.hpp` is the single
   place to swap a static array for a config-driven vector.
2. **Phase 10 — Metrics.** Track connected clients, updates
   broadcast, bytes sent, messages received, rolling msgs/sec, and
   end-to-end RTT. The natural place is a `Metrics` class that both
   the `Server` and `Publisher` increment under a small mutex.
3. **Phase 11 — Full error-handling matrix.** The current code
   already swallows unknown commands, malformed inputs, and broken
   sockets, but adding explicit per-error logging + counters is the
   production polish.
4. **Phase 12 — Tests.** A `tests/` directory with custom assertion
   macros (no third-party deps) covering the protocol parser, the
   subscription manager, the thread-safe queue, the market
   simulator, and message serialization.
5. **Stretch goals, in order of payoff:**
   - Replace polling of per-session command queues with a single
     condition variable on a unified event queue.
   - Switch to a thread-pool + per-session eventfd (or `epoll` on
     Linux) instead of one thread per client. At ~50 clients this
     matters less than readability, but it is the right next step.
   - Add a `LOGIN` / `LOGOUT` command and per-client permission set.
   - Add an optional binary protocol (length-prefixed frames) behind
     the same `ClientSession` API.
   - Add `epoll`-based accept on Linux for an order-of-magnitude
     more concurrent clients.
   - Add a UDP feed mode for clients that prefer fire-and-forget
     ticks.
   - Replay a CSV of historical prices through the simulator.
   - Latency measurement: stamp each update on the server and have
     the client echo its `recv` time back; report a histogram.
   - On-the-wire compression with zlib (header per session declares
     the codec).

---

## License

MIT. See the header in any source file for the standard short form.
