// types.hpp
// Project-wide plain data types. Keep this header lightweight -- it is
// included by virtually every translation unit.
#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#ifdef _WIN32
    #ifndef WIN32_LEAN_AND_MEAN
        #define WIN32_LEAN_AND_MEAN
    #endif
    #include <winsock2.h>
    using socket_t = SOCKET;
    constexpr socket_t kInvalidSocket = INVALID_SOCKET;
#else
    using socket_t = int;
    constexpr socket_t kInvalidSocket = -1;
#endif

namespace qfeed {

// A single market-data update for one symbol. The publisher routes these
// only to clients subscribed to `symbol`.
struct MarketUpdate {
    std::string symbol;
    double      last{0.0};
    double      bid{0.0};
    double      ask{0.0};
    std::int64_t volume{0};
    // Wall-clock timestamp at the moment the simulator produced the tick.
    std::chrono::system_clock::time_point timestamp{
        std::chrono::system_clock::now()};
};

// A command parsed off the wire from a client. Anything we couldn't parse
// is returned with `kind == CommandKind::Unknown` and the original `raw`
// string preserved so the caller can log / respond with an error.
enum class CommandKind {
    Connect,
    Subscribe,
    Unsubscribe,
    List,
    Ping,
    Quit,
    Metrics,
    Unknown,
};

struct Command {
    CommandKind kind{CommandKind::Unknown};
    std::string argument;   // e.g. "AAPL" for SUBSCRIBE/UNSUBSCRIBE
    std::string raw;        // original line, preserved for diagnostics
};

// Hardcoded set of tradable symbols. Phase 9 will load these from JSON;
// for now keep them as a constant so the simulator and tests have a
// canonical source of truth.
inline const std::array<const char*, 5>& default_symbols() {
    static const std::array<const char*, 5> kSymbols{
        "AAPL", "MSFT", "NVDA", "GOOG", "TSLA"};
    return kSymbols;
}

}  // namespace qfeed
