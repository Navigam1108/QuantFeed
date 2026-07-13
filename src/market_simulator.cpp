// market_simulator.cpp
#include "qfeed/market_simulator.hpp"

#include "qfeed/logger.hpp"

#include <chrono>
#include <utility>

namespace qfeed {

namespace {

constexpr double kInitialPrice = 100.0;

}  // namespace

MarketSimulator::MarketSimulator(ThreadSafeQueue<MarketUpdate>& sink,
                                 std::chrono::milliseconds      interval)
    : sink_(sink), interval_(interval), rng_(std::random_device{}()) {

    // Seed each symbol with the same starting price and a small per-symbol
    // sigma. Realistic enough for a demo, deterministic on the *order* of
    // updates, chaotic in absolute prices.
    for (const char* sym : default_symbols()) {
        SymbolState s;
        s.last   = kInitialPrice;
        s.bid    = kInitialPrice - 0.05;
        s.ask    = kInitialPrice + 0.05;
        s.volume = 0;
        s.sigma  = 0.05;
        state_.emplace(sym, s);
    }
}

MarketSimulator::~MarketSimulator() { stop(); }

void MarketSimulator::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return;  // already running
    }
    thread_ = std::thread([this] { run(); });
    LOG_INFO("MarketSimulator started (interval=" << interval_.count() << "ms)");
}

void MarketSimulator::stop() {
    if (!running_.exchange(false)) return;
    if (thread_.joinable()) thread_.join();
    LOG_INFO("MarketSimulator stopped");
}

std::unordered_map<std::string, MarketSimulator::SymbolState>
MarketSimulator::snapshot() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return state_;  // copy
}

MarketUpdate MarketSimulator::tick_once() {
    // Pick the next symbol in a rotating fashion so each symbol gets
    // a turn roughly every N intervals. Simple, fair, predictable.
    static std::size_t idx = 0;
    const auto& symbols = default_symbols();
    const char* sym = symbols[idx % symbols.size()];
    idx++;

    MarketUpdate u;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto& s = state_[sym];

        // Random walk: price += N(0, sigma) * last, so the step scales
        // with price level. Then derive a 1-cent-wide bid/ask.
        double step = norm_dist_(rng_) * s.sigma * s.last;
        s.last  = std::max(0.01, s.last + step);
        s.bid   = s.last - 0.01;
        s.ask   = s.last + 0.01;
        s.volume += 100 + static_cast<std::int64_t>(std::abs(norm_dist_(rng_)) * 900);

        u.symbol = sym;
        u.last   = s.last;
        u.bid    = s.bid;
        u.ask    = s.ask;
        u.volume = s.volume;
        u.timestamp = std::chrono::system_clock::now();
    }
    return u;
}

void MarketSimulator::run() {
    while (running_.load(std::memory_order_relaxed)) {
        auto start = std::chrono::steady_clock::now();
        MarketUpdate u = tick_once();
        sink_.push(std::move(u));
        // Sleep for the remainder of the interval. Sleep until a target
        // time so we don't drift if the tick work is non-trivial.
        auto target = start + interval_;
        std::this_thread::sleep_until(target);
    }
}

}  // namespace qfeed
