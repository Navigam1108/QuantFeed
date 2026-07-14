// market_simulator.cpp
#include "qfeed/market_simulator.hpp"

#include "qfeed/logger.hpp"

#include <chrono>
#include <utility>

namespace qfeed {

MarketSimulator::MarketSimulator(ThreadSafeQueue<MarketUpdate>& sink, const Config& config)
    : sink_(sink), config_(config), rng_(std::random_device{}()) {

    // Use configured symbols or fall back to defaults
    std::vector<std::string> symbols;
    if (config_.symbols.empty()) {
        for (const char* s : default_symbols()) {
            symbols.emplace_back(s);
        }
    } else {
        symbols = config_.symbols;
    }

    // Seed each symbol with the configured starting price and per-symbol sigma
    for (const auto& sym : symbols) {
        SymbolState s;
        s.last   = config_.initial_price;
        s.bid    = config_.initial_price - 0.05;
        s.ask    = config_.initial_price + 0.05;
        s.volume = 0;
        auto it = config_.volatilities.find(sym);
        s.sigma  = (it != config_.volatilities.end()) ? it->second : 0.05;
        state_.emplace(sym, s);
        symbol_keys_.push_back(sym);
    }
}

MarketSimulator::~MarketSimulator() { stop(); }

void MarketSimulator::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return;  // already running
    }
    thread_ = std::thread([this] { run(); });
    LOG_INFO("MarketSimulator started (interval=" << config_.tick_interval.count() << "ms)");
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
    static std::size_t idx = 0;
    const std::string& sym = symbol_keys_[idx % symbol_keys_.size()];
    idx++;

    MarketUpdate u;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto& s = state_[sym];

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
        auto target = start + config_.tick_interval;
        std::this_thread::sleep_until(target);
    }
}

}  // namespace qfeed
