// market_simulator.hpp
// A self-contained synthetic-price generator. Owns its own thread, runs
// until stopped, and publishes MarketUpdates into the supplied queue.
#pragma once

#include "qfeed/thread_safe_queue.hpp"
#include "qfeed/types.hpp"

#include <atomic>
#include <chrono>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace qfeed {

class MarketSimulator {
public:
    struct SymbolState {
        double      last{0.0};
        double      bid{0.0};
        double      ask{0.0};
        std::int64_t volume{0};
        // Per-symbol volatility used for the random-walk step.
        double      sigma{0.05};
    };

    struct Config {
        std::chrono::milliseconds tick_interval{100};
        double                    initial_price = 100.0;
        std::vector<std::string>  symbols;
        std::unordered_map<std::string, double> volatilities;
    };

    MarketSimulator(ThreadSafeQueue<MarketUpdate>& sink, Config config);
    ~MarketSimulator();

    MarketSimulator(const MarketSimulator&) = delete;
    MarketSimulator& operator=(const MarketSimulator&) = delete;

    // Start the generator thread. Returns immediately; updates flow on
    // the sink queue. Safe to call once.
    void start();

    // Signal the thread to exit and join it.
    void stop();

    // Read-only snapshot of the simulated state -- useful for diagnostics
    // and the demo client.
    std::unordered_map<std::string, SymbolState> snapshot() const;

private:
    void run();
    MarketUpdate tick_symbol(const std::string& symbol);

    ThreadSafeQueue<MarketUpdate>&   sink_;
    Config                           config_;

    mutable std::mutex               state_mutex_;
    std::unordered_map<std::string, SymbolState> state_;

    std::mt19937_64                  rng_;
    std::normal_distribution<double> norm_dist_{0.0, 1.0};
    std::vector<std::string>         symbol_keys_;

    std::thread                      thread_;
    std::atomic<bool>                running_{false};
};

}  // namespace qfeed
