// publisher.cpp
#include "qfeed/publisher.hpp"

#include "qfeed/logger.hpp"
#include "qfeed/metrics.hpp"

#include <unordered_map>
#include <vector>

namespace qfeed {

Publisher::Publisher(ThreadSafeQueue<MarketUpdate>& source,
                     SubscriptionManager&           subs)
    : source_(source), subs_(subs) {}

Publisher::~Publisher() { stop(); }

void Publisher::register_session(ClientSession::Ptr session) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    registry_[session->id()] = session;
}

void Publisher::unregister_session(std::uint64_t id) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    registry_.erase(id);
}

void Publisher::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) return;
    thread_ = std::thread([this] { run(); });
    LOG_INFO("Publisher started");
}

void Publisher::stop() {
    if (!running_.exchange(false)) return;
    source_.close();          // unblock run()'s wait_and_pop
    if (thread_.joinable()) thread_.join();
    LOG_INFO("Publisher stopped");
}

void Publisher::run() {
    // Pre-allocate scratch buffers (avoids reallocation each iteration)
    std::vector<MarketUpdate> batch;
    batch.reserve(256);
    std::unordered_map<std::string, std::vector<std::uint64_t>> symbol_subs;
    std::unordered_map<std::uint64_t, std::string> session_data;

    while (running_.load(std::memory_order_relaxed)) {
        // 1) Block until at least one update arrives
        auto first = source_.wait_and_pop();
        if (!first) break;
        batch.push_back(std::move(*first));

        // 2) Drain the rest of the queue (batch collect)
        auto rest = source_.try_pop_all();
        if (!rest.empty()) {
            batch.insert(batch.end(),
                         std::make_move_iterator(rest.begin()),
                         std::make_move_iterator(rest.end()));
        }

        // 3) Build subscriber map (one lock per unique symbol)
        symbol_subs.clear();
        for (const auto& u : batch) {
            if (symbol_subs.find(u.symbol) == symbol_subs.end()) {
                symbol_subs.emplace(u.symbol, subs_.subscribers_of(u.symbol));
            }
        }

        // 4) Build per-session data (serialize once per update)
        session_data.clear();
        for (const auto& u : batch) {
            auto it = symbol_subs.find(u.symbol);
            if (it == symbol_subs.end() || it->second.empty()) continue;
            const std::string line = serialize_update(u);
            for (auto id : it->second) {
                session_data[id] += line;
            }
        }
        if (session_data.empty()) {
            batch.clear();
            continue;
        }

        // 5) Send each session its batched data (one send() per session)
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            for (auto& [id, data] : session_data) {
                auto it = registry_.find(id);
                if (it == registry_.end()) continue;
                if (auto session = it->second.lock()) {
                    session->send(data);
                }
            }
        }

        // 6) Metrics: total bytes sent across all sessions
        std::size_t total_bytes = 0;
        for (auto& [id, data] : session_data) total_bytes += data.size();
        global_metrics().add_broadcast(total_bytes);

        batch.clear();
    }
}

}  // namespace qfeed
