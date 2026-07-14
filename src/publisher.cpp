// publisher.cpp
#include "qfeed/publisher.hpp"

#include "qfeed/logger.hpp"
#include "qfeed/metrics.hpp"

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
    while (running_.load(std::memory_order_relaxed)) {
        auto opt = source_.wait_and_pop();
        if (!opt) break;     // source closed and drained
        const MarketUpdate& u = *opt;

        // Snapshot subscribers under the subscription manager's lock,
        // then resolve them to live sessions under our own lock. This
        // minimizes cross-component contention.
        auto ids = subs_.subscribers_of(u.symbol);
        if (ids.empty()) continue;

        const std::string line = serialize_update(u);

        for (std::uint64_t id : ids) {
            std::shared_ptr<ClientSession> session;
            {
                std::lock_guard<std::mutex> lock(registry_mutex_);
                auto it = registry_.find(id);
                if (it == registry_.end()) continue;
                session = it->second.lock();
            }
            if (!session) continue;
            session->send(line);
        }

        global_metrics().increment_updates_broadcast();
        global_metrics().add_bytes_sent(line.size() * ids.size());
    }
}

}  // namespace qfeed
