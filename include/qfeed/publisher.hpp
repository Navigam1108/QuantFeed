// publisher.hpp
// Consumes MarketUpdates from a queue and routes them to the
// client sessions whose subscription lists include the symbol.
//
// Sessions are kept in a thread-safe registry keyed by client id. A
// caller hands the publisher a session via register_session() and
// removes it via unregister_session() (typically on disconnect).
//
// The publisher thread runs until the upstream queue is shut down. On
// shutdown it does a final sweep to wake / drop any remaining sessions.
#pragma once

#include "qfeed/client_session.hpp"
#include "qfeed/subscription_manager.hpp"
#include "qfeed/thread_safe_queue.hpp"
#include "qfeed/types.hpp"

#include <atomic>
#include <mutex>
#include <thread>
#include <unordered_map>

namespace qfeed {

class Publisher {
public:
    Publisher(ThreadSafeQueue<MarketUpdate>& source,
              SubscriptionManager&           subs);
    ~Publisher();

    Publisher(const Publisher&) = delete;
    Publisher& operator=(const Publisher&) = delete;

    // Lifetime of a session is owned by the Server; the publisher holds
    // weak_ptrs so it can skip silently when a session has been torn
    // down between snapshotting subscribers and attempting to send.
    void register_session(ClientSession::Ptr session);
    void unregister_session(std::uint64_t id);

    void start();
    void stop();

private:
    void run();

    ThreadSafeQueue<MarketUpdate>& source_;
    SubscriptionManager&           subs_;

    std::mutex                                  registry_mutex_;
    std::unordered_map<std::uint64_t,
                       std::weak_ptr<ClientSession>> registry_;

    std::thread     thread_;
    std::atomic<bool> running_{false};
};

}  // namespace qfeed
