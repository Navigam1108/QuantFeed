// subscription_manager.hpp
// Tracks which symbols each connected client is interested in.
//
// Concurrency:
//   - The whole structure is guarded by a single mutex. The set of
//     clients is small (handfuls to hundreds), and the read pattern is
//     "snapshot the subscriber list per tick" -- a single mutex gives
//     simpler reasoning and is plenty fast at the spec's target load.
//   - For higher scale, swap this for a per-symbol sharded map.
#pragma once

#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace qfeed {

class SubscriptionManager {
public:
    // Returns true if the symbol was newly added for this client.
    // Returns false if the client was unknown or already subscribed.
    bool subscribe(std::uint64_t client_id, const std::string& symbol);

    // Returns true if the symbol was actually removed.
    bool unsubscribe(std::uint64_t client_id, const std::string& symbol);

    // Drop all subscriptions for a client. Idempotent.
    void remove_client(std::uint64_t client_id);

    // Snapshot the IDs of clients currently subscribed to `symbol`.
    // Returning a vector (rather than exposing the internal set) keeps
    // the caller from racing with subsequent mutations.
    std::vector<std::uint64_t> subscribers_of(const std::string& symbol) const;

    // Convenience for LIST.
    std::vector<std::string> subscriptions_of(std::uint64_t client_id) const;

    std::size_t client_count() const;
    std::size_t total_subscriptions() const;

private:
    mutable std::mutex                                     mutex_;
    std::unordered_map<std::uint64_t,
                       std::unordered_set<std::string>>    client_to_symbols_;
    std::unordered_map<std::string,
                       std::unordered_set<std::uint64_t>>  symbol_to_clients_;
};

}  // namespace qfeed
