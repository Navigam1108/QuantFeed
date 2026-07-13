// subscription_manager.cpp
#include "qfeed/subscription_manager.hpp"

#include <algorithm>
#include <utility>

namespace qfeed {

bool SubscriptionManager::subscribe(std::uint64_t client_id,
                                   const std::string& symbol) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& client_set = client_to_symbols_[client_id];
    auto [it, inserted] = client_set.insert(symbol);
    if (!inserted) return false;
    symbol_to_clients_[symbol].insert(client_id);
    return true;
}

bool SubscriptionManager::unsubscribe(std::uint64_t client_id,
                                     const std::string& symbol) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto cit = client_to_symbols_.find(client_id);
    if (cit == client_to_symbols_.end()) return false;
    auto& client_set = cit->second;
    auto sit = client_set.find(symbol);
    if (sit == client_set.end()) return false;
    client_set.erase(sit);
    if (client_set.empty()) client_to_symbols_.erase(cit);

    auto sym_it = symbol_to_clients_.find(symbol);
    if (sym_it != symbol_to_clients_.end()) {
        sym_it->second.erase(client_id);
        if (sym_it->second.empty()) symbol_to_clients_.erase(sym_it);
    }
    return true;
}

void SubscriptionManager::remove_client(std::uint64_t client_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto cit = client_to_symbols_.find(client_id);
    if (cit == client_to_symbols_.end()) return;
    for (const auto& sym : cit->second) {
        auto sit = symbol_to_clients_.find(sym);
        if (sit == symbol_to_clients_.end()) continue;
        sit->second.erase(client_id);
        if (sit->second.empty()) symbol_to_clients_.erase(sit);
    }
    client_to_symbols_.erase(cit);
}

std::vector<std::uint64_t>
SubscriptionManager::subscribers_of(const std::string& symbol) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = symbol_to_clients_.find(symbol);
    if (it == symbol_to_clients_.end()) return {};
    return {it->second.begin(), it->second.end()};
}

std::vector<std::string>
SubscriptionManager::subscriptions_of(std::uint64_t client_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = client_to_symbols_.find(client_id);
    if (it == client_to_symbols_.end()) return {};
    return {it->second.begin(), it->second.end()};
}

std::size_t SubscriptionManager::client_count() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return client_to_symbols_.size();
}

std::size_t SubscriptionManager::total_subscriptions() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::size_t n = 0;
    for (const auto& kv : client_to_symbols_) n += kv.second.size();
    return n;
}

}  // namespace qfeed
