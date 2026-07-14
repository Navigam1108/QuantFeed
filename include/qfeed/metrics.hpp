// metrics.hpp
// Thread-safe metrics collection for QuantFeed.
// Tracks connected clients, updates broadcast, bytes sent/received, messages/sec, and RTT.
#pragma once

#include "qfeed/types.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace qfeed {

class Metrics {
public:
    // Counter metrics (monotonically increasing)
    struct Counters {
        std::uint64_t clients_connected{0};
        std::uint64_t clients_disconnected{0};
        std::uint64_t updates_broadcast{0};
        std::uint64_t bytes_sent{0};
        std::uint64_t bytes_received{0};
        std::uint64_t messages_received{0};
        std::uint64_t commands_parsed{0};
        std::uint64_t parse_errors{0};
        std::uint64_t send_errors{0};
    };

    // Gauge metrics (current values)
    struct Gauges {
        std::uint64_t active_clients{0};
        std::uint64_t subscribed_symbols{0};
        double        msgs_per_sec{0.0};
    };

    // RTT sample
    struct RttSample {
        std::chrono::steady_clock::time_point send_time;
        std::chrono::steady_clock::time_point recv_time;
        std::string symbol;
    };

    Metrics() = default;
    ~Metrics() = default;

    // Increment counters
    void increment_clients_connected() { clients_connected_.fetch_add(1, std::memory_order_relaxed); }
    void increment_clients_disconnected() { clients_disconnected_.fetch_add(1, std::memory_order_relaxed); }
    void increment_updates_broadcast() { updates_broadcast_.fetch_add(1, std::memory_order_relaxed); }
    void add_bytes_sent(std::uint64_t n) { bytes_sent_.fetch_add(n, std::memory_order_relaxed); }
    void add_bytes_received(std::uint64_t n) { bytes_received_.fetch_add(n, std::memory_order_relaxed); }
    void increment_messages_received() { messages_received_.fetch_add(1, std::memory_order_relaxed); }
    void increment_commands_parsed() { commands_parsed_.fetch_add(1, std::memory_order_relaxed); }
    void increment_parse_errors() { parse_errors_.fetch_add(1, std::memory_order_relaxed); }
    void increment_send_errors() { send_errors_.fetch_add(1, std::memory_order_relaxed); }

    // Gauges (set current values)
    void set_active_clients(std::uint64_t n) { active_clients_.store(n, std::memory_order_relaxed); }
    void set_subscribed_symbols(std::uint64_t n) { subscribed_symbols_.store(n, std::memory_order_relaxed); }

    // Record RTT sample (called when client echoes back timestamp)
    void record_rtt(std::chrono::steady_clock::time_point send_time,
                    std::chrono::steady_clock::time_point recv_time,
                    const std::string& symbol) {
        std::lock_guard<std::mutex> lock(rtt_mutex_);
        rtt_samples_.push_back({send_time, recv_time, symbol});
        if (rtt_samples_.size() > 1000) rtt_samples_.erase(rtt_samples_.begin());
    }

    // Get snapshot of all metrics
    Counters get_counters() const {
        return {
            clients_connected_.load(),
            clients_disconnected_.load(),
            updates_broadcast_.load(),
            bytes_sent_.load(),
            bytes_received_.load(),
            messages_received_.load(),
            commands_parsed_.load(),
            parse_errors_.load(),
            send_errors_.load()
        };
    }

    Gauges get_gauges() const {
        return {
            active_clients_.load(),
            subscribed_symbols_.load(),
            msgs_per_sec_.load()
        };
    }

    // Compute messages per second over last window
    void update_throughput() {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_throughput_update_).count();
        if (elapsed >= 1000) {
            std::uint64_t msgs = messages_received_.load();
            std::uint64_t diff = msgs - last_message_count_;
            double rate = diff * 1000.0 / elapsed;
            msgs_per_sec_.store(rate, std::memory_order_relaxed);
            last_message_count_ = msgs;
            last_throughput_update_ = now;
        }
    }

    // RTT statistics
    struct RttStats {
        double min_ms{0};
        double max_ms{0};
        double avg_ms{0};
        double p50_ms{0};
        double p95_ms{0};
        double p99_ms{0};
        std::size_t count{0};
    };

    RttStats get_rtt_stats() const {
        std::lock_guard<std::mutex> lock(rtt_mutex_);
        RttStats stats;
        if (rtt_samples_.empty()) return stats;

        std::vector<double> latencies;
        latencies.reserve(rtt_samples_.size());
        for (const auto& s : rtt_samples_) {
            auto dur = std::chrono::duration_cast<std::chrono::microseconds>(s.recv_time - s.send_time);
            latencies.push_back(dur.count() / 1000.0);  // ms
        }

        std::sort(latencies.begin(), latencies.end());
        stats.count = latencies.size();
        stats.min_ms = latencies.front();
        stats.max_ms = latencies.back();
        double sum = 0;
        for (double v : latencies) sum += v;
        stats.avg_ms = sum / latencies.size();
        stats.p50_ms = latencies[latencies.size() * 50 / 100];
        stats.p95_ms = latencies[latencies.size() * 95 / 100];
        stats.p99_ms = latencies[latencies.size() * 99 / 100];
        return stats;
    }

    // Format metrics as human-readable string
    std::string to_string() const {
        auto c = get_counters();
        auto g = get_gauges();
        auto r = get_rtt_stats();

        std::ostringstream oss;
        oss << "=== QuantFeed Metrics ===\n"
            << "Clients:       connected=" << c.clients_connected
            << " disconnected=" << c.clients_disconnected
            << " active=" << g.active_clients << "\n"
            << "Updates:       broadcast=" << c.updates_broadcast << "\n"
            << "Bytes:         sent=" << c.bytes_sent
            << " received=" << c.bytes_received << "\n"
            << "Messages:      received=" << c.messages_received
            << " parsed=" << c.commands_parsed
            << " parse_errors=" << c.parse_errors << "\n"
            << "Throughput:    " << g.msgs_per_sec << " msg/s\n"
            << "RTT (ms):      min=" << r.min_ms
            << " avg=" << r.avg_ms
            << " p50=" << r.p50_ms
            << " p95=" << r.p95_ms
            << " p99=" << r.p99_ms
            << " samples=" << r.count << "\n"
            << "Subscribed:    symbols=" << g.subscribed_symbols;
        return oss.str();
    }

    // JSON serialization
    std::string to_json() const {
        auto c = get_counters();
        auto g = get_gauges();
        auto r = get_rtt_stats();

        std::ostringstream oss;
        oss << "{"
            << "\"clients\":{\"connected\":" << c.clients_connected
            << ",\"disconnected\":" << c.clients_disconnected
            << ",\"active\":" << g.active_clients << "}"
            << ",\"updates_broadcast\":" << c.updates_broadcast
            << ",\"bytes\":{\"sent\":" << c.bytes_sent
            << ",\"received\":" << c.bytes_received << "}"
            << ",\"messages\":{\"received\":" << c.messages_received
            << ",\"parsed\":" << c.commands_parsed
            << ",\"parse_errors\":" << c.parse_errors << "}"
            << ",\"throughput_msg_per_sec\":" << g.msgs_per_sec
            << ",\"rtt_ms\":{\"min\":" << r.min_ms
            << ",\"avg\":" << r.avg_ms
            << ",\"p50\":" << r.p50_ms
            << ",\"p95\":" << r.p95_ms
            << ",\"p99\":" << r.p99_ms
            << ",\"samples\":" << r.count << "}"
            << ",\"subscribed_symbols\":" << g.subscribed_symbols
            << "}";
        return oss.str();
    }

private:
    std::atomic<std::uint64_t> clients_connected_{0};
    std::atomic<std::uint64_t> clients_disconnected_{0};
    std::atomic<std::uint64_t> updates_broadcast_{0};
    std::atomic<std::uint64_t> bytes_sent_{0};
    std::atomic<std::uint64_t> bytes_received_{0};
    std::atomic<std::uint64_t> messages_received_{0};
    std::atomic<std::uint64_t> commands_parsed_{0};
    std::atomic<std::uint64_t> parse_errors_{0};
    std::atomic<std::uint64_t> send_errors_{0};

    std::atomic<std::uint64_t> active_clients_{0};
    std::atomic<std::uint64_t> subscribed_symbols_{0};
    std::atomic<double>        msgs_per_sec_{0.0};

    mutable std::mutex rtt_mutex_;
    std::vector<RttSample> rtt_samples_;

    std::atomic<std::uint64_t> last_message_count_{0};
    std::chrono::steady_clock::time_point last_throughput_update_{std::chrono::steady_clock::now()};
};

// Global metrics instance
inline Metrics& global_metrics() {
    static Metrics instance;
    return instance;
}

}  // namespace qfeed